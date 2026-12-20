package io.github.linkedfactory.core.rdf4j.fts;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.queryparser.simple.SimpleQueryParser;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.SearcherManager;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.highlight.Highlighter;
import org.apache.lucene.search.highlight.QueryScorer;
import org.apache.lucene.search.highlight.SimpleFragmenter;
import org.apache.lucene.search.highlight.SimpleHTMLFormatter;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

public class LuceneFtsIndex implements AutoCloseable {
	private static final Logger logger = LoggerFactory.getLogger(LuceneFtsIndex.class);
	public static final String SUBJECT_FIELD = "subject";
	private static final String ENTRY_FIELD = "_entry";
	private static final String ALL_TEXT_FIELD = "_all";
	private static final String CONTEXT_FIELD = "_context";
	// field/context/language/datatype are an IRI or a BCP 47 language tag, both of which are
	// grammatically forbidden from containing control characters, so they must never contain
	// SEP. value has no such restriction, but it is always the last of the 6 split limit
	// positions in encode()/decodeEntries(), so any SEP characters inside it stay part of the
	// value instead of being parsed as a field boundary.
	private static final char SEP = '\u0001';
	private static final String APPLIED_TRANSACTIONS_KEY = "linkedfactory.fts.applied-transactions";
	private static final int BATCH_CHUNK_SIZE = 2_000;
	private static final int LARGE_DOCUMENT_ENTRY_WARNING_THRESHOLD = 10_000;

	private final Directory directory;
	private final StandardAnalyzer analyzer = new StandardAnalyzer();
	private final IndexWriter writer;
	private final SearcherManager searcherManager;
	private final Object lock = new Object();
	private volatile Set<String> appliedTransactions;

	public record FieldValue(String field, String value, boolean iri, String context, String language,
			String datatype) {
	}

	public LuceneFtsIndex(Path indexDir) throws IOException {
		this.directory = FSDirectory.open(indexDir);
		if (!DirectoryReader.indexExists(directory)) {
			logger.warn("Creating a new, empty Lucene FTS index at {}. If an index previously existed at this "
					+ "location, its data is gone and nothing will be found by search until the affected models "
					+ "are re-imported.", indexDir);
		}
		this.writer = new IndexWriter(directory, new IndexWriterConfig(analyzer));
		this.appliedTransactions = readAppliedTransactions(writer);
		writer.commit();
		this.searcherManager = new SearcherManager(writer, null);
	}

	public void applyAddRemove(Map<String, List<FieldValue>> added, Map<String, List<FieldValue>> removed) throws IOException {
		List<String> subjects = new ArrayList<>();
		Set<String> seen = new LinkedHashSet<>();
		seen.addAll(added.keySet());
		seen.addAll(removed.keySet());
		subjects.addAll(seen);
		if (subjects.isEmpty()) {
			return;
		}
		synchronized (lock) {
			for (int start = 0; start < subjects.size(); start += BATCH_CHUNK_SIZE) {
				List<String> chunk = subjects.subList(start, Math.min(start + BATCH_CHUNK_SIZE, subjects.size()));
				applyAddRemoveChunk(chunk, added, removed);
			}
		}
	}

	private void applyAddRemoveChunk(List<String> chunk, Map<String, List<FieldValue>> added,
			Map<String, List<FieldValue>> removed) throws IOException {
		Set<String> chunkSet = new LinkedHashSet<>(chunk);
		try (DirectoryReader reader = DirectoryReader.open(writer)) {
			Map<String, List<FieldValue>> currentBySubject = readEntriesForSubjects(reader, chunkSet);
			for (String subject : chunkSet) {
				// A subject can have many thousands of entries, so lookups must not scan them.
				Set<FieldValue> entries = new LinkedHashSet<>(currentBySubject.getOrDefault(subject, List.of()));
				// Not removeAll(): it would scan the list of removed values for every entry.
				boolean changed = false;
				for (FieldValue entry : removed.getOrDefault(subject, List.of())) {
					changed |= entries.remove(entry);
				}
				changed |= entries.addAll(added.getOrDefault(subject, List.of()));
				// Rewriting is expensive, and importing the same data again changes nothing.
				if (changed) {
					writeDocument(subject, entries);
				}
			}
		}
	}

	public void clearAll() throws IOException {
		synchronized (lock) {
			writer.deleteAll();
		}
	}

	public void clearContexts(Set<String> contexts) throws IOException {
		if (contexts == null || contexts.isEmpty()) {
			return;
		}
		synchronized (lock) {
			try (DirectoryReader reader = DirectoryReader.open(writer)) {
				for (LeafReaderContext leafContext : reader.leaves()) {
					LeafReader leafReader = leafContext.reader();
					Terms contextTerms = leafReader.terms(CONTEXT_FIELD);
					if (contextTerms == null) {
						continue;
					}
					Bits liveDocs = leafReader.getLiveDocs();
					StoredFields storedFields = leafReader.storedFields();
					Set<Integer> matchingDocIds = new TreeSet<>();
					TermsEnum termsEnum = contextTerms.iterator();
					for (String context : contexts) {
						if (termsEnum.seekExact(new BytesRef(context))) {
							PostingsEnum postings = termsEnum.postings(null, PostingsEnum.NONE);
							int docId;
							while ((docId = postings.nextDoc()) != PostingsEnum.NO_MORE_DOCS) {
								if (liveDocs == null || liveDocs.get(docId)) {
									matchingDocIds.add(docId);
								}
							}
						}
					}
					for (int docId : matchingDocIds) {
						Document doc = storedFields.document(docId, Set.of(SUBJECT_FIELD, ENTRY_FIELD));
						String subject = doc.get(SUBJECT_FIELD);
						List<FieldValue> entries = decodeEntries(doc.getValues(ENTRY_FIELD));
						boolean changed = entries.removeIf(entry -> entry.context() != null && contexts.contains(entry.context()));
						if (changed) {
							writeDocument(subject, entries);
						}
					}
				}
			}
		}
	}

	public void commit() throws IOException {
		synchronized (lock) {
			writer.commit();
		}
		searcherManager.maybeRefresh();
	}

	/** Commits and stores the transaction IDs in the same atomic Lucene commit. */
	public void commit(Set<String> transactionIds) throws IOException {
		synchronized (lock) {
			writer.setLiveCommitData(
					Map.of(APPLIED_TRANSACTIONS_KEY, String.join(",", transactionIds)).entrySet());
			writer.commit();
			appliedTransactions = Set.copyOf(transactionIds);
		}
		searcherManager.maybeRefresh();
	}

	/** Returns the transaction IDs stored with the last commit that recorded any. */
	public Set<String> appliedTransactions() {
		return appliedTransactions;
	}

	/** Fails if Lucene has closed the writer, which it does after fatal errors such as a full disk. */
	public void ensureWritable() throws IOException {
		if (!writer.isOpen()) {
			throw new IOException("The Lucene FTS index does not accept updates after a fatal error; "
					+ "fix the cause and restart", writer.getTragicException());
		}
	}

	private static Set<String> readAppliedTransactions(IndexWriter writer) {
		Iterable<Map.Entry<String, String>> commitData = writer.getLiveCommitData();
		if (commitData != null) {
			for (Map.Entry<String, String> entry : commitData) {
				if (APPLIED_TRANSACTIONS_KEY.equals(entry.getKey()) && !entry.getValue().isEmpty()) {
					return Set.of(entry.getValue().split(","));
				}
			}
		}
		return Set.of();
	}

	public List<FtsSearchHit> search(FtsSearchRequest request) throws Exception {
		IndexSearcher searcher = searcherManager.acquire();
		try {
			String fieldName = request.getField() == null || request.getField().isBlank() ? ALL_TEXT_FIELD : request.getField();
			SimpleQueryParser parser = new SimpleQueryParser(analyzer, fieldName);
			Query parsed = parser.parse(request.getKeywords());
			if (request.getBoost() != null) {
				parsed = new BoostQuery(parsed, request.getBoost().floatValue());
			}
			Query finalQuery = parsed;
			if (request.getIriFilter() != null && !request.getIriFilter().isBlank()) {
				finalQuery = new BooleanQuery.Builder()
						.add(parsed, BooleanClause.Occur.MUST)
						.add(new TermQuery(new Term(SUBJECT_FIELD, request.getIriFilter())), BooleanClause.Occur.FILTER)
						.build();
			}
			int limit = request.getLimit() > 0 ? request.getLimit() : 100;
			TopDocs topDocs = searcher.search(finalQuery, limit);
			Highlighter highlighter = null;
			// The documents of large subjects are expensive to load completely.
			Set<String> fieldsToLoad = new HashSet<>();
			fieldsToLoad.add(SUBJECT_FIELD);
			if (request.isIncludeSnippet()) {
				fieldsToLoad.add(fieldName);
				highlighter = new Highlighter(new SimpleHTMLFormatter(), new QueryScorer(parsed));
				highlighter.setTextFragmenter(new SimpleFragmenter(80));
			}
			List<FtsSearchHit> hits = new ArrayList<>(topDocs.scoreDocs.length);
			StoredFields storedFields = searcher.storedFields();
			for (ScoreDoc scoreDoc : topDocs.scoreDocs) {
				Document doc = storedFields.document(scoreDoc.doc, fieldsToLoad);
				String iri = doc.get(SUBJECT_FIELD);
				String snippet = null;
				if (highlighter != null) {
					String text = fieldName.equals(ALL_TEXT_FIELD)
							? String.join(" ", doc.getValues(ALL_TEXT_FIELD))
							: doc.get(fieldName);
					if (text != null && !text.isEmpty()) {
						snippet = highlighter.getBestFragment(analyzer, fieldName, text);
					}
				}
				hits.add(new FtsSearchHit(iri, (double) scoreDoc.score, snippet));
			}
			return hits;
		} finally {
			searcherManager.release(searcher);
		}
	}

	@Override
	public void close() throws IOException {
		searcherManager.close();
		writer.close();
		directory.close();
	}

	private Map<String, List<FieldValue>> readEntriesForSubjects(DirectoryReader reader, Set<String> subjects) throws IOException {
		Map<String, List<FieldValue>> result = new HashMap<>();
		for (LeafReaderContext leafContext : reader.leaves()) {
			LeafReader leafReader = leafContext.reader();
			Terms subjectTerms = leafReader.terms(SUBJECT_FIELD);
			if (subjectTerms == null) {
				continue;
			}
			Bits liveDocs = leafReader.getLiveDocs();
			StoredFields storedFields = leafReader.storedFields();
			TermsEnum termsEnum = subjectTerms.iterator();
			for (String subject : subjects) {
				if (result.containsKey(subject)) {
					continue;
				}
				if (termsEnum.seekExact(new BytesRef(subject))) {
					PostingsEnum postings = termsEnum.postings(null, PostingsEnum.NONE);
					int docId;
					while ((docId = postings.nextDoc()) != PostingsEnum.NO_MORE_DOCS) {
						if (liveDocs == null || liveDocs.get(docId)) {
							Document doc = storedFields.document(docId, Set.of(ENTRY_FIELD));
							result.put(subject, decodeEntries(doc.getValues(ENTRY_FIELD)));
							break;
						}
					}
				}
			}
		}
		return result;
	}

	private void writeDocument(String subject, Collection<FieldValue> entries) throws IOException {
		Term key = new Term(SUBJECT_FIELD, subject);
		if (entries.isEmpty()) {
			writer.deleteDocuments(key);
		} else {
			if (entries.size() >= LARGE_DOCUMENT_ENTRY_WARNING_THRESHOLD) {
				logger.warn("Subject {} now has {} indexed statements in one Lucene document; every further "
						+ "add or remove on it reads and rewrites all of them. Consider splitting this subject's "
						+ "data across more subjects if this keeps growing.", subject, entries.size());
			}
			writer.updateDocument(key, buildDocument(subject, entries));
		}
	}

	private Document buildDocument(String subject, Collection<FieldValue> entries) {
		Document doc = new Document();
		doc.add(new StringField(SUBJECT_FIELD, subject, Field.Store.YES));
		for (FieldValue entry : entries) {
			doc.add(new StoredField(ENTRY_FIELD, encode(entry)));
			if (entry.context() != null) {
				doc.add(new StringField(CONTEXT_FIELD, entry.context(), Field.Store.NO));
			}
			if (entry.iri()) {
				doc.add(new StringField(entry.field(), entry.value(), Field.Store.YES));
			} else {
				doc.add(new TextField(entry.field(), entry.value(), Field.Store.YES));
				doc.add(new TextField(ALL_TEXT_FIELD, entry.value(), Field.Store.YES));
			}
		}
		return doc;
	}

	private static String encode(FieldValue entry) {
		return entry.field() + SEP + (entry.iri() ? '1' : '0') + SEP
				+ (entry.context() == null ? "" : entry.context()) + SEP
				+ (entry.language() == null ? "" : entry.language()) + SEP
				+ (entry.datatype() == null ? "" : entry.datatype()) + SEP
				+ entry.value();
	}

	private static List<FieldValue> decodeEntries(String[] raw) {
		List<FieldValue> result = new ArrayList<>(raw.length);
		for (String s : raw) {
			String[] parts = s.split(String.valueOf(SEP), 6);
			String context = parts[2].isEmpty() ? null : parts[2];
			String language = parts[3].isEmpty() ? null : parts[3];
			String datatype = parts[4].isEmpty() ? null : parts[4];
			result.add(new FieldValue(parts[0], parts[5], "1".equals(parts[1]), context, language, datatype));
		}
		return result;
	}
}
