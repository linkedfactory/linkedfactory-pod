package io.github.linkedfactory.core.rdf4j.fts;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.AnalyzerWrapper;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfos;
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
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.grouping.GroupDocs;
import org.apache.lucene.search.grouping.GroupingSearch;
import org.apache.lucene.search.grouping.TopGroups;
import org.apache.lucene.search.highlight.Highlighter;
import org.apache.lucene.search.highlight.QueryScorer;
import org.apache.lucene.search.highlight.QueryTermExtractor;
import org.apache.lucene.search.highlight.SimpleFragmenter;
import org.apache.lucene.search.highlight.SimpleHTMLFormatter;
import org.apache.lucene.search.highlight.WeightedTerm;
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
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Stores one Lucene document per subject and context (model) with all its literals. Keywords can
 * therefore match different literals of a resource, and a document never mixes the content of
 * several models. Searches group the matching documents by subject.
 */
public class LuceneFtsIndex implements AutoCloseable {
	private static final Logger logger = LoggerFactory.getLogger(LuceneFtsIndex.class);
	public static final String SUBJECT_FIELD = "subject";
	private static final String KEY_FIELD = "_key";
	private static final String CONTEXT_FIELD = "_context";
	private static final String ENTRY_FIELD = "_entry";
	private static final String ALL_TEXT_FIELD = "_all";
	// Predicates, languages and datatypes cannot contain control characters. The value can, so it is
	// always the last part of an encoded entry.
	private static final String SEP = "\u0001";
	private static final String COMMIT_DATA_PREFIX = "linkedfactory.fts.";
	private static final String APPLIED_TRANSACTIONS_KEY = COMMIT_DATA_PREFIX + "applied-transactions";
	private static final String LAYOUT_KEY = COMMIT_DATA_PREFIX + "layout";
	private static final String LAYOUT = "subject-context";
	/** Present if the index contains all content that the RDF store had when it was created. */
	private static final String COMPLETE_KEY = COMMIT_DATA_PREFIX + "complete";
	private static final int BATCH_CHUNK_SIZE = 2_000;
	private static final int LARGE_DOCUMENT_ENTRY_WARNING_THRESHOLD = 10_000;
	// Equal scores are common for short literals; the subject makes the order of the results stable.
	private static final Sort GROUP_SORT = new Sort(SortField.FIELD_SCORE,
			new SortField(SUBJECT_FIELD, SortField.Type.STRING));

	private final Directory directory;
	private final Analyzer analyzer = new AnalyzerWrapper(Analyzer.PER_FIELD_REUSE_STRATEGY) {
		private final Analyzer standardAnalyzer = new StandardAnalyzer();

		@Override
		protected Analyzer getWrappedAnalyzer(String fieldName) {
			return standardAnalyzer;
		}

		/** Keeps phrases from matching across the values of a field. */
		@Override
		public int getPositionIncrementGap(String fieldName) {
			return 1_000;
		}
	};
	private final IndexWriter writer;
	private final SearcherManager searcherManager;
	private final Object lock = new Object();
	private volatile Set<String> appliedTransactions = Set.of();
	private volatile boolean complete;

	/** Identifies a document; the context is null for statements without a model. */
	public record Key(String subject, String context) {
		private String encode() {
			return context == null ? subject : subject + SEP + context;
		}
	}

	/** A literal of a subject; language and datatype may be null. */
	public record Entry(String predicate, String value, String language, String datatype) {
		private String encode() {
			return String.join(SEP, predicate, language == null ? "" : language, datatype == null ? "" : datatype, value);
		}

		private static Entry decode(String encoded) {
			String[] parts = encoded.split(SEP, 4);
			return new Entry(parts[0], parts[3], emptyToNull(parts[1]), emptyToNull(parts[2]));
		}
	}

	public LuceneFtsIndex(Path indexDir) throws IOException {
		this.directory = FSDirectory.open(indexDir);
		boolean exists = DirectoryReader.indexExists(directory);
		if (!exists) {
			logger.info("Creating a new Lucene FTS index at {}", indexDir);
		}
		this.writer = new IndexWriter(directory, new IndexWriterConfig(analyzer));
		try {
			if (LAYOUT.equals(commitData(LAYOUT_KEY))) {
				String transactions = commitData(APPLIED_TRANSACTIONS_KEY);
				if (transactions != null && !transactions.isEmpty()) {
					appliedTransactions = Set.of(transactions.split(","));
				}
				complete = commitData(COMPLETE_KEY) != null;
			} else if (exists) {
				if (!isFtsIndex()) {
					throw new IOException("The Lucene index at " + indexDir + " was not created by Pod; "
							+ "check the configured index directory");
				}
				logger.info("Discarding the content of the Lucene FTS index at {}, which was written by an "
						+ "incompatible version", indexDir);
				writer.deleteAll();
			}
			setCommitData(appliedTransactions);
			writer.commit();
			this.searcherManager = new SearcherManager(writer, null);
		} catch (IOException | RuntimeException e) {
			// Releases the write lock and leaves the index unchanged.
			try {
				writer.rollback();
				directory.close();
			} catch (IOException closeError) {
				e.addSuppressed(closeError);
			}
			throw e;
		}
	}

	public void applyAddRemove(Map<Key, List<Entry>> added, Map<Key, List<Entry>> removed) throws IOException {
		Set<Key> allKeys = new LinkedHashSet<>(added.keySet());
		allKeys.addAll(removed.keySet());
		List<Key> keys = new ArrayList<>(allKeys);
		synchronized (lock) {
			for (int start = 0; start < keys.size(); start += BATCH_CHUNK_SIZE) {
				applyAddRemoveChunk(keys.subList(start, Math.min(start + BATCH_CHUNK_SIZE, keys.size())), added, removed);
			}
		}
	}

	private void applyAddRemoveChunk(List<Key> keys, Map<Key, List<Entry>> added, Map<Key, List<Entry>> removed)
			throws IOException {
		try (DirectoryReader reader = DirectoryReader.open(writer)) {
			Map<Key, Set<Entry>> current = readEntries(reader, keys);
			for (Key key : keys) {
				// A subject can have many thousands of entries, so lookups must not scan them.
				Set<Entry> entries = current.getOrDefault(key, new LinkedHashSet<>());
				// Not removeAll(): it would scan the list of removed values for every entry.
				boolean changed = false;
				for (Entry entry : removed.getOrDefault(key, List.of())) {
					changed |= entries.remove(entry);
				}
				changed |= entries.addAll(added.getOrDefault(key, List.of()));
				// Rewriting is expensive, and importing the same data again changes nothing.
				if (changed) {
					writeDocument(key, entries);
				}
			}
		}
	}

	/** Protects foreign indexes from being emptied because of a wrong directory. */
	private boolean isFtsIndex() throws IOException {
		Iterable<Map.Entry<String, String>> commitData = writer.getLiveCommitData();
		if (commitData != null) {
			for (Map.Entry<String, String> entry : commitData) {
				if (entry.getKey().startsWith(COMMIT_DATA_PREFIX)) {
					return true;
				}
			}
		}
		// Earlier versions did not always write commit data.
		try (DirectoryReader reader = DirectoryReader.open(directory)) {
			FieldInfos fields = FieldInfos.getMergedFieldInfos(reader);
			return reader.maxDoc() == 0
					|| fields.fieldInfo(SUBJECT_FIELD) != null && fields.fieldInfo(ENTRY_FIELD) != null;
		}
	}

	/** Returns whether the index has been built completely and can be updated incrementally. */
	public boolean isComplete() {
		return complete;
	}

	/** Every following commit marks the index as incomplete, until {@link #commitComplete(Set)}. */
	public void markIncomplete() {
		synchronized (lock) {
			complete = false;
			setCommitData(appliedTransactions);
		}
	}

	/** Like {@link #commit(Set)}, and marks the index as complete in the same commit. */
	public void commitComplete(Set<String> transactionIds) throws IOException {
		synchronized (lock) {
			complete = true;
			try {
				commit(transactionIds);
			} catch (IOException | RuntimeException e) {
				markIncomplete();
				throw e;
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
			writer.deleteDocuments(contexts.stream().map(context -> new Term(CONTEXT_FIELD, context))
					.toArray(Term[]::new));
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
			setCommitData(transactionIds);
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

	private void setCommitData(Set<String> transactionIds) {
		Map<String, String> commitData = new HashMap<>();
		commitData.put(LAYOUT_KEY, LAYOUT);
		commitData.put(APPLIED_TRANSACTIONS_KEY, String.join(",", transactionIds));
		if (complete) {
			commitData.put(COMPLETE_KEY, "true");
		}
		writer.setLiveCommitData(commitData.entrySet());
	}

	private String commitData(String key) {
		Iterable<Map.Entry<String, String>> commitData = writer.getLiveCommitData();
		if (commitData != null) {
			for (Map.Entry<String, String> entry : commitData) {
				if (key.equals(entry.getKey())) {
					return entry.getValue();
				}
			}
		}
		return null;
	}

	/**
	 * Returns each matching subject once, with the score and snippet of its best-matching model.
	 *
	 * @param defaultLimit the maximum number of results if the request has no limit
	 */
	public List<FtsSearchHit> search(FtsSearchRequest request, int defaultLimit) throws Exception {
		IndexSearcher searcher = searcherManager.acquire();
		try {
			int maxDoc = searcher.getIndexReader().maxDoc();
			if (maxDoc == 0) {
				return List.of();
			}
			String field = request.getField() == null || request.getField().isBlank() ? null : request.getField();
			Query keywords = new SimpleQueryParser(analyzer, field == null ? ALL_TEXT_FIELD : field).parse(request.getKeywords());
			if (request.getBoost() != null) {
				keywords = new BoostQuery(keywords, request.getBoost().floatValue());
			}
			BooleanQuery.Builder query = new BooleanQuery.Builder().add(keywords, BooleanClause.Occur.MUST);
			if (request.getIriFilter() != null && !request.getIriFilter().isBlank()) {
				query.add(new TermQuery(new Term(SUBJECT_FIELD, request.getIriFilter())), BooleanClause.Occur.FILTER);
			}

			if (request.getContexts() != null) {
				query.add(new TermInSetQuery(CONTEXT_FIELD, request.getContexts().stream().map(BytesRef::new).toList()),
						BooleanClause.Occur.FILTER);
			}

			int limit = Math.min(request.getLimit() > 0 ? request.getLimit() : defaultLimit, maxDoc);
			TopGroups<BytesRef> subjects = new GroupingSearch(SUBJECT_FIELD)
					.setGroupSort(GROUP_SORT)
					.search(searcher, query.build(), 0, limit);

			Highlighter highlighter = null;
			Set<String> terms = new HashSet<>();
			if (request.isIncludeSnippet()) {
				highlighter = new Highlighter(new SimpleHTMLFormatter(), new QueryScorer(keywords));
				highlighter.setTextFragmenter(new SimpleFragmenter(80));
				for (WeightedTerm term : QueryTermExtractor.getTerms(keywords)) {
					terms.add(term.getTerm());
				}
			}
			List<FtsSearchHit> hits = new ArrayList<>(subjects.groups.length);
			StoredFields storedFields = searcher.storedFields();
			for (GroupDocs<BytesRef> subject : subjects.groups) {
				ScoreDoc best = subject.scoreDocs()[0];
				String snippet = highlighter == null ? null
						: bestSnippet(highlighter, terms, storedFields.document(best.doc, Set.of(ENTRY_FIELD)), field);
				hits.add(new FtsSearchHit(subject.groupValue().utf8ToString(), (double) best.score, snippet));
			}
			return hits;
		} finally {
			searcherManager.release(searcher);
		}
	}

	/** Returns a fragment of the literal with the most keywords, optionally only of one predicate. */
	private String bestSnippet(Highlighter highlighter, Set<String> terms, Document doc, String predicate)
			throws Exception {
		// Highlighting is expensive, but it is needed only until one literal really matches.
		Map<Integer, List<String>> valuesByTermCount = new TreeMap<>(Comparator.reverseOrder());
		for (String encoded : doc.getValues(ENTRY_FIELD)) {
			Entry entry = Entry.decode(encoded);
			if (predicate == null || predicate.equals(entry.predicate())) {
				valuesByTermCount.computeIfAbsent(countTerms(terms, entry.value()), count -> new ArrayList<>())
						.add(entry.value());
			}
		}
		for (List<String> values : valuesByTermCount.values()) {
			for (String value : values) {
				String snippet = highlighter.getBestFragment(analyzer, ALL_TEXT_FIELD, value);
				if (snippet != null) {
					return snippet;
				}
			}
		}
		return null;
	}

	private int countTerms(Set<String> terms, String value) throws IOException {
		Set<String> found = new HashSet<>();
		try (TokenStream tokens = analyzer.tokenStream(ALL_TEXT_FIELD, value)) {
			CharTermAttribute token = tokens.addAttribute(CharTermAttribute.class);
			tokens.reset();
			while (tokens.incrementToken()) {
				String term = token.toString();
				if (terms.contains(term)) {
					found.add(term);
				}
			}
			tokens.end();
		}
		return found.size();
	}

	@Override
	public void close() throws IOException {
		searcherManager.close();
		writer.close();
		directory.close();
	}

	private static Map<Key, Set<Entry>> readEntries(DirectoryReader reader, List<Key> keys) throws IOException {
		Map<Key, Set<Entry>> result = new HashMap<>();
		for (LeafReaderContext leafContext : reader.leaves()) {
			LeafReader leafReader = leafContext.reader();
			Terms terms = leafReader.terms(KEY_FIELD);
			if (terms == null) {
				continue;
			}
			Bits liveDocs = leafReader.getLiveDocs();
			StoredFields storedFields = leafReader.storedFields();
			TermsEnum termsEnum = terms.iterator();
			for (Key key : keys) {
				if (result.containsKey(key) || !termsEnum.seekExact(new BytesRef(key.encode()))) {
					continue;
				}
				PostingsEnum postings = termsEnum.postings(null, PostingsEnum.NONE);
				int docId;
				while ((docId = postings.nextDoc()) != PostingsEnum.NO_MORE_DOCS) {
					if (liveDocs == null || liveDocs.get(docId)) {
						Set<Entry> entries = new LinkedHashSet<>();
						for (String encoded : storedFields.document(docId, Set.of(ENTRY_FIELD)).getValues(ENTRY_FIELD)) {
							entries.add(Entry.decode(encoded));
						}
						result.put(key, entries);
						break;
					}
				}
			}
		}
		return result;
	}

	private void writeDocument(Key key, Collection<Entry> entries) throws IOException {
		Term keyTerm = new Term(KEY_FIELD, key.encode());
		if (entries.isEmpty()) {
			writer.deleteDocuments(keyTerm);
			return;
		}
		if (entries.size() >= LARGE_DOCUMENT_ENTRY_WARNING_THRESHOLD) {
			logger.warn("Subject {} now has {} indexed statements in one Lucene document; every further "
					+ "add or remove on it reads and rewrites all of them. Consider splitting this subject's "
					+ "data across more subjects if this keeps growing.", key.subject(), entries.size());
		}
		Document doc = new Document();
		doc.add(new StringField(KEY_FIELD, keyTerm.text(), Field.Store.NO));
		doc.add(new StringField(SUBJECT_FIELD, key.subject(), Field.Store.NO));
		// Grouping by subject requires doc values.
		doc.add(new SortedDocValuesField(SUBJECT_FIELD, new BytesRef(key.subject())));
		if (key.context() != null) {
			doc.add(new StringField(CONTEXT_FIELD, key.context(), Field.Store.NO));
		}
		for (Entry entry : entries) {
			doc.add(new StoredField(ENTRY_FIELD, entry.encode()));
			doc.add(new TextField(entry.predicate(), entry.value(), Field.Store.NO));
			doc.add(new TextField(ALL_TEXT_FIELD, entry.value(), Field.Store.NO));
		}
		writer.updateDocument(keyTerm, doc);
	}

	private static String emptyToNull(String value) {
		return value.isEmpty() ? null : value;
	}
}
