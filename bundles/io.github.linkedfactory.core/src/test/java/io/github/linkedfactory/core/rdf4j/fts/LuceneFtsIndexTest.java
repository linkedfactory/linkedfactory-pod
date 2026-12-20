package io.github.linkedfactory.core.rdf4j.fts;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.BytesRef;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class LuceneFtsIndexTest {
	private final SimpleValueFactory vf = SimpleValueFactory.getInstance();
	private Path indexDir;
	private LuceneFtsIndex index;
	private LuceneFtsSearchService searchService;
	private LuceneFtsSearchBackend searchBackend;

	@Before
	public void setUp() throws IOException {
		indexDir = Files.createTempDirectory("lucene-fts-");
		index = new LuceneFtsIndex(indexDir);
		searchService = new LuceneFtsSearchService(index);
		searchBackend = new LuceneFtsSearchBackend(index);
	}

	@After
	public void tearDown() throws Exception {
		index.close();
		deleteRecursively(indexDir);
	}

	@Test
	public void indexesLiteralAndFindsItByKeyword() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		Statement stmt = vf.createStatement(s1, title, vf.createLiteral("The quick brown fox"));

		commit(Set.of(stmt), Set.of());

		List<FtsSearchHit> hits = searchBackend.search(new FtsSearchRequest("quick", null, 10, null, false, null));
		assertEquals(1, hits.size());
		assertEquals("urn:item:1", hits.get(0).getIri());
	}

	@Test
	public void searchOnSpecificFieldOnlyMatchesThatPredicate() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		IRI body = vf.createIRI("urn:body");
		commit(Set.of(
				vf.createStatement(s1, title, vf.createLiteral("fox")),
				vf.createStatement(s1, body, vf.createLiteral("unrelated text"))
		), Set.of());

		List<FtsSearchHit> onTitle = searchBackend.search(new FtsSearchRequest("fox", "urn:title", 10, null, false, null));
		assertEquals(1, onTitle.size());

		List<FtsSearchHit> onBody = searchBackend.search(new FtsSearchRequest("fox", "urn:body", 10, null, false, null));
		assertEquals(0, onBody.size());
	}

	@Test
	public void removingStatementDropsItFromResults() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		Statement stmt = vf.createStatement(s1, title, vf.createLiteral("fox"));

		commit(Set.of(stmt), Set.of());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());

		commit(Set.of(), Set.of(stmt));
		assertEquals(0, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
	}

	@Test
	public void updatingOneFieldKeepsOtherFieldsOnSameDocument() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		IRI body = vf.createIRI("urn:body");
		Statement titleStmt = vf.createStatement(s1, title, vf.createLiteral("fox"));
		Statement bodyStmt = vf.createStatement(s1, body, vf.createLiteral("hound"));
		commit(Set.of(titleStmt, bodyStmt), Set.of());

		commit(Set.of(), Set.of(titleStmt));

		assertEquals(0, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());
	}

	@Test
	public void clearWipesEverything() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		commit(Set.of(vf.createStatement(s1, title, vf.createLiteral("fox"))), Set.of());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());

		searchService.begin();
		searchService.clear();
		searchService.commit();

		assertEquals(0, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
	}

	@Test
	public void clearThenAddInSameTransactionKeepsTheReAddedStatement() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		commit(Set.of(vf.createStatement(s1, title, vf.createLiteral("fox"))), Set.of());

		searchService.begin();
		searchService.clear();
		searchService.addRemoveStatements(Set.of(vf.createStatement(s1, title, vf.createLiteral("fox"))), Set.of());
		searchService.commit();

		assertEquals(1, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
	}

	@Test
	public void clearContextsOnlyRemovesMatchingGraph() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI s2 = vf.createIRI("urn:item:2");
		IRI title = vf.createIRI("urn:title");
		IRI ctxA = vf.createIRI("urn:ctx:a");
		IRI ctxB = vf.createIRI("urn:ctx:b");

		commit(Set.of(
				vf.createStatement(s1, title, vf.createLiteral("fox"), ctxA),
				vf.createStatement(s2, title, vf.createLiteral("fox"), ctxB)
		), Set.of());
		assertEquals(2, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());

		searchService.begin();
		searchService.clearContexts(ctxA);
		searchService.commit();

		List<FtsSearchHit> remaining = searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null));
		assertEquals(1, remaining.size());
		assertEquals("urn:item:2", remaining.get(0).getIri());
	}

	@Test
	public void clearContextsOnASubjectWithAMixOfContextsKeepsOnlyTheUnrelatedEntries() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		IRI body = vf.createIRI("urn:body");
		IRI ctxA = vf.createIRI("urn:ctx:a");
		Statement inContext = vf.createStatement(s1, title, vf.createLiteral("fox"), ctxA);
		Statement noContext = vf.createStatement(s1, body, vf.createLiteral("hound"));
		commit(Set.of(inContext, noContext), Set.of());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());

		searchService.begin();
		searchService.clearContexts(ctxA);
		searchService.commit();

		assertEquals("the context-scoped entry must be cleared",
				0, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
		assertEquals("the entry without a context on the same subject must survive",
				1, searchBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());
	}

	@Test
	public void clearContextsOnASubjectWithTwoNamedContextsKeepsTheOtherContextsEntry() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		IRI body = vf.createIRI("urn:body");
		IRI ctxA = vf.createIRI("urn:ctx:a");
		IRI ctxB = vf.createIRI("urn:ctx:b");
		commit(Set.of(
				vf.createStatement(s1, title, vf.createLiteral("fox"), ctxA),
				vf.createStatement(s1, body, vf.createLiteral("hound"), ctxB)
		), Set.of());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());

		searchService.begin();
		searchService.clearContexts(ctxA);
		searchService.commit();

		assertEquals("the cleared context's entry must be removed",
				0, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
		assertEquals("the other named context on the same subject must survive",
				1, searchBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());
	}

	@Test
	public void clearContextsSurvivesAFreshIndexReopenOnTheSameDirectory() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		IRI body = vf.createIRI("urn:body");
		IRI ctxA = vf.createIRI("urn:ctx:a");
		commit(Set.of(
				vf.createStatement(s1, title, vf.createLiteral("fox"), ctxA),
				vf.createStatement(s1, body, vf.createLiteral("hound"))
		), Set.of());

		searchService.begin();
		searchService.clearContexts(ctxA);
		searchService.commit();

		// Close and reopen a brand-new index/writer/reader on the same directory instead of
		// reusing the live in-process one, so this proves the clear was actually committed to
		// disk rather than only visible through the reader that already observed the change.
		index.close();
		index = new LuceneFtsIndex(indexDir);
		searchBackend = new LuceneFtsSearchBackend(index);

		assertEquals("the context clear must be durable across a fresh index reopen",
				0, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
		assertEquals("the entry without a context must survive the reopen",
				1, searchBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());
	}

	@Test
	public void clearContextsIgnoresSubjectsThatOnlyHaveEntriesWithoutAContext() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		IRI ctxA = vf.createIRI("urn:ctx:a");
		commit(Set.of(vf.createStatement(s1, title, vf.createLiteral("fox"))), Set.of());

		searchService.begin();
		searchService.clearContexts(ctxA);
		searchService.commit();

		assertEquals(1, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
	}

	@Test
	public void unrelatedEntriesSurviveWhenASubjectsLivePostingFollowsADeletedOneInTheSameSegment() throws Exception {
		// Force a Lucene segment where the subject term's postings have a deleted document
		// before the live one: readEntries must keep scanning past the deleted
		// posting instead of treating the first match as "this subject has no current entries".
		java.lang.reflect.Field writerField = LuceneFtsIndex.class.getDeclaredField("writer");
		writerField.setAccessible(true);
		IndexWriter rawWriter = (IndexWriter) writerField.get(index);
		rawWriter.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);

		rawWriter.addDocument(currentDocument("urn:item:1", "urn:body", "fox"));
		rawWriter.addDocument(currentDocument("urn:item:1", "urn:body", "hound"));
		rawWriter.commit();
		try (DirectoryReader nrt = DirectoryReader.open(rawWriter)) {
			rawWriter.tryDeleteDocument(nrt, 0);
		}
		rawWriter.commit();

		IRI s1 = vf.createIRI("urn:item:1");
		IRI body = vf.createIRI("urn:body");

		searchService.begin();
		searchService.addRemoveStatements(Set.of(vf.createStatement(s1, body, vf.createLiteral("badger"))), Set.of());
		searchService.clearContexts(vf.createIRI("urn:ctx:unrelated"));
		searchService.addRemoveStatements(Set.of(vf.createStatement(s1, body, vf.createLiteral("otter"))), Set.of());
		searchService.commit();

		assertEquals("the live entry behind the deleted posting must not be silently dropped",
				1, searchBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());
		assertEquals("entries added during the same transaction must be searchable",
				1, searchBackend.search(new FtsSearchRequest("badger", null, 10, null, false, null)).size());
		assertEquals("entries added during the same transaction must be searchable",
				1, searchBackend.search(new FtsSearchRequest("otter", null, 10, null, false, null)).size());
	}

	@Test
	public void keywordsMatchAcrossLiteralsOfAResourceButPhrasesDoNot() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		commit(new LinkedHashSet<>(List.of(
				vf.createStatement(s1, vf.createIRI("urn:title"), vf.createLiteral("strain")),
				vf.createStatement(s1, vf.createIRI("urn:body"), vf.createLiteral("gauge")))), Set.of());

		assertEquals(1, searchBackend.search(new FtsSearchRequest("+strain +gauge", null, 10, null, false, null)).size());
		assertEquals(0, searchBackend.search(new FtsSearchRequest("\"strain gauge\"", null, 10, null, false, null)).size());
	}

	@Test
	public void keywordsDoNotMatchAcrossModels() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		commit(Set.of(
				vf.createStatement(s1, title, vf.createLiteral("strain"), vf.createIRI("urn:ctx:a")),
				vf.createStatement(s1, title, vf.createLiteral("gauge"), vf.createIRI("urn:ctx:b"))), Set.of());

		assertEquals(0, searchBackend.search(new FtsSearchRequest("+strain +gauge", null, 10, null, false, null)).size());
	}

	@Test
	public void aResourceInSeveralModelsIsReturnedOnceWithItsBestModel() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI s2 = vf.createIRI("urn:item:2");
		IRI title = vf.createIRI("urn:title");
		Set<Statement> adds = new LinkedHashSet<>();
		for (int i = 0; i < 20; i++) {
			adds.add(vf.createStatement(s1, title, vf.createLiteral("fox with a much longer description " + i),
					vf.createIRI("urn:ctx:" + i)));
		}
		adds.add(vf.createStatement(s1, title, vf.createLiteral("red fox"), vf.createIRI("urn:ctx:best")));
		adds.add(vf.createStatement(s2, title, vf.createLiteral("fox next to some other animal"), vf.createIRI("urn:ctx:0")));
		commit(adds, Set.of());

		List<FtsSearchHit> hits = searchBackend.search(new FtsSearchRequest("fox", null, 2, null, true, null));
		assertEquals("the limit counts resources, not documents",
				List.of("urn:item:1", "urn:item:2"), hits.stream().map(FtsSearchHit::getIri).toList());
		assertEquals("red <B>fox</B>", hits.get(0).getSnippet());
		assertTrue(hits.get(0).getScore() > hits.get(1).getScore());
	}

	@Test
	public void snippetComesFromTheMatchingValueOfAFieldWithSeveralValues() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		commit(new LinkedHashSet<>(List.of(
				vf.createStatement(s1, title, vf.createLiteral("hound")),
				vf.createStatement(s1, title, vf.createLiteral("fox")))), Set.of());

		assertEquals("<B>fox</B>", searchBackend.search(
				new FtsSearchRequest("fox", "urn:title", 10, null, true, null)).get(0).getSnippet());
	}

	@Test
	public void snippetComesFromTheLiteralThatMatchesBest() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		commit(new LinkedHashSet<>(List.of(
				vf.createStatement(s1, title, vf.createLiteral("gauge")),
				vf.createStatement(s1, title, vf.createLiteral("gauge for strain")),
				vf.createStatement(s1, title, vf.createLiteral("strain gauge")))), Set.of());

		assertEquals("<B>gauge</B> for <B>strain</B>", snippet("strain gauge"));
		assertEquals("<B>strain</B> <B>gauge</B>", snippet("\"strain gauge\""));
		assertEquals("<B>gauge</B>", snippet("gau*"));
	}

	private String snippet(String keywords) throws Exception {
		return searchBackend.search(new FtsSearchRequest(keywords, null, 10, null, true, null)).get(0).getSnippet();
	}

	@Test
	public void discardsTheContentOfAnIndexOfAnIncompatibleVersion() throws Exception {
		Path oldDir = indexWithFields("subject", "_entry");
		try (LuceneFtsIndex replaced = new LuceneFtsIndex(oldDir)) {
			assertFalse(replaced.isComplete());
			assertTrue(replaced.search(new FtsSearchRequest("fox", null, 10, null, false, null), 10).isEmpty());
			// Lucene would reject this document if it still knew the former types of the fields.
			LuceneFtsSearchService service = new LuceneFtsSearchService(replaced);
			service.addRemoveStatements(Set.of(vf.createStatement(vf.createIRI("urn:new"), vf.createIRI("urn:title"),
					vf.createLiteral("fox"))), Set.of());
			service.commit();
			assertEquals(1, replaced.search(new FtsSearchRequest("fox", null, 10, null, false, null), 10).size());
		}
		deleteRecursively(oldDir);
	}

	@Test
	public void rejectsAForeignIndexAndLeavesItUnchanged() throws Exception {
		Path foreignDir = indexWithFields("subject", "body");
		// The second attempt shows that the first one released the index.
		for (int attempt = 0; attempt < 2; attempt++) {
			try {
				new LuceneFtsIndex(foreignDir);
				throw new AssertionError("Expected the foreign index to be rejected");
			} catch (IOException expected) {
				assertTrue(expected.getMessage(), expected.getMessage().contains("was not created by Pod"));
			}
		}
		try (FSDirectory directory = FSDirectory.open(foreignDir);
				DirectoryReader reader = DirectoryReader.open(directory)) {
			assertEquals(1, reader.numDocs());
		}
		deleteRecursively(foreignDir);
	}

	private static Path indexWithFields(String... fields) throws IOException {
		Path dir = Files.createTempDirectory("lucene-fts-other-");
		try (FSDirectory directory = FSDirectory.open(dir);
				IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
			Document doc = new Document();
			for (String field : fields) {
				doc.add(new StringField(field, "fox", Field.Store.YES));
			}
			writer.addDocument(doc);
		}
		return dir;
	}

	@Test
	public void boostAndLimitAreHonored() throws Exception {
		IRI title = vf.createIRI("urn:title");
		Set<Statement> adds = new java.util.LinkedHashSet<>();
		for (int i = 0; i < 5; i++) {
			adds.add(vf.createStatement(vf.createIRI("urn:item:" + i), title, vf.createLiteral("fox number " + i)));
		}
		commit(adds, Set.of());

		List<FtsSearchHit> limited = searchBackend.search(new FtsSearchRequest("fox", null, 2, null, false, null));
		assertEquals(2, limited.size());

		List<FtsSearchHit> boosted = searchBackend.search(new FtsSearchRequest("fox", null, 10, 5.0, false, null));
		assertEquals(5, boosted.size());
		assertTrue(boosted.get(0).getScore() > 0);
	}

	@Test
	public void snippetIsReturnedWhenRequested() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		commit(Set.of(vf.createStatement(s1, title, vf.createLiteral("the quick brown fox jumps"))), Set.of());

		List<FtsSearchHit> hits = searchBackend.search(new FtsSearchRequest("fox", null, 10, null, true, null));
		assertEquals(1, hits.size());
		assertTrue(hits.get(0).getSnippet() != null && hits.get(0).getSnippet().contains("fox"));

		List<FtsSearchHit> withoutSnippet = searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null));
		assertNull(withoutSnippet.get(0).getSnippet());
	}

	@Test
	public void snippetComesFromTheSearchedField() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		commit(Set.of(
				vf.createStatement(s1, vf.createIRI("urn:title"), vf.createLiteral("the quick fox")),
				vf.createStatement(s1, vf.createIRI("urn:body"), vf.createLiteral("a lazy fox"))
		), Set.of());

		FtsSearchHit hit = searchBackend.search(
				new FtsSearchRequest("fox", "urn:body", 10, null, true, null)).get(0);
		assertEquals("urn:item:1", hit.getIri());
		assertTrue(hit.getSnippet().contains("lazy"));
		assertFalse(hit.getSnippet().contains("quick"));
	}

	@Test
	public void updateWithoutEffectDoesNotRewriteDocuments() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		Statement existing = vf.createStatement(s1, title, vf.createLiteral("fox"));
		Statement missing = vf.createStatement(s1, title, vf.createLiteral("hound"));
		commit(Set.of(existing), Set.of());
		List<String> segments = segmentNames();

		commit(Set.of(existing), Set.of(missing));
		commit(Set.of(), Set.of(vf.createStatement(vf.createIRI("urn:item:2"), title, vf.createLiteral("fox"))));
		assertEquals(segments, segmentNames());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());

		commit(Set.of(missing), Set.of());
		assertNotEquals(segments, segmentNames());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());
	}

	private List<String> segmentNames() throws IOException {
		try (FSDirectory directory = FSDirectory.open(indexDir)) {
			return SegmentInfos.readLatestCommit(directory).asList().stream().map(info -> info.info.name).toList();
		}
	}

	@Test
	public void iriFilterRestrictsToOneSubject() throws Exception {
		IRI title = vf.createIRI("urn:title");
		commit(Set.of(
				vf.createStatement(vf.createIRI("urn:item:1"), title, vf.createLiteral("fox")),
				vf.createStatement(vf.createIRI("urn:item:2"), title, vf.createLiteral("fox"))
		), Set.of());

		List<FtsSearchHit> filtered = searchBackend.search(
				new FtsSearchRequest("fox", null, 10, null, false, "urn:item:2"));
		assertEquals(1, filtered.size());
		assertEquals("urn:item:2", filtered.get(0).getIri());
	}

	@Test
	public void searchToleratesLuceneSpecialCharactersInsteadOfThrowing() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		commit(Set.of(vf.createStatement(s1, title, vf.createLiteral("fox"))), Set.of());

		List<FtsSearchHit> hits = searchBackend.search(
				new FtsSearchRequest("fox AND (unterminated: / + - [ ] \" ", null, 10, null, false, null));
		assertTrue(hits.size() >= 0);
	}

	@Test
	public void removingOneLanguageTaggedLiteralDoesNotRemoveAnotherWithSameLexicalValue() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		Statement en = vf.createStatement(s1, title, vf.createLiteral("cat", "en"));
		Statement fr = vf.createStatement(s1, title, vf.createLiteral("cat", "fr"));
		commit(Set.of(en, fr), Set.of());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("cat", null, 10, null, false, null)).size());

		commit(Set.of(), Set.of(en));

		assertEquals("removing the @en literal must not remove the distinct @fr literal with the same lexical value",
				1, searchBackend.search(new FtsSearchRequest("cat", null, 10, null, false, null)).size());
	}

	@Test
	public void removingPlainLiteralDoesNotRemoveLanguageTaggedLiteralWithSameLexicalValue() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		Statement plain = vf.createStatement(s1, title, vf.createLiteral("cat"));
		Statement en = vf.createStatement(s1, title, vf.createLiteral("cat", "en"));
		commit(Set.of(plain, en), Set.of());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("cat", null, 10, null, false, null)).size());

		commit(Set.of(), Set.of(plain));

		assertEquals("removing the plain literal must not remove the distinct @en literal with the same lexical value",
				1, searchBackend.search(new FtsSearchRequest("cat", null, 10, null, false, null)).size());
	}

	@Test
	public void removingTypedLiteralDoesNotRemoveDifferentlyTypedLiteralWithSameLexicalValue() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		Statement asString = vf.createStatement(s1, title, vf.createLiteral("42", org.eclipse.rdf4j.model.vocabulary.XSD.STRING));
		Statement asInt = vf.createStatement(s1, title, vf.createLiteral("42", org.eclipse.rdf4j.model.vocabulary.XSD.INT));
		commit(Set.of(asString, asInt), Set.of());
		assertEquals(1, searchBackend.search(new FtsSearchRequest("42", null, 10, null, false, null)).size());

		commit(Set.of(), Set.of(asString));

		assertEquals("removing the xsd:string literal must not remove the distinct xsd:int literal with the same lexical value",
				1, searchBackend.search(new FtsSearchRequest("42", null, 10, null, false, null)).size());
	}

	@Test
	public void literalValueContainingTheEntryDelimiterRoundTripsThroughAddAndRemove() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		String withDelimiter = "left\u0001right";
		Statement stmt = vf.createStatement(s1, title, vf.createLiteral(withDelimiter));
		commit(Set.of(stmt), Set.of());

		assertEquals("a literal containing the entry delimiter must still be searchable",
				1, searchBackend.search(new FtsSearchRequest("left", null, 10, null, false, null)).size());

		commit(Set.of(), Set.of(stmt));

		assertEquals("removing the exact same literal must succeed, proving decode reconstructed "
				+ "the delimiter byte inside the value rather than truncating or misparsing it",
				0, searchBackend.search(new FtsSearchRequest("left", null, 10, null, false, null)).size());
	}

	@Test
	public void literalValueWithMultipleEntryDelimitersRoundTripsThroughAddAndRemove() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI title = vf.createIRI("urn:title");
		String withDelimiters = "\u0001\u0001needle\u0001haystack\u0001";
		Statement stmt = vf.createStatement(s1, title, vf.createLiteral(withDelimiters));
		commit(Set.of(stmt), Set.of());

		assertEquals("a literal made mostly of entry delimiters must still be searchable",
				1, searchBackend.search(new FtsSearchRequest("needle", null, 10, null, false, null)).size());

		commit(Set.of(), Set.of(stmt));

		assertEquals("removing the exact same literal must succeed even with several delimiter "
				+ "bytes inside the value",
				0, searchBackend.search(new FtsSearchRequest("needle", null, 10, null, false, null)).size());
	}

	@Test
	public void operationsWithinOneTransactionApplyInOriginalOrder() throws Exception {
		IRI s1 = vf.createIRI("urn:item:1");
		IRI s2 = vf.createIRI("urn:item:2");
		IRI title = vf.createIRI("urn:title");
		IRI ctx = vf.createIRI("urn:ctx:a");
		Statement before = vf.createStatement(s1, title, vf.createLiteral("fox"), ctx);
		Statement after = vf.createStatement(s2, title, vf.createLiteral("hound"), ctx);

		searchService.begin();
		searchService.addRemoveStatements(Set.of(before), Set.of());
		searchService.clearContexts(ctx);
		searchService.addRemoveStatements(Set.of(after), Set.of());
		searchService.commit();

		assertEquals("statement added before the context clear must not survive it",
				0, searchBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
		assertEquals("statement added after the context clear must survive",
				1, searchBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());
	}

	@Test
	public void failedOperationDoesNotMakePartialUpdateVisibleAndRetryConverges() throws Exception {
		Path failingDir = Files.createTempDirectory("lucene-fts-atomicity-");
		try (FailingLuceneFtsIndex failingIndex = new FailingLuceneFtsIndex(failingDir)) {
			LuceneFtsSearchService failingService = new LuceneFtsSearchService(failingIndex);
			LuceneFtsSearchBackend failingBackend = new LuceneFtsSearchBackend(failingIndex);

			IRI s1 = vf.createIRI("urn:item:1");
			IRI s2 = vf.createIRI("urn:item:2");
			IRI title = vf.createIRI("urn:title");
			IRI ctx = vf.createIRI("urn:ctx:a");
			IRI otherCtx = vf.createIRI("urn:ctx:b");
			Statement baseline = vf.createStatement(s1, title, vf.createLiteral("fox"), ctx);

			failingService.begin();
			failingService.addRemoveStatements(Set.of(baseline), Set.of());
			failingService.commit();
			assertEquals(1, failingBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());

			Statement newStatement = vf.createStatement(s2, title, vf.createLiteral("hound"), otherCtx);
			failingService.begin();
			failingService.addRemoveStatements(Set.of(newStatement), Set.of());
			try {
				failingService.clearContexts(ctx);
				throw new AssertionError("Expected the simulated backend failure to propagate");
			} catch (IOException expected) {
				// simulated failure partway through the update, as the real backend could throw
			}

			assertEquals("a partially applied update must not become visible before a successful commit",
					0, failingBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());
			assertEquals("the baseline statement committed before the failed attempt must be unaffected",
					1, failingBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());

			failingService.begin();
			failingService.addRemoveStatements(Set.of(newStatement), Set.of());
			failingService.clearContexts(ctx);
			failingService.commit();

			assertEquals("the retried update's clearContexts must take effect once it succeeds",
					0, failingBackend.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
			assertEquals("the retried update's add must take effect once it succeeds",
					1, failingBackend.search(new FtsSearchRequest("hound", null, 10, null, false, null)).size());
		} finally {
			deleteRecursively(failingDir);
		}
	}

	@Test
	public void concurrentCommitsOnSharedServiceDoNotLoseStatements() throws Exception {
		int threads = 4;
		int perThread = 50;
		ExecutorService pool = Executors.newFixedThreadPool(threads);
		CountDownLatch start = new CountDownLatch(1);
		List<Future<Void>> futures = new java.util.ArrayList<>();
		IRI title = vf.createIRI("urn:title");

		try {
			for (int t = 0; t < threads; t++) {
				final int threadIndex = t;
				futures.add(pool.submit(() -> {
					start.await(30, TimeUnit.SECONDS);
					for (int i = 0; i < perThread; i++) {
						IRI subject = vf.createIRI("urn:item:" + threadIndex + ":" + i);
						commit(Set.of(vf.createStatement(subject, title, vf.createLiteral("fox"))), Set.of());
					}
					return null;
				}));
			}
			start.countDown();
			for (Future<Void> future : futures) {
				future.get(2, TimeUnit.MINUTES);
			}
		} finally {
			pool.shutdownNow();
		}

		List<FtsSearchHit> hits = searchBackend.search(new FtsSearchRequest("fox", null, threads * perThread + 1, null, false, null));
		assertEquals(threads * perThread, hits.size());
	}

	@Test
	public void batchSpanningMultipleInternalChunksIndexesAndRemovesEveryEntryCorrectly() throws Exception {
		IRI title = vf.createIRI("urn:title");
		int total = 4_500;
		Set<Statement> adds = new java.util.LinkedHashSet<>();
		for (int i = 0; i < total; i++) {
			adds.add(vf.createStatement(vf.createIRI("urn:item:" + i), title, vf.createLiteral("fox " + i)));
		}
		commit(adds, Set.of());

		for (int i = 0; i < total; i++) {
			assertEquals("urn:item:" + i + " must be searchable",
					1, searchBackend.search(new FtsSearchRequest("\"fox " + i + "\"", null, 10, null, false, null)).size());
		}

		Set<Statement> removes = new java.util.LinkedHashSet<>();
		for (int i = 0; i < total; i += 2) {
			removes.add(vf.createStatement(vf.createIRI("urn:item:" + i), title, vf.createLiteral("fox " + i)));
		}
		commit(Set.of(), removes);

		for (int i = 0; i < total; i++) {
			int expected = (i % 2 == 0) ? 0 : 1;
			assertEquals("urn:item:" + i + " removal state after a batch spanning multiple internal chunks",
					expected, searchBackend.search(new FtsSearchRequest("\"fox " + i + "\"", null, 10, null, false, null)).size());
		}
	}

	/** With a quadratic comparison of old and new values, the first update alone takes about two minutes. */
	@Test(timeout = 60_000)
	public void addingAndRemovingManyValuesOfOneSubjectIsNotQuadratic() throws Exception {
		IRI subject = vf.createIRI("urn:item:large");
		IRI title = vf.createIRI("urn:title");
		int count = 60_000;
		Set<Statement> all = new LinkedHashSet<>();
		Set<Statement> firstHalf = new LinkedHashSet<>();
		for (int i = 0; i < count; i++) {
			Statement statement = vf.createStatement(subject, title, vf.createLiteral("word" + i));
			all.add(statement);
			if (i < count / 2) {
				firstHalf.add(statement);
			}
		}

		commit(all, Set.of());
		commit(Set.of(), firstHalf);

		assertEquals(0, searchBackend.search(new FtsSearchRequest("word0", null, 10, null, false, null)).size());
		assertEquals(0, searchBackend.search(
				new FtsSearchRequest("word" + (count / 2 - 1), null, 10, null, false, null)).size());
		assertEquals(1, searchBackend.search(
				new FtsSearchRequest("word" + count / 2, null, 10, null, false, null)).size());
		assertEquals(1, searchBackend.search(
				new FtsSearchRequest("word" + (count - 1), null, 10, null, false, null)).size());
	}

	private void commit(Set<Statement> added, Set<Statement> removed) throws Exception {
		searchService.begin();
		searchService.addRemoveStatements(added, removed);
		searchService.commit();
	}

	/** Mirrors LuceneFtsIndex.writeDocument just enough to seed a raw segment directly. */
	private static Document currentDocument(String subject, String predicate, String value) {
		Document doc = new Document();
		doc.add(new StringField("_key", subject, Field.Store.NO));
		doc.add(new StringField("subject", subject, Field.Store.NO));
		doc.add(new SortedDocValuesField("subject", new BytesRef(subject)));
		doc.add(new StoredField("_entry",
				String.join("\u0001", predicate, "", "http://www.w3.org/2001/XMLSchema#string", value)));
		doc.add(new TextField(predicate, value, Field.Store.NO));
		doc.add(new TextField("_all", value, Field.Store.NO));
		return doc;
	}

	private static void deleteRecursively(Path dir) throws IOException {
		if (!Files.exists(dir)) {
			return;
		}
		try (var stream = Files.walk(dir)) {
			stream.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
				try {
					Files.deleteIfExists(p);
				} catch (IOException ignored) {
				}
			});
		}
	}

	private static final class FailingLuceneFtsIndex extends LuceneFtsIndex {
		private boolean failOnce = true;

		FailingLuceneFtsIndex(Path indexDir) throws IOException {
			super(indexDir);
		}

		@Override
		public void clearContexts(Set<String> contexts) throws IOException {
			if (failOnce) {
				failOnce = false;
				throw new IOException("Simulated backend failure");
			}
			super.clearContexts(contexts);
		}
	}
}
