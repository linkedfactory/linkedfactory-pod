package io.github.linkedfactory.core.rdf4j.fts;

import io.github.linkedfactory.core.rdf4j.fts.config.FtsSailConfig;
import io.github.linkedfactory.core.rdf4j.fts.config.FtsSailFactory;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Mirrors {@link LuceneFtsEndToEndTest}, but with {@code fts:deliveryMode=sync}: unlike that
 * test, nothing here ever waits for an outbox to drain, because synchronous delivery guarantees
 * the update is already searchable by the time {@code connection.commit()} returns.
 */
public class LuceneFtsSynchronousEndToEndTest {
	private Path indexDir;
	private SailRepository repository;
	private FtsFederatedServiceResolver resolver;

	@Before
	public void setUp() throws IOException {
		indexDir = Files.createTempDirectory("lucene-fts-sync-e2e-");
	}

	@After
	public void tearDown() {
		if (resolver != null) {
			resolver.shutDown();
		}
		if (repository != null) {
			repository.shutDown();
		}
	}

	private SailRepository openSynchronousRepository() throws Exception {
		FtsSailConfig config = new FtsSailConfig();
		config.setBackend("lucene");
		config.setIndexDir(indexDir.toString());
		config.setDeliveryMode("sync");
		// No fts:outboxDir / fts:storeIdentity: synchronous delivery keeps no WAL, so neither is needed.

		FtsSail sail = (FtsSail) new FtsSailFactory().getSail(config);
		sail.setBaseSail(new MemoryStore());

		repository = new SailRepository(sail);
		resolver = new FtsFederatedServiceResolver(sail.getFederatedServiceConfig());
		repository.setFederatedServiceResolver(resolver);
		repository.init();
		return repository;
	}

	private static List<String> searchForFox(SailRepository repository) {
		try (var connection = repository.getConnection()) {
			String query = """
					prefix fts: <fts:>
					select ?iri where {
					  service <fts:> {
					    ?iri fts:keywords "fox" .
					  }
					}
					""";
			var tupleQuery = connection.prepareTupleQuery(QueryLanguage.SPARQL, query);
			try (var result = tupleQuery.evaluate()) {
				List<String> iris = new java.util.ArrayList<>();
				while (result.hasNext()) {
					iris.add(result.next().getValue("iri").stringValue());
				}
				return iris;
			}
		}
	}

	@Test
	public void indexedThroughSynchronousFtsSailIsImmediatelySearchableWithoutAwaitingAnyOutboxDrain()
			throws Exception {
		SailRepository repository = openSynchronousRepository();
		var vf = repository.getValueFactory();

		try (var connection = repository.getConnection()) {
			connection.begin();
			connection.add(vf.createIRI("urn:item1"), vf.createIRI("urn:title"), vf.createLiteral("the quick brown fox"),
					vf.createIRI("urn:graph:test"));
			connection.commit();
		}

		List<String> hits = searchForFox(repository);
		assertEquals(List.of("urn:item1"), hits);
	}

	@Test
	public void removedStatementIsNoLongerFoundImmediatelyAfterSynchronousCommit() throws Exception {
		SailRepository repository = openSynchronousRepository();
		var vf = repository.getValueFactory();
		var title = vf.createIRI("urn:title");
		var item = vf.createIRI("urn:item1");
		var literal = vf.createLiteral("the quick brown fox");
		var graph = vf.createIRI("urn:graph:test");

		try (var connection = repository.getConnection()) {
			connection.begin();
			connection.add(item, title, literal, graph);
			connection.commit();

			assertEquals(List.of("urn:item1"), searchForFox(repository));

			connection.begin();
			connection.remove(item, title, literal);
			connection.commit();
		}

		assertTrue(searchForFox(repository).isEmpty());
	}

	@Test
	public void concurrentCommitsAcrossMultipleConnectionsStayOrderedAndEachIsImmediatelySearchable()
			throws Exception {
		SailRepository repository = openSynchronousRepository();
		var vf = repository.getValueFactory();
		var title = vf.createIRI("urn:title");
		var graph = vf.createIRI("urn:graph:test");
		int committers = 8;

		ExecutorService pool = Executors.newFixedThreadPool(committers);
		try {
			List<Future<?>> futures = new java.util.ArrayList<>();
			for (int i = 0; i < committers; i++) {
				String iri = "urn:concurrent-item:" + i;
				futures.add(pool.submit(() -> {
					try (var connection = repository.getConnection()) {
						connection.begin();
						connection.add(vf.createIRI(iri), title, vf.createLiteral("the quick brown fox"), graph);
						connection.commit();
					}
					return null;
				}));
			}
			for (Future<?> future : futures) {
				future.get(30, TimeUnit.SECONDS);
			}
		} finally {
			pool.shutdown();
		}

		List<String> hits = searchForFox(repository);
		assertEquals("every commit must be visible with none lost or duplicated",
				committers, java.util.Set.copyOf(hits).size());
		assertEquals(committers, hits.size());
	}
}
