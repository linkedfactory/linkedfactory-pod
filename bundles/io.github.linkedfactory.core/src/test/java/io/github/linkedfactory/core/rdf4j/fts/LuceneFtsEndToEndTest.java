package io.github.linkedfactory.core.rdf4j.fts;

import io.github.linkedfactory.core.rdf4j.fts.config.FtsSailConfig;
import io.github.linkedfactory.core.rdf4j.fts.config.FtsSailFactory;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class LuceneFtsEndToEndTest {
	private Path indexDir;
	private SailRepository repository;
	private FtsFederatedServiceResolver resolver;

	@Before
	public void setUp() throws IOException {
		indexDir = Files.createTempDirectory("lucene-fts-e2e-");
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

	@Test
	public void indexedThroughFtsSailIsSearchableThroughDefaultFederatedServiceResolver() throws Exception {
		FtsSailConfig config = new FtsSailConfig();
		config.setBackend("lucene");
		config.setIndexDir(indexDir.toString());
		config.setOutboxDir(Files.createTempDirectory("lucene-fts-e2e-outbox-").toString());
		config.setStoreIdentity("lucene-fts-e2e-store");

		FtsSail sail = (FtsSail) new FtsSailFactory().getSail(config);
		sail.setBaseSail(new MemoryStore());

		repository = new SailRepository(sail);
		resolver = new FtsFederatedServiceResolver(sail.getFederatedServiceConfig());
		repository.setFederatedServiceResolver(resolver);
		repository.init();

		try (var connection = repository.getConnection()) {
			var vf = connection.getValueFactory();
			connection.begin();
			connection.add(vf.createIRI("urn:item1"), vf.createIRI("urn:title"), vf.createLiteral("the quick brown fox"),
					vf.createIRI("urn:graph:test"));
			connection.commit();
		}
		awaitOutboxDrained(sail);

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
				assertTrue(result.hasNext());
				assertEquals("urn:item1", result.next().getValue("iri").stringValue());
				assertFalse(result.hasNext());
			}
		}
	}

	@Test
	public void defaultLimitAppliesUnlessTheQuerySetsALimit() throws Exception {
		FtsSailConfig config = new FtsSailConfig();
		config.setBackend("lucene");
		config.setIndexDir(indexDir.toString());
		config.setDeliveryMode("sync");
		config.setDefaultLimit(2);

		FtsSail sail = (FtsSail) new FtsSailFactory().getSail(config);
		sail.setBaseSail(new MemoryStore());

		repository = new SailRepository(sail);
		resolver = new FtsFederatedServiceResolver(sail.getFederatedServiceConfig());
		repository.setFederatedServiceResolver(resolver);
		repository.init();

		try (var connection = repository.getConnection()) {
			var vf = connection.getValueFactory();
			connection.begin();
			for (int i = 0; i < 5; i++) {
				connection.add(vf.createIRI("urn:item" + i), vf.createIRI("urn:title"), vf.createLiteral("fox " + i));
			}
			connection.commit();

			String query = "prefix fts: <fts:> select ?iri where { service <fts:> { ?iri fts:keywords 'fox' %s } }";
			try (var result = connection.prepareTupleQuery(query.formatted("")).evaluate()) {
				assertEquals(2, result.stream().count());
			}
			try (var result = connection.prepareTupleQuery(query.formatted("; fts:limit 4")).evaluate()) {
				assertEquals(4, result.stream().count());
			}
		}
	}

	private static void awaitOutboxDrained(FtsSail sail) throws Exception {
		long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
		while (sail.getOutboxStatus().recordCount() != 0 && System.nanoTime() < deadline) {
			Thread.sleep(10);
		}
		assertEquals(0, sail.getOutboxStatus().recordCount());
	}

	@Test
	public void removedStatementIsNoLongerFoundAfterCommit() throws Exception {
		FtsSailConfig config = new FtsSailConfig();
		config.setBackend("lucene");
		config.setIndexDir(indexDir.toString());
		config.setOutboxDir(Files.createTempDirectory("lucene-fts-e2e-outbox-").toString());
		config.setStoreIdentity("lucene-fts-e2e-store");

		FtsSail sail = (FtsSail) new FtsSailFactory().getSail(config);
		sail.setBaseSail(new MemoryStore());

		repository = new SailRepository(sail);
		resolver = new FtsFederatedServiceResolver(sail.getFederatedServiceConfig());
		repository.setFederatedServiceResolver(resolver);
		repository.init();

		var title = repository.getValueFactory().createIRI("urn:title");
		var item = repository.getValueFactory().createIRI("urn:item1");
		var literal = repository.getValueFactory().createLiteral("the quick brown fox");
		var graph = repository.getValueFactory().createIRI("urn:graph:test");

		try (var connection = repository.getConnection()) {
			connection.begin();
			connection.add(item, title, literal, graph);
			connection.commit();
			awaitOutboxDrained(sail);

			connection.begin();
			connection.remove(item, title, literal);
			connection.commit();
		}
		awaitOutboxDrained(sail);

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
				assertFalse(result.hasNext());
			}
		}
	}

	@Test
	public void blankNodeSubjectsAreFoundAndJoinWithGraphData() throws Exception {
		FtsSailConfig config = new FtsSailConfig();
		config.setBackend("lucene");
		config.setIndexDir(indexDir.toString());
		config.setDeliveryMode("sync");
		FtsSail sail = (FtsSail) new FtsSailFactory().getSail(config);
		sail.setBaseSail(new MemoryStore());
		repository = new SailRepository(sail);
		resolver = new FtsFederatedServiceResolver(sail.getFederatedServiceConfig());
		repository.setFederatedServiceResolver(resolver);
		repository.init();

		try (var connection = repository.getConnection()) {
			var vf = connection.getValueFactory();
			var title = vf.createIRI("urn:title");
			var part = vf.createIRI("urn:part");
			var blankNode = vf.createBNode();
			connection.begin();
			connection.add(vf.createIRI("urn:item1"), title, vf.createLiteral("brown fox"));
			connection.add(vf.createIRI("urn:item1"), part, blankNode);
			connection.add(blankNode, title, vf.createLiteral("red fox"));
			connection.commit();

			assertEquals(2, count(connection, "service <fts:> { ?s fts:keywords 'fox' }"));
			// Both join orders: the subject is bound by the search or before it.
			assertEquals(1, count(connection, "service <fts:> { ?s fts:keywords 'fox' } ?item <urn:part> ?s"));
			assertEquals(1, count(connection, "?item <urn:part> ?s service <fts:> { ?s fts:keywords 'fox' ; fts:limit 1 }"));
		}
	}

	private static long count(RepositoryConnection connection, String pattern) {
		try (var result = connection.prepareTupleQuery(
				"prefix fts: <fts:> select * where { " + pattern + " }").evaluate()) {
			return result.stream().count();
		}
	}
}
