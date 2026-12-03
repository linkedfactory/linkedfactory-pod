package io.github.linkedfactory.core.rdf4j.kvin;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.leveldb.KvinLevelDb;
import io.github.linkedfactory.core.rdf4j.ContextProvider;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.algebra.evaluation.federation.AbstractFederatedServiceResolver;
import org.eclipse.rdf4j.query.algebra.evaluation.federation.FederatedService;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Predicate;
import java.util.stream.Stream;

public class ReadableContextsTest {
	static final URI PUBLIC = URIs.createURI("http://example.org/public/");
	static final URI SECRET = URIs.createURI("http://example.org/secret/");
	static final URI PROPERTY = URIs.createURI("http://example.org/temp");
	static final List<URI> ITEMS = List.of(URIs.createURI("http://example.org/item1"),
			URIs.createURI("http://example.org/item2"));

	File storeDirectory;
	Kvin store;
	Repository repository;
	ExecutorService executorService;

	@Before
	public void init() throws IOException {
		storeDirectory = Files.createTempDirectory("leveldb-test-").toFile();
		store = new KvinLevelDb(storeDirectory);
		for (URI item : ITEMS) {
			store.put(new KvinTuple(PUBLIC, item, PROPERTY, 1000, 1.0),
					new KvinTuple(SECRET, item, PROPERTY, 1000, 42.0));
		}

		ContextProvider contextProvider = new ContextProvider() {
			@Override
			public URI getContext() {
				return PUBLIC;
			}

			@Override
			public Predicate<URI> getReadableContexts() {
				return PUBLIC::equals;
			}
		};
		executorService = Executors.newCachedThreadPool();
		SailRepository sailRepository = new SailRepository(new MemoryStore());
		sailRepository.setFederatedServiceResolver(new AbstractFederatedServiceResolver() {
			@Override
			protected FederatedService createService(String url) {
				return new KvinFederatedService(store, () -> executorService, contextProvider, false);
			}
		});
		sailRepository.init();
		repository = sailRepository;
	}

	@After
	public void close() throws IOException {
		repository.shutDown();
		executorService.shutdownNow();
		store.close();
		try (Stream<java.nio.file.Path> files = Files.walk(storeDirectory.toPath())) {
			for (java.nio.file.Path file : files.sorted(Comparator.reverseOrder()).toList()) {
				Files.delete(file);
			}
		}
	}

	List<Double> values(String graph) {
		String items = String.join(" ", ITEMS.stream().map(i -> "<" + i + ">").toList());
		String pattern = "?item <" + PROPERTY + "> [ <kvin:value> ?v ]";
		String query = "select ?v where { values ?item { " + items + " } service <kvin:> { " +
				(graph == null ? pattern : "graph " + graph + " { " + pattern + " }") + " } }";
		try (RepositoryConnection conn = repository.getConnection()) {
			return conn.prepareTupleQuery(QueryLanguage.SPARQL, query).evaluate().stream()
					.map(bs -> ((Literal) bs.getValue("v")).doubleValue()).toList();
		}
	}

	@Test
	public void defaultContextIsRead() {
		Assert.assertEquals(List.of(1.0, 1.0), values(null));
	}

	@Test
	public void readableGraphIsRead() {
		Assert.assertEquals(List.of(1.0, 1.0), values("<" + PUBLIC + ">"));
	}

	@Test
	public void unreadableGraphYieldsNoValues() {
		Assert.assertEquals(List.of(), values("<" + SECRET + ">"));
	}

	@Test
	public void unreadableGraphVariableYieldsNoValues() {
		String query = "select ?v where { values (?item ?g) { (<" + ITEMS.get(0) + "> <" + SECRET + ">) (<" +
				ITEMS.get(1) + "> <" + SECRET + ">) } service <kvin:> { graph ?g { ?item <" + PROPERTY +
				"> [ <kvin:value> ?v ] } } }";
		try (RepositoryConnection conn = repository.getConnection()) {
			Assert.assertEquals(0, conn.prepareTupleQuery(QueryLanguage.SPARQL, query).evaluate().stream().count());
		}
	}
}
