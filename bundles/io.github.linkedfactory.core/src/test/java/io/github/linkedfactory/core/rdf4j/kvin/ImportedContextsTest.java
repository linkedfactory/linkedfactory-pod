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
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * Tests that <code>SERVICE &lt;kvin:&gt;</code> reads the values of the models that the model of the request
 * imports.
 */
public class ImportedContextsTest {
	static final URI DOMAIN = URIs.createURI("http://example.org/domain");
	static final URI TIMESERIES = URIs.createURI("http://example.org/timeseries");
	static final URI SECRET = URIs.createURI("http://example.org/secret");
	static final URI PROPERTY = URIs.createURI("http://example.org/event");
	static final URI LINE1 = URIs.createURI("http://example.org/line1");
	static final URI LINE2 = URIs.createURI("http://example.org/line2");
	static final URI LINE3 = URIs.createURI("http://example.org/line3");
	static final URI LINE4 = URIs.createURI("http://example.org/line4");

	File storeDirectory;
	Kvin store;
	Repository repository;
	ExecutorService executorService;

	@Before
	public void init() throws IOException {
		storeDirectory = Files.createTempDirectory("leveldb-test-").toFile();
		store = new KvinLevelDb(storeDirectory);
		store.put(
				// only in the imported model
				new KvinTuple(TIMESERIES, LINE1, PROPERTY, 1000, 1.0),
				new KvinTuple(TIMESERIES, LINE1, PROPERTY, 2000, 2.0),
				// only in the model of the request
				new KvinTuple(DOMAIN, LINE2, PROPERTY, 1000, 3.0),
				// in both models
				new KvinTuple(DOMAIN, LINE3, PROPERTY, 1000, 4.0),
				new KvinTuple(TIMESERIES, LINE3, PROPERTY, 1000, 5.0),
				// only in an imported model that the request may not read
				new KvinTuple(SECRET, LINE4, PROPERTY, 1000, 6.0));

		ContextProvider contextProvider = new ContextProvider() {
			@Override
			public URI getContext() {
				return DOMAIN;
			}

			@Override
			public Set<URI> getQueriedContexts() {
				return Set.of(DOMAIN, TIMESERIES, SECRET);
			}

			@Override
			public Predicate<URI> getReadableContexts() {
				return context -> !SECRET.equals(context);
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

	/** Returns the values per item, as a map from the item to its values in query order. */
	Map<String, List<Double>> values(URI... items) {
		String itemValues = String.join(" ", Stream.of(items).map(i -> "<" + i + ">").toList());
		String query = "select ?item ?v where { values ?item { " + itemValues + " } service <kvin:> { " +
				"?item <" + PROPERTY + "> [ <kvin:limit> 0 ; <kvin:value> ?v ] } }";
		Map<String, List<Double>> result = new TreeMap<>();
		try (RepositoryConnection conn = repository.getConnection()) {
			conn.prepareTupleQuery(QueryLanguage.SPARQL, query).evaluate().forEach(bs ->
					result.computeIfAbsent(bs.getValue("item").stringValue(), k -> new java.util.ArrayList<>())
							.add(((Literal) bs.getValue("v")).doubleValue()));
		}
		return result;
	}

	@Test
	public void valuesOfImportedModelAreRead() {
		Assert.assertEquals(Map.of(LINE1.toString(), List.of(2.0, 1.0)), values(LINE1));
	}

	@Test
	public void itemsOfOneBatchAreReadFromDifferentModels() {
		Assert.assertEquals(Map.of(LINE1.toString(), List.of(2.0, 1.0), LINE2.toString(), List.of(3.0)),
				values(LINE1, LINE2));
		Assert.assertEquals(Map.of(LINE1.toString(), List.of(2.0, 1.0), LINE2.toString(), List.of(3.0)),
				values(LINE2, LINE1));
	}

	@Test
	public void valuesOfModelOfRequestTakePrecedence() {
		Assert.assertEquals(Map.of(LINE3.toString(), List.of(4.0)), values(LINE3));
		Assert.assertEquals(Map.of(LINE1.toString(), List.of(2.0, 1.0), LINE3.toString(), List.of(4.0)),
				values(LINE1, LINE3));
	}

	@Test
	public void unreadableImportedModelIsNotRead() {
		Assert.assertEquals(Map.of(), values(LINE4));
	}
}
