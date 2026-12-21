package io.github.linkedfactory.core.rdf4j.fts;

import io.github.linkedfactory.core.rdf4j.ContextProvider;
import io.github.linkedfactory.core.rdf4j.fts.config.FtsSailConfig;
import io.github.linkedfactory.core.rdf4j.fts.config.FtsSailFactory;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.FSDirectory;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/** Searches must only return content of models that belong to the query and that the caller may read. */
public class FtsModelFilterTest {
	private static final URI QUERIED = URIs.createURI("urn:model:queried");
	private static final URI IMPORTED = URIs.createURI("urn:model:imported");
	private static final URI OTHER = URIs.createURI("urn:model:other");
	private static final URI SECRET = URIs.createURI("urn:model:secret");

	@Rule
	public TemporaryFolder folder = new TemporaryFolder();
	private SailRepository repository;
	private FtsFederatedServiceResolver resolver;
	private File indexDir;
	private Set<URI> queried = Set.of(QUERIED, IMPORTED);

	@Before
	public void setUp() throws Exception {
		FtsSailConfig config = new FtsSailConfig();
		config.setBackend("lucene");
		indexDir = folder.newFolder("index");
		config.setIndexDir(indexDir.toString());
		config.setDeliveryMode("sync");
		FtsSail sail = (FtsSail) new FtsSailFactory().getSail(config);
		sail.setBaseSail(new MemoryStore());
		repository = new SailRepository(sail);
		resolver = new FtsFederatedServiceResolver(sail.getFederatedServiceConfig(), new ContextProvider() {
			@Override
			public URI getContext() {
				return QUERIED;
			}

			@Override
			public Set<URI> getQueriedContexts() {
				return queried;
			}

			@Override
			public Predicate<URI> getReadableContexts() {
				return context -> !SECRET.equals(context);
			}
		});
		repository.setFederatedServiceResolver(resolver);
		repository.init();
		try (var connection = repository.getConnection()) {
			var vf = connection.getValueFactory();
			var label = vf.createIRI("urn:label");
			connection.begin();
			for (URI model : List.of(QUERIED, IMPORTED, OTHER, SECRET)) {
				String name = model.toString().replaceFirst(".*:", "");
				connection.add(vf.createIRI("urn:item:" + name), label, vf.createLiteral("fox " + name),
						vf.createIRI(model.toString()));
				connection.add(vf.createIRI("urn:item:shared"), label, vf.createLiteral("hound " + name),
						vf.createIRI(model.toString()));
			}
			connection.add(vf.createIRI("urn:item:none"), label, vf.createLiteral("fox without model"));
			connection.commit();
		}
	}

	@After
	public void tearDown() {
		resolver.shutDown();
		repository.shutDown();
	}

	private List<String> search(String pattern, String variable) {
		try (var connection = repository.getConnection();
				var result = connection.prepareTupleQuery(
						"prefix fts: <fts:> select * where { " + pattern + " }").evaluate()) {
			return result.stream().map(row -> row.getValue(variable).stringValue().replace("urn:item:", ""))
					.sorted().toList();
		}
	}

	@Test
	public void searchesTheQueriedModelAndItsImports() {
		Assert.assertEquals(List.of("imported", "queried"), search("service <fts:> { ?s fts:keywords 'fox' }", "s"));
	}

	@Test
	public void limitCountsOnlyVisibleResults() {
		Assert.assertEquals(2, search("service <fts:> { ?s fts:keywords 'fox' ; fts:limit 2 }", "s").size());
	}

	@Test
	public void snippetOfASharedResourceComesFromAVisibleModel() {
		Assert.assertEquals(List.of(), search("service <fts:> { ?s fts:keywords 'secret' ; fts:snippet ?t }", "t"));
		queried = Set.of(QUERIED);
		Assert.assertEquals(List.of("<B>hound</B> queried"),
				search("service <fts:> { ?s fts:keywords 'hound' ; fts:snippet ?t }", "t"));
	}

	@Test
	public void unreadableImportsAreNotSearched() {
		queried = Set.of(QUERIED, SECRET);
		Assert.assertEquals(List.of("queried"), search("service <fts:> { ?s fts:keywords 'fox' }", "s"));
		queried = Set.of(SECRET);
		Assert.assertEquals(List.of(), search("service <fts:> { ?s fts:keywords 'fox' }", "s"));
	}

	@Test
	public void graphSelectsAnotherReadableModel() {
		Assert.assertEquals(List.of("other"),
				search("service <fts:> { graph <urn:model:other> { ?s fts:keywords 'fox' } }", "s"));
		Assert.assertEquals(List.of(),
				search("service <fts:> { graph <urn:model:secret> { ?s fts:keywords 'fox' } }", "s"));
		Assert.assertEquals(List.of("other", "queried"), search("values ?g { <urn:model:other> <urn:model:secret> "
				+ "<urn:model:queried> } service <fts:> { graph ?g { ?s fts:keywords 'fox' } }", "s"));
	}

	@Test
	public void graphAroundTheServiceSelectsTheModel() {
		Assert.assertEquals(List.of("other"),
				search("graph <urn:model:other> { service <fts:> { ?s fts:keywords 'fox' } }", "s"));
		Assert.assertEquals(List.of(),
				search("graph <urn:model:secret> { service <fts:> { ?s fts:keywords 'fox' } }", "s"));
	}

	@Test
	public void statementsWithoutAModelAreIndexedButNotFound() throws Exception {
		try (var directory = FSDirectory.open(indexDir.toPath()); var reader = DirectoryReader.open(directory)) {
			Assert.assertEquals(1, new IndexSearcher(reader).count(new TermQuery(new Term("subject", "urn:item:none"))));
		}
		Assert.assertEquals(List.of(), search("service <fts:> { ?s fts:keywords 'without' }", "s"));
	}

	@Test(expected = QueryEvaluationException.class)
	public void graphMustBeBound() {
		search("service <fts:> { graph ?g { ?s fts:keywords 'fox' } }", "s");
	}
}
