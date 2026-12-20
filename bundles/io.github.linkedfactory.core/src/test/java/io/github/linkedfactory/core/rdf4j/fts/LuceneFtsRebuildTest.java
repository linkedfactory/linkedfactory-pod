package io.github.linkedfactory.core.rdf4j.fts;

import io.github.linkedfactory.core.rdf4j.fts.config.FtsSailConfig;
import io.github.linkedfactory.core.rdf4j.fts.config.FtsSailFactory;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.nativerdf.NativeStore;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;

/** The index is built from the RDF store if it does not have the content of the store. */
@RunWith(Parameterized.class)
public class LuceneFtsRebuildTest {
	@Parameterized.Parameters(name = "{0}")
	public static List<String> deliveryModes() {
		return List.of("sync", "async");
	}

	@Parameterized.Parameter
	public String deliveryMode;

	@Rule
	public TemporaryFolder folder = new TemporaryFolder();
	private File store;
	private Path indexDir;
	private SailRepository repository;
	private LuceneFtsSearchBackend backend;

	@Before
	public void setUp() throws Exception {
		store = folder.newFolder("store");
		indexDir = folder.newFolder("index").toPath();
	}

	@After
	public void tearDown() throws Exception {
		stop();
	}

	@Test
	public void indexesDataThatExistedBeforeTheSearchWasEnabled() throws Exception {
		addWithoutIndex("urn:old", "urn:model", "fox");
		addWithoutIndex("urn:excluded", "urn:model:excluded", "fox");
		start();
		awaitHits("fox", "urn:old");

		add("urn:new", "fox");
		awaitHits("fox", "urn:new", "urn:old");
	}

	@Test
	public void rebuildsADeletedIndex() throws Exception {
		start();
		add("urn:item", "fox");
		awaitHits("fox", "urn:item");
		stop();
		try (var files = Files.walk(indexDir)) {
			for (Path file : files.sorted(Comparator.reverseOrder()).toList()) {
				Files.delete(file);
			}
		}
		start();
		awaitHits("fox", "urn:item");
	}

	@Test
	public void doesNotRebuildACompleteIndex() throws Exception {
		start();
		add("urn:item", "fox");
		awaitHits("fox", "urn:item");
		stop();
		// Only a rebuild can find this statement.
		addWithoutIndex("urn:unnoticed", "urn:model", "fox");
		start();
		add("urn:later", "fox");
		awaitHits("fox", "urn:item", "urn:later");
	}

	@Test
	public void repeatsARebuildThatWasNotCompleted() throws Exception {
		start();
		add("urn:item", "fox");
		awaitHits("fox", "urn:item");
		stop();
		try (LuceneFtsIndex index = new LuceneFtsIndex(indexDir)) {
			index.markIncomplete();
			index.clearAll();
		}
		start();
		awaitHits("fox", "urn:item");
	}

	private void start() throws Exception {
		FtsSailConfig config = new FtsSailConfig();
		config.setBackend("lucene");
		config.setIndexDir(indexDir.toString());
		config.setDeliveryMode(deliveryMode);
		config.setExcludedModels(List.of("urn:model:excluded"));
		if ("async".equals(deliveryMode)) {
			config.setOutboxDir(folder.getRoot().toPath().resolve("outbox").toAbsolutePath().toString());
			config.setStoreIdentity("rebuild-test");
		}
		FtsSail sail = (FtsSail) new FtsSailFactory().getSail(config);
		sail.setBaseSail(new NativeStore(store));
		repository = new SailRepository(sail);
		repository.init();
		backend = new LuceneFtsSearchBackend(LuceneFtsIndexRegistry.getOrCreate(indexDir.toString()),
				indexDir.toString(), 100);
	}

	private void stop() throws Exception {
		if (backend != null) {
			backend.close();
			backend = null;
		}
		if (repository != null) {
			repository.shutDown();
			repository = null;
		}
	}

	private void add(String subject, String text) {
		add(repository, subject, "urn:model", text);
	}

	private void addWithoutIndex(String subject, String model, String text) {
		SailRepository plain = new SailRepository(new NativeStore(store));
		plain.init();
		try {
			add(plain, subject, model, text);
		} finally {
			plain.shutDown();
		}
	}

	private static void add(SailRepository repository, String subject, String model, String text) {
		try (var connection = repository.getConnection()) {
			var vf = connection.getValueFactory();
			connection.add(vf.createIRI(subject), vf.createIRI("urn:title"), vf.createLiteral(text),
					vf.createIRI(model));
		}
	}

	private void awaitHits(String keywords, String... subjects) throws Exception {
		long timeout = "sync".equals(deliveryMode) ? 0 : TimeUnit.SECONDS.toNanos(10);
		long deadline = System.nanoTime() + timeout;
		List<String> hits;
		do {
			hits = backend.search(new FtsSearchRequest(keywords, null, 0, null, false, null)).stream()
					.map(FtsSearchHit::getIri).sorted().toList();
			if (hits.equals(List.of(subjects))) {
				return;
			}
			Thread.sleep(10);
		} while (System.nanoTime() < deadline);
		assertEquals(List.of(subjects), hits);
	}
}
