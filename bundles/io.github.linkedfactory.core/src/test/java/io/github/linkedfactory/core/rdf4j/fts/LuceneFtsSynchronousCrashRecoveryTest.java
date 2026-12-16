package io.github.linkedfactory.core.rdf4j.fts;

import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.sail.nativerdf.NativeStore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Real-backend analogue of {@link DirectFtsCrashRecoveryTest} (which uses a fake strategy),
 * mirroring how {@link LuceneFtsCrashRecoveryTest} covers the async coordinator with a real
 * {@link LuceneFtsIndex}. Crashes the process right after Lucene applies an update but before the
 * coordinator's journal marker cleanup runs: this proves two things that the fake-strategy test
 * cannot: the real Lucene commit is durable across the kill, and {@link FtsSail#init()} still
 * refuses to resume on restart even though the update actually did make it into the index, since
 * the coordinator has no WAL and therefore no way to tell those two crash windows apart.
 */
public class LuceneFtsSynchronousCrashRecoveryTest {
	private static final int CRASH_EXIT_CODE = 74;

	@Rule
	public TemporaryFolder temporaryFolder = new TemporaryFolder();

	@Test
	public void killingTheProcessRightAfterLuceneAppliesAnUpdateLeavesItDurableButRecoveryStillRefusesToResume()
			throws Exception {
		Path root = temporaryFolder.newFolder().toPath();
		Path rdfStore = root.resolve("rdf-store");
		Path indexDir = root.resolve("lucene-index");

		Process child = startCrashWorker(rdfStore, indexDir);
		if (!child.waitFor(30, TimeUnit.SECONDS)) {
			child.destroyForcibly();
			assertTrue("Crash worker timed out", child.waitFor(10, TimeUnit.SECONDS));
		}
		String output = new String(child.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
		assertEquals("Unexpected child exit:\n" + output, CRASH_EXIT_CODE, child.exitValue());

		try (LuceneFtsIndex reopenedIndex = new LuceneFtsIndex(indexDir)) {
			LuceneFtsSearchBackend backend = new LuceneFtsSearchBackend(reopenedIndex);
			var hits = backend.search(new FtsSearchRequest("crash-recovery-direct-fox", null, 10, null, false, null));
			assertEquals("The update applied before the crash must be durable in the real Lucene index "
					+ "even though the coordinator never got to remove its journal marker", 1, hits.size());
			assertEquals(statement().getSubject().stringValue(), hits.get(0).getIri());
		}

		try (LuceneFtsIndex reopenedIndex = new LuceneFtsIndex(indexDir)) {
			LuceneFtsSearchService recoveredStrategy = new LuceneFtsSearchService(reopenedIndex);
			FtsSail sail = new FtsSail(recoveredStrategy, null, null, FtsFederatedServiceConfig.defaults(),
					Set.of(), new DirectFtsIndexUpdateCoordinatorFactory());
			sail.setBaseSail(new NativeStore(rdfStore.toFile()));
			SailRepository repository = new SailRepository(sail);
			try {
				repository.init();
				fail("Expected recovery to refuse to resume: synchronous delivery keeps no WAL, so the "
						+ "coordinator cannot tell this crash window apart from one where Lucene never saw "
						+ "the update at all, even though in this run it actually did.");
			} catch (Exception expected) {
				// Expected: see DirectFtsIndexUpdateCoordinator#recover.
			} finally {
				try {
					sail.getBaseSail().shutDown();
				} catch (Exception ignored) {
				}
			}
		}
	}

	private Process startCrashWorker(Path rdfStore, Path indexDir) throws IOException {
		String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
		ProcessBuilder builder = new ProcessBuilder(
				Path.of(System.getProperty("java.home"), "bin", "java").toString(),
				"--enable-native-access=ALL-UNNAMED", "--add-modules=jdk.incubator.vector",
				"-cp", classPath, CrashWorker.class.getName(),
				rdfStore.toString(), indexDir.toString());
		builder.redirectErrorStream(true);
		return builder.start();
	}

	private static Statement statement() {
		var values = SimpleValueFactory.getInstance();
		return values.createStatement(values.createIRI("urn:crash:direct-lucene"),
				values.createIRI("urn:p"), values.createLiteral("crash-recovery-direct-fox"),
				values.createIRI("urn:context"));
	}

	public static final class CrashWorker {
		private CrashWorker() {
		}

		public static void main(String[] args) throws Exception {
			Path rdfStore = Path.of(args[0]);
			Path indexDir = Path.of(args[1]);
			CountDownLatch keepAlive = new CountDownLatch(1);

			LuceneFtsIndex index = new LuceneFtsIndex(indexDir);
			LuceneFtsSearchService delegate = new LuceneFtsSearchService(index);
			FtsIndexUpdateStrategy strategy = update -> {
				try {
					delegate.apply(update);
				} finally {
					Runtime.getRuntime().halt(CRASH_EXIT_CODE);
				}
			};

			FtsSail sail = new FtsSail(strategy, null, null, FtsFederatedServiceConfig.defaults(),
					Set.of(), new DirectFtsIndexUpdateCoordinatorFactory());
			sail.setBaseSail(new NativeStore(rdfStore.toFile()));
			SailRepository repository = new SailRepository(sail);
			repository.init();
			try (SailRepositoryConnection connection = repository.getConnection()) {
				connection.begin();
				connection.add(statement());
				connection.commit();
			}
			keepAlive.await();
		}
	}
}
