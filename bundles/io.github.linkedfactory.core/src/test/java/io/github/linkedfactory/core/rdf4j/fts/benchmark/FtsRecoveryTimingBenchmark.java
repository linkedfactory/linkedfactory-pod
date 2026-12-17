package io.github.linkedfactory.core.rdf4j.fts.benchmark;

import io.github.linkedfactory.core.rdf4j.fts.DirectFtsIndexUpdateCoordinatorFactory;
import io.github.linkedfactory.core.rdf4j.fts.FtsFederatedServiceConfig;
import io.github.linkedfactory.core.rdf4j.fts.FtsIndexUpdateStrategy;
import io.github.linkedfactory.core.rdf4j.fts.FtsOutboxStatus;
import io.github.linkedfactory.core.rdf4j.fts.FtsSail;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsIndex;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsSearchService;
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
 * Not a JMH benchmark -- recovery-after-crash doesn't fit JMH's fork/warmup model. Reports (does
 * not just assert) how long each delivery mode takes to recover from a real process kill, using
 * the same {@code ProcessBuilder} + {@code Runtime.getRuntime().halt()} crash-worker pattern as
 * {@link io.github.linkedfactory.core.rdf4j.fts.LuceneFtsCrashRecoveryTest} /
 * {@link io.github.linkedfactory.core.rdf4j.fts.LuceneFtsSynchronousCrashRecoveryTest}. Lucene
 * only, sync vs. async: that comparison (WAL-replay vs. refuse-and-require-manual-intervention)
 * is what issues #74/#91 actually care about here; backend choice is a separate axis already
 * covered by existing correctness tests, not re-measured as a timing benchmark.
 */
public class FtsRecoveryTimingBenchmark {
	private static final int CRASH_EXIT_CODE = 74;
	private static final String STORE_IDENTITY = "fts-recovery-timing-store";
	private static final int ASYNC_BATCH_SIZE = 200;

	@Rule
	public TemporaryFolder temporaryFolder = new TemporaryFolder();

	@Test
	public void reportsAsyncReplayTimingAfterACrashWithBacklogOutstanding() throws Exception {
		Path root = temporaryFolder.newFolder().toPath();
		Path rdfStore = root.resolve("rdf-store");
		Path outbox = root.resolve("outbox");
		Path indexDir = root.resolve("lucene-index");

		Process child = startCrashWorker(AsyncCrashWorker.class, rdfStore, outbox, indexDir);
		if (!child.waitFor(30, TimeUnit.SECONDS)) {
			child.destroyForcibly();
			assertTrue("Crash worker timed out", child.waitFor(10, TimeUnit.SECONDS));
		}
		String output = new String(child.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
		assertEquals("Unexpected child exit:\n" + output, CRASH_EXIT_CODE, child.exitValue());

		try (LuceneFtsIndex reopenedIndex = new LuceneFtsIndex(indexDir)) {
			LuceneFtsSearchService recoveredStrategy = new LuceneFtsSearchService(reopenedIndex);
			FtsSail sail = new FtsSail(recoveredStrategy, outbox, STORE_IDENTITY,
					FtsFederatedServiceConfig.defaults(), Set.of());
			sail.setBaseSail(new NativeStore(rdfStore.toFile()));
			SailRepository repository = new SailRepository(sail);

			long initStart = System.nanoTime();
			repository.init();
			long initEnd = System.nanoTime();
			try {
				int backlogAtInit = sail.getOutboxStatus().recordCount();
				long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
				while (sail.getOutboxStatus().recordCount() != 0 && System.nanoTime() < drainDeadline) {
					Thread.sleep(5);
				}
				FtsOutboxStatus finalStatus = sail.getOutboxStatus();
				long drainEnd = System.nanoTime();
				assertEquals("WAL did not fully drain after recovery", 0, finalStatus.recordCount());

				System.out.printf(
						"[FtsRecoveryTimingBenchmark] async: repository.init() took %.1f ms "
								+ "(coordinator-reported recover() duration: %d ms), backlog at init: %d records, "
								+ "full replay-to-drained took %.1f ms after init returned%n",
						(initEnd - initStart) / 1_000_000.0, finalStatus.recoveryDurationMillis(), backlogAtInit,
						(drainEnd - initEnd) / 1_000_000.0);
			} finally {
				repository.shutDown();
			}
		}
	}

	@Test
	public void reportsSyncRefusalTimingAfterACrashWithAnUnresolvedJournalMarker() throws Exception {
		Path root = temporaryFolder.newFolder().toPath();
		Path rdfStore = root.resolve("rdf-store");
		Path indexDir = root.resolve("lucene-index");

		Process child = startCrashWorker(SyncCrashWorker.class, rdfStore, null, indexDir);
		if (!child.waitFor(30, TimeUnit.SECONDS)) {
			child.destroyForcibly();
			assertTrue("Crash worker timed out", child.waitFor(10, TimeUnit.SECONDS));
		}
		String output = new String(child.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
		assertEquals("Unexpected child exit:\n" + output, CRASH_EXIT_CODE, child.exitValue());

		try (LuceneFtsIndex reopenedIndex = new LuceneFtsIndex(indexDir)) {
			LuceneFtsSearchService recoveredStrategy = new LuceneFtsSearchService(reopenedIndex);
			FtsSail sail = new FtsSail(recoveredStrategy, null, null, FtsFederatedServiceConfig.defaults(),
					Set.of(), new DirectFtsIndexUpdateCoordinatorFactory());
			sail.setBaseSail(new NativeStore(rdfStore.toFile()));
			SailRepository repository = new SailRepository(sail);

			long initStart = System.nanoTime();
			try {
				repository.init();
				fail("Expected synchronous delivery to refuse to resume with an unresolved journal marker");
			} catch (Exception expected) {
				long initEnd = System.nanoTime();
				System.out.printf(
						"[FtsRecoveryTimingBenchmark] sync: repository.init() refused to resume after %.2f ms "
								+ "-- synchronous delivery keeps no WAL, so there is nothing to replay; this is the "
								+ "cost of detecting and reporting the unresolved transaction, not a successful "
								+ "recovery. Manual confirm-or-rebuild is required (see "
								+ "DirectFtsIndexUpdateCoordinator#recover).%n",
						(initEnd - initStart) / 1_000_000.0);
			} finally {
				try {
					sail.getBaseSail().shutDown();
				} catch (Exception ignored) {
				}
			}
		}
	}

	private Process startCrashWorker(Class<?> workerClass, Path rdfStore, Path outbox, Path indexDir)
			throws IOException {
		String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
		ProcessBuilder builder = new ProcessBuilder(
				Path.of(System.getProperty("java.home"), "bin", "java").toString(),
				"--enable-native-access=ALL-UNNAMED", "--add-modules=jdk.incubator.vector",
				"-cp", classPath, workerClass.getName(),
				rdfStore.toString(), outbox == null ? "" : outbox.toString(), indexDir.toString());
		builder.redirectErrorStream(true);
		return builder.start();
	}

	public static final class AsyncCrashWorker {
		private AsyncCrashWorker() {
		}

		public static void main(String[] args) throws Exception {
			Path rdfStore = Path.of(args[0]);
			Path outbox = Path.of(args[1]);
			Path indexDir = Path.of(args[2]);

			LuceneFtsIndex index = new LuceneFtsIndex(indexDir);
			LuceneFtsSearchService delegate = new LuceneFtsSearchService(index);
			FtsSail sail = new FtsSail(delegate, outbox, STORE_IDENTITY, FtsFederatedServiceConfig.defaults(),
					Set.of());
			sail.setBaseSail(new NativeStore(rdfStore.toFile()));
			SailRepository repository = new SailRepository(sail);
			repository.init();
			var vf = SimpleValueFactory.getInstance();
			var predicate = vf.createIRI("urn:p");
			var graph = vf.createIRI("urn:context");
			try (SailRepositoryConnection connection = repository.getConnection()) {
				for (int i = 0; i < ASYNC_BATCH_SIZE; i++) {
					connection.begin();
					connection.add(vf.createIRI("urn:recovery-timing:" + i), predicate,
							vf.createLiteral("recovery-timing-fox-" + i), graph);
					connection.commit();
				}
			}
			Runtime.getRuntime().halt(CRASH_EXIT_CODE);
		}
	}

	public static final class SyncCrashWorker {
		private SyncCrashWorker() {
		}

		public static void main(String[] args) throws Exception {
			Path rdfStore = Path.of(args[0]);
			Path indexDir = Path.of(args[2]);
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
			var vf = SimpleValueFactory.getInstance();
			try (SailRepositoryConnection connection = repository.getConnection()) {
				connection.begin();
				connection.add(vf.createIRI("urn:recovery-timing:sync"), vf.createIRI("urn:p"),
						vf.createLiteral("recovery-timing-sync-fox"), vf.createIRI("urn:context"));
				connection.commit();
			}
			keepAlive.await();
		}
	}
}
