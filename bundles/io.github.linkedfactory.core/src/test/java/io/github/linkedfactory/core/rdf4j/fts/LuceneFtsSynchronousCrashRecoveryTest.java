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
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Kills a process that uses the real {@link LuceneFtsIndex} with synchronous delivery and verifies
 * the restart: an update that reached the Lucene index is recognised by the transaction ID stored
 * in the Lucene commit, and a missing update makes {@link FtsSail#init()} rebuild the index.
 */
public class LuceneFtsSynchronousCrashRecoveryTest {
	private static final int CRASH_EXIT_CODE = 74;

	@Rule
	public TemporaryFolder temporaryFolder = new TemporaryFolder();

	@Test
	public void restartAfterACrashBehindTheLuceneCommitResumesWithoutARebuild() throws Exception {
		assertEquals(0, crashAndCountUpdatesOnRestart(true));
	}

	@Test
	public void restartAfterACrashBeforeTheLuceneCommitRebuildsTheIndex() throws Exception {
		assertEquals(1, crashAndCountUpdatesOnRestart(false));
	}

	private int crashAndCountUpdatesOnRestart(boolean applyBeforeCrash) throws Exception {
		Path root = temporaryFolder.newFolder().toPath();
		Path rdfStore = root.resolve("rdf-store");
		Path indexDir = root.resolve("lucene-index");

		Process child = startCrashWorker(rdfStore, indexDir, applyBeforeCrash);
		if (!child.waitFor(30, TimeUnit.SECONDS)) {
			child.destroyForcibly();
			assertTrue("Crash worker timed out", child.waitFor(10, TimeUnit.SECONDS));
		}
		String output = new String(child.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
		assertEquals("Unexpected child exit:\n" + output, CRASH_EXIT_CODE, child.exitValue());

		AtomicInteger updates = new AtomicInteger();
		try (LuceneFtsIndex index = new LuceneFtsIndex(indexDir)) {
			LuceneFtsSearchService strategy = new LuceneFtsSearchService(index) {
				@Override
				public void apply(FtsIndexUpdate update) throws FtsIndexUpdateException {
					updates.incrementAndGet();
					super.apply(update);
				}
			};
			FtsSail sail = new FtsSail(strategy, null, null, FtsFederatedServiceConfig.defaults(),
					Set.of(), new DirectFtsIndexUpdateCoordinatorFactory());
			sail.setBaseSail(new NativeStore(rdfStore.toFile()));
			SailRepository repository = new SailRepository(sail);
			repository.init();
			try {
				var hits = new LuceneFtsSearchBackend(index)
						.search(new FtsSearchRequest("crash-recovery-direct-fox", null, 10, null, false, null));
				assertEquals(1, hits.size());
				assertEquals(statement().getSubject().stringValue(), hits.get(0).getIri());
			} finally {
				repository.shutDown();
			}
		}
		return updates.get();
	}

	@Test
	public void interruptingTheCommittingThreadDoesNotCloseTheLuceneWriter() throws Exception {
		Path indexDir = temporaryFolder.newFolder().toPath();
		var values = SimpleValueFactory.getInstance();
		try (LuceneFtsIndex index = new LuceneFtsIndex(indexDir)) {
			DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(
					new LuceneFtsSearchService(index), transactionId -> {
					});
			for (int i = 0; i < 2; i++) {
				Statement added = values.createStatement(values.createIRI("urn:interrupted:" + i),
						values.createIRI("urn:p"), values.createLiteral("fox"));
				try (FtsIndexUpdateCoordinator.CommitLock lock = coordinator.acquireCommitLock()) {
					coordinator.prepare("tx-" + i, lock.nextSequence(),
							Set.of(new FtsIndexOperation.Statements(Set.of(added), Set.of())));
					if (i == 0) {
						Thread.currentThread().interrupt();
					}
					coordinator.activate("tx-" + i);
					assertEquals("the interrupt must be preserved for the caller", i == 0, Thread.interrupted());
				} finally {
					Thread.interrupted();
				}
			}
			assertEquals(2, new LuceneFtsSearchBackend(index)
					.search(new FtsSearchRequest("fox", null, 10, null, false, null)).size());
			coordinator.close();
			coordinator.awaitTermination();
		}
	}

	private Process startCrashWorker(Path rdfStore, Path indexDir, boolean applyBeforeCrash) throws IOException {
		String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
		ProcessBuilder builder = new ProcessBuilder(
				Path.of(System.getProperty("java.home"), "bin", "java").toString(),
				"--enable-native-access=ALL-UNNAMED", "--add-modules=jdk.incubator.vector",
				"-cp", classPath, CrashWorker.class.getName(),
				rdfStore.toString(), indexDir.toString(), Boolean.toString(applyBeforeCrash));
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
			boolean applyBeforeCrash = Boolean.parseBoolean(args[2]);
			CountDownLatch keepAlive = new CountDownLatch(1);

			LuceneFtsIndex index = new LuceneFtsIndex(indexDir);
			LuceneFtsSearchService strategy = new LuceneFtsSearchService(index) {
				@Override
				public void apply(FtsIndexUpdate update, Set<String> appliedTransactions)
						throws FtsIndexUpdateException {
					try {
						if (applyBeforeCrash) {
							super.apply(update, appliedTransactions);
						}
					} finally {
						Runtime.getRuntime().halt(CRASH_EXIT_CODE);
					}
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
