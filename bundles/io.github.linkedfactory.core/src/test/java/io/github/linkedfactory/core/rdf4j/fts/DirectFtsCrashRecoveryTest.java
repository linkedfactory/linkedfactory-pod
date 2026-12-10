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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Crash-recovery analogue of {@link FtsSailCrashRecoveryTest}, for the WAL-free
 * {@link DirectFtsIndexUpdateCoordinator}. Unlike the async coordinator, there is no durable
 * record of a prepared update once the RDF transaction has committed, so a crash after that
 * point must make {@link FtsSail#init()} refuse to start rather than silently resume with a
 * possibly inconsistent index (see {@link DirectFtsIndexUpdateCoordinator#recover}).
 */
public class DirectFtsCrashRecoveryTest {
	private static final int CRASH_EXIT_CODE = 73;

	@Rule
	public TemporaryFolder temporaryFolder = new TemporaryFolder();

	@Test
	public void processTerminationAtTransactionBoundariesIsHandledConsistentlyAcrossCrashPoints() throws Exception {
		for (CrashPoint point : CrashPoint.values()) {
			Path root = temporaryFolder.newFolder(point.name()).toPath();
			Path rdfStore = root.resolve("rdf-store");
			Path backendEffect = root.resolve("backend-effect");

			Process child = startCrashWorker(point, rdfStore, backendEffect);
			if (!child.waitFor(30, TimeUnit.SECONDS)) {
				child.destroyForcibly();
				assertTrue("Crash worker timed out at " + point, child.waitFor(10, TimeUnit.SECONDS));
			}
			String output = new String(child.getInputStream().readAllBytes(),
					java.nio.charset.StandardCharsets.UTF_8);
			assertEquals("Unexpected child exit at " + point + ":\n" + output,
					CRASH_EXIT_CODE, child.exitValue());
			assertEquals(point.hasBackendEffect, Files.exists(backendEffect));

			FtsSail sail = new FtsSail(new RecordingStrategy(), null, null,
					FtsFederatedServiceConfig.defaults(), Set.of(), new DirectFtsIndexUpdateCoordinatorFactory());
			sail.setBaseSail(new NativeStore(rdfStore.toFile()));
			SailRepository repository = new SailRepository(sail);

			if (point.recoveryMustFail) {
				try {
					repository.init();
					fail("Expected recovery to refuse to silently resume at " + point);
				} catch (Exception expected) {
					// Expected: synchronous delivery keeps no WAL, so the unresolved journal
					// marker left by the crash cannot be replayed and must not be silently ignored.
				} finally {
					try {
						sail.getBaseSail().shutDown();
					} catch (Exception ignored) {
					}
				}
			} else {
				repository.init();
				try {
					try (SailRepositoryConnection connection = repository.getConnection()) {
						assertEquals(point.rdfCommitted, connection.hasStatement(statement(point), false));
					}
				} finally {
					repository.shutDown();
				}
			}
		}
	}

	private Process startCrashWorker(CrashPoint point, Path rdfStore, Path backendEffect) throws IOException {
		String classPath = System.getProperty("surefire.test.class.path",
				System.getProperty("java.class.path"));
		ProcessBuilder builder = new ProcessBuilder(
				Path.of(System.getProperty("java.home"), "bin", "java").toString(),
				"-cp", classPath, CrashWorker.class.getName(),
				point.name(), rdfStore.toString(), backendEffect.toString());
		builder.redirectErrorStream(true);
		return builder.start();
	}

	private static Statement statement(CrashPoint point) {
		var values = SimpleValueFactory.getInstance();
		return values.createStatement(values.createIRI("urn:crash:" + point.name()),
				values.createIRI("urn:p"), values.createLiteral(point.name()),
				values.createIRI("urn:context"));
	}

	private enum CrashPoint {
		AFTER_PREPARE(false, false, false),
		AFTER_RDF_COMMIT_BEFORE_APPLY(false, true, true),
		AFTER_APPLY_BEFORE_JOURNAL_CLEANUP(true, true, true);

		private final boolean hasBackendEffect;
		private final boolean rdfCommitted;
		private final boolean recoveryMustFail;

		CrashPoint(boolean hasBackendEffect, boolean rdfCommitted, boolean recoveryMustFail) {
			this.hasBackendEffect = hasBackendEffect;
			this.rdfCommitted = rdfCommitted;
			this.recoveryMustFail = recoveryMustFail;
		}
	}

	private static final class RecordingStrategy implements FtsIndexUpdateStrategy {
		@Override
		public void apply(FtsIndexUpdate update) {
		}
	}

	public static final class CrashWorker {
		private CrashWorker() {
		}

		public static void main(String[] args) throws Exception {
			CrashPoint point = CrashPoint.valueOf(args[0]);
			Path rdfStore = Path.of(args[1]);
			Path backendEffect = Path.of(args[2]);
			FtsIndexUpdateStrategy strategy = update -> {
				try {
					Files.writeString(backendEffect, Long.toString(update.sequence()));
				} catch (IOException e) {
					throw new FtsIndexUpdateException("Crash worker strategy failed", e);
				}
			};
			FtsIndexUpdateCoordinatorFactory coordinatorFactory = (directory, storeIdentity, updateStrategy,
					journalCleaner) -> {
				FtsIndexUpdateCoordinator.JournalCleaner crashCleaner = transactionId -> {
					if (point == CrashPoint.AFTER_APPLY_BEFORE_JOURNAL_CLEANUP) {
						Runtime.getRuntime().halt(CRASH_EXIT_CODE);
					}
					journalCleaner.remove(transactionId);
				};
				DirectFtsIndexUpdateCoordinator delegate =
						new DirectFtsIndexUpdateCoordinator(updateStrategy, crashCleaner);
				return new CrashCoordinator(delegate, point);
			};

			FtsSail sail = new FtsSail(strategy, null, null,
					FtsFederatedServiceConfig.defaults(), Set.of(), coordinatorFactory);
			sail.setBaseSail(new NativeStore(rdfStore.toFile()));
			SailRepository repository = new SailRepository(sail);
			repository.init();
			try (SailRepositoryConnection connection = repository.getConnection()) {
				connection.begin();
				connection.add(statement(point));
				connection.commit();
			}
		}
	}

	private static final class CrashCoordinator implements FtsIndexUpdateCoordinator {
		private final FtsIndexUpdateCoordinator delegate;
		private final CrashPoint point;

		private CrashCoordinator(FtsIndexUpdateCoordinator delegate, CrashPoint point) {
			this.delegate = delegate;
			this.point = point;
		}

		@Override
		public CommitLock acquireCommitLock() throws Exception {
			return delegate.acquireCommitLock();
		}

		@Override
		public void prepare(String transactionId, long sequence, Iterable<FtsIndexOperation> operations)
				throws Exception {
			delegate.prepare(transactionId, sequence, operations);
			if (point == CrashPoint.AFTER_PREPARE) {
				Runtime.getRuntime().halt(CRASH_EXIT_CODE);
			}
		}

		@Override
		public void activate(String transactionId) throws Exception {
			if (point == CrashPoint.AFTER_RDF_COMMIT_BEFORE_APPLY) {
				Runtime.getRuntime().halt(CRASH_EXIT_CODE);
			}
			delegate.activate(transactionId);
		}

		@Override
		public void rollback(String transactionId) throws Exception {
			delegate.rollback(transactionId);
		}

		@Override
		public void recover(CommittedTransactions committedTransactions) throws Exception {
			delegate.recover(committedTransactions);
		}

		@Override
		public FtsOutboxStatus status() throws Exception {
			return delegate.status();
		}

		@Override
		public void awaitTermination() throws Exception {
			delegate.awaitTermination();
		}

		@Override
		public void close() throws Exception {
			delegate.close();
		}
	}
}
