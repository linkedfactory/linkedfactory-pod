package io.github.linkedfactory.core.rdf4j.fts;

import org.junit.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class DirectFtsIndexUpdateCoordinatorTest {
	@Test
	public void activateAppliesTheUpdateSynchronouslyBeforeReturning() throws Exception {
		RecordingStrategy strategy = new RecordingStrategy();
		RecordingJournalCleaner cleaner = new RecordingJournalCleaner();
		DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(strategy, cleaner);

		commitThroughCoordinator(coordinator, "tx-1");

		assertEquals(1, strategy.applied.size());
		assertEquals("tx-1", strategy.applied.get(0).transactionId());
	}

	@Test
	public void activateRemovesTheJournalMarkerOnlyAfterTheStrategySucceeds() throws Exception {
		RecordingStrategy strategy = new RecordingStrategy();
		RecordingJournalCleaner cleaner = new RecordingJournalCleaner();
		DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(strategy, cleaner);

		commitThroughCoordinator(coordinator, "tx-1");

		// The removal runs on its own thread (see DirectFtsIndexUpdateCoordinator's
		// journalCleanupExecutor field comment), so it may not have landed the instant
		// activate() returns.
		awaitJournalCleanerRemoval(cleaner, "tx-1");
		assertEquals(List.of("tx-1"), cleaner.removed);
	}

	@Test
	public void prepareThenRollbackNeverInvokesTheStrategyOrJournalCleaner() throws Exception {
		RecordingStrategy strategy = new RecordingStrategy();
		RecordingJournalCleaner cleaner = new RecordingJournalCleaner();
		DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(strategy, cleaner);

		FtsIndexUpdateCoordinator.CommitLock lock = coordinator.acquireCommitLock();
		long sequence = lock.nextSequence();
		coordinator.prepare("tx-1", sequence, List.of());
		coordinator.rollback("tx-1");
		lock.close();

		assertTrue(strategy.applied.isEmpty());
		assertTrue(cleaner.removed.isEmpty());
	}

	@Test
	public void activateFailurePropagatesAndLeavesTheJournalMarkerInPlace() throws Exception {
		FtsIndexUpdateStrategy strategy = update -> {
			throw new FtsIndexUpdateException("forced failure");
		};
		RecordingJournalCleaner cleaner = new RecordingJournalCleaner();
		DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(strategy, cleaner);

		FtsIndexUpdateCoordinator.CommitLock lock = coordinator.acquireCommitLock();
		long sequence = lock.nextSequence();
		coordinator.prepare("tx-1", sequence, List.of());
		try {
			coordinator.activate("tx-1");
			fail("Expected the failing strategy to propagate out of activate()");
		} catch (FtsIndexUpdateException expected) {
			// expected
		}
		lock.close();

		assertTrue("a failed apply must not be treated as resolved", cleaner.removed.isEmpty());
	}

	@Test(expected = IllegalStateException.class)
	public void activateRejectsATransactionIdThatWasNeverPrepared() throws Exception {
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(new RecordingStrategy(), new RecordingJournalCleaner());
		coordinator.activate("unknown-tx");
	}

	@Test(expected = IllegalStateException.class)
	public void prepareRejectsASecondTransactionBeforeTheFirstIsResolved() throws Exception {
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(new RecordingStrategy(), new RecordingJournalCleaner());
		coordinator.prepare("tx-1", 1, List.of());
		coordinator.prepare("tx-2", 2, List.of());
	}

	@Test(expected = IllegalStateException.class)
	public void rollbackRejectsATransactionIdThatWasNeverPrepared() throws Exception {
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(new RecordingStrategy(), new RecordingJournalCleaner());
		coordinator.rollback("unknown-tx");
	}

	@Test
	public void recoverSucceedsSilentlyWhenNoCommittedTransactionsAreOutstanding() throws Exception {
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(new RecordingStrategy(), new RecordingJournalCleaner());
		coordinator.recover(Set.of());
	}

	@Test
	public void recoverThrowsNamingEachMissingTransactionWhenTheStoreCannotBeReplayed()
			throws Exception {
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(new RecordingStrategy(), new RecordingJournalCleaner());
		try {
			coordinator.recover(Set.of("orphaned-tx"));
			fail("Expected recover() to fail when the index cannot be rebuilt");
		} catch (IOException expected) {
			assertTrue(expected.getMessage().contains("orphaned-tx"));
		}
	}

	@Test
	public void statusAlwaysReportsAnEmptyBacklogSinceDeliveryNeverQueues() throws Exception {
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(new RecordingStrategy(), new RecordingJournalCleaner());
		FtsOutboxStatus status = coordinator.status();
		assertEquals(0, status.recordCount());
		assertEquals(0, status.pendingRecordCount());
		assertEquals(-1, status.oldestSequence());
	}

	@Test
	public void concurrentCommittersAreSerializedInLockAcquisitionOrderAndEachSeesThePriorApplyAlreadyFinished()
			throws Exception {
		int committers = 8;
		List<long[]> intervals = Collections.synchronizedList(new ArrayList<>());
		FtsIndexUpdateStrategy strategy = update -> {
			long start = System.nanoTime();
			try {
				Thread.sleep(5);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
			intervals.add(new long[] { start, System.nanoTime() });
		};
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(strategy, transactionId -> {
				});

		ExecutorService pool = Executors.newFixedThreadPool(committers);
		try {
			List<Future<?>> futures = new ArrayList<>();
			for (int i = 0; i < committers; i++) {
				String transactionId = "tx-" + i;
				futures.add(pool.submit(() -> {
					commitThroughCoordinator(coordinator, transactionId);
					return null;
				}));
			}
			for (Future<?> future : futures) {
				future.get(10, TimeUnit.SECONDS);
			}
		} finally {
			pool.shutdown();
		}

		assertEquals(committers, intervals.size());
		intervals.sort(Comparator.comparingLong(interval -> interval[0]));
		for (int i = 1; i < intervals.size(); i++) {
			assertTrue("overlapping apply() intervals indicate acquireCommitLock() did not truly serialize callers",
					intervals.get(i)[0] >= intervals.get(i - 1)[1]);
		}
	}

	@Test
	public void closeAloneDoesNotCloseTheStrategyWhileAnActivateIsStillInFlight() throws Exception {
		CountDownLatch applyStarted = new CountDownLatch(1);
		CountDownLatch releaseApply = new CountDownLatch(1);
		RecordingStrategy strategy = blockingStrategy(applyStarted, releaseApply);
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(strategy, new RecordingJournalCleaner());

		ExecutorService pool = Executors.newFixedThreadPool(1);
		try {
			Future<?> committer = pool.submit(() -> {
				commitThroughCoordinator(coordinator, "tx-1");
				return null;
			});

			assertTrue("apply() should have started", applyStarted.await(5, TimeUnit.SECONDS));
			coordinator.close();
			assertEquals("close() alone must not close the strategy while activate() is still in flight",
					0, strategy.closeCount.get());

			releaseApply.countDown();
			committer.get(5, TimeUnit.SECONDS);
		} finally {
			pool.shutdown();
		}
	}

	@Test
	public void awaitTerminationBlocksUntilAnInFlightActivateCompletesThenClosesTheStrategyExactlyOnce()
			throws Exception {
		CountDownLatch applyStarted = new CountDownLatch(1);
		CountDownLatch releaseApply = new CountDownLatch(1);
		RecordingStrategy strategy = blockingStrategy(applyStarted, releaseApply);
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(strategy, new RecordingJournalCleaner());

		ExecutorService pool = Executors.newFixedThreadPool(1);
		try {
			Future<?> committer = pool.submit(() -> {
				commitThroughCoordinator(coordinator, "tx-1");
				return null;
			});

			assertTrue("apply() should have started", applyStarted.await(5, TimeUnit.SECONDS));
			coordinator.close();
			releaseApply.countDown();
			committer.get(5, TimeUnit.SECONDS);

			coordinator.awaitTermination();
			assertEquals(1, strategy.closeCount.get());
		} finally {
			pool.shutdown();
		}
	}

	@Test
	public void awaitTerminationDoesNotHoldTheCommitLockWhileWaitingForASlowJournalCleanupTask() throws Exception {
		CountDownLatch applyStarted = new CountDownLatch(1);
		CountDownLatch releaseApply = new CountDownLatch(1);
		CountDownLatch cleanupStarted = new CountDownLatch(1);
		CountDownLatch releaseCleanup = new CountDownLatch(1);
		RecordingStrategy strategy = blockingStrategy(applyStarted, releaseApply);
		FtsIndexUpdateCoordinator.JournalCleaner slowCleaner = transactionId -> {
			cleanupStarted.countDown();
			// Simulates a cleanup task stuck waiting on the base sail's own commit lock -- the
			// same thing that made activate() deadlock before it moved this call off commitLock
			// (see JournalCleaner#remove / FtsSail#removeJournalMarker).
			if (!releaseCleanup.await(10, TimeUnit.SECONDS)) {
				throw new IllegalStateException("test did not release the cleanup task in time");
			}
		};
		DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(strategy, slowCleaner);

		ExecutorService pool = Executors.newFixedThreadPool(3);
		try {
			// Connection A: in flight, holding commitLock inside a blocking apply().
			Future<?> connectionA = pool.submit(() -> {
				commitThroughCoordinator(coordinator, "tx-1");
				return null;
			});
			assertTrue("apply() should have started", applyStarted.await(5, TimeUnit.SECONDS));

			// The terminator and a second connection both queue for commitLock while A still
			// holds it, in that order, so the lock's FIFO queue guarantees the terminator is
			// served first and the second connection observes exactly what a real shutdown would
			// leave it waiting behind: whatever awaitTermination() does with the lock before this
			// second connection gets its turn. The terminator is started (and so queues) before
			// close() purely to pin that ordering -- awaitTermination() itself never checks
			// whether close() ran, and FtsSail#shutDown() always calls close() first regardless.
			Future<?> terminator = pool.submit(() -> {
				coordinator.awaitTermination();
				return null;
			});
			Thread.sleep(150); // let the terminator actually park on commitLock first

			Future<?> connectionB = pool.submit(() -> {
				FtsIndexUpdateCoordinator.CommitLock lock = coordinator.acquireCommitLock();
				try {
					lock.nextSequence();
					coordinator.prepare("tx-2", 1, List.of());
					fail("prepare() should have been rejected once the coordinator was closed");
				} catch (IOException expected) {
					// expected: close() ran while this connection was still queued for commitLock
				} finally {
					lock.close();
				}
				return null;
			});
			Thread.sleep(150); // let connection B park behind the terminator too

			coordinator.close();

			// Let connection A's apply() finish: activate() submits the cleanup task (which
			// blocks on releaseCleanup) and releases commitLock, handing it to the terminator next.
			releaseApply.countDown();
			connectionA.get(5, TimeUnit.SECONDS);
			assertTrue("cleanup task should have started", cleanupStarted.await(5, TimeUnit.SECONDS));

			try {
				connectionB.get(3, TimeUnit.SECONDS);
			} catch (TimeoutException e) {
				releaseCleanup.countDown();
				fail("A connection queued behind the terminator for the FTS commit lock must not be "
						+ "blocked behind awaitTermination()'s wait for a slow journal cleanup task");
				return;
			}

			releaseCleanup.countDown();
			terminator.get(15, TimeUnit.SECONDS);
			assertEquals(1, strategy.closeCount.get());
		} finally {
			pool.shutdown();
		}
	}

	@Test
	public void laterTransactionsContinueAfterAFailedApply() throws Exception {
		AtomicBoolean fail = new AtomicBoolean(true);
		RecordingStrategy strategy = new RecordingStrategy() {
			@Override
			public void apply(FtsIndexUpdate update) throws FtsIndexUpdateException {
				if (fail.getAndSet(false)) {
					throw new FtsIndexUpdateException("forced failure");
				}
				super.apply(update);
			}
		};
		RecordingJournalCleaner cleaner = new RecordingJournalCleaner();
		DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(strategy, cleaner);

		try (FtsIndexUpdateCoordinator.CommitLock lock = coordinator.acquireCommitLock()) {
			coordinator.prepare("tx-1", lock.nextSequence(), List.of());
			coordinator.activate("tx-1");
			fail("Expected the forced failure");
		} catch (FtsIndexUpdateException expected) {
			// expected
		}
		commitThroughCoordinator(coordinator, "tx-2");

		assertEquals("tx-2", strategy.applied.get(0).transactionId());
		assertEquals("the missing update must stay visible in the status",
				"forced failure", coordinator.status().lastFailure());
		coordinator.close();
		coordinator.awaitTermination();
		assertEquals(List.of("tx-2"), cleaner.removed);
	}

	@Test
	public void laterTransactionsContinueAfterAnUnknownRdfCommitOutcome() throws Exception {
		RecordingStrategy strategy = new RecordingStrategy();
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(strategy, new RecordingJournalCleaner());

		// FtsSailConnection neither activates nor rolls back when the RDF commit itself throws.
		try (FtsIndexUpdateCoordinator.CommitLock lock = coordinator.acquireCommitLock()) {
			coordinator.prepare("tx-unknown", lock.nextSequence(), List.of());
		}
		assertNotNull(coordinator.status().lastFailure());
		commitThroughCoordinator(coordinator, "tx-2");
		assertEquals(1, strategy.applied.size());

		coordinator.recover(Set.of());
		assertNull(coordinator.status().lastFailure());
	}

	@Test
	public void closeBetweenPrepareAndActivateStillAppliesTheCommittedUpdate() throws Exception {
		RecordingStrategy strategy = new RecordingStrategy();
		RecordingJournalCleaner cleaner = new RecordingJournalCleaner();
		DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(strategy, cleaner);

		try (FtsIndexUpdateCoordinator.CommitLock lock = coordinator.acquireCommitLock()) {
			coordinator.prepare("tx-1", lock.nextSequence(), List.of());
			coordinator.close();
			coordinator.activate("tx-1");
		}
		coordinator.awaitTermination();

		assertEquals(1, strategy.applied.size());
		assertEquals(List.of("tx-1"), cleaner.removed);
		assertEquals(1, strategy.closeCount.get());
	}

	@Test
	public void failedMarkerRemovalIsRetriedOnShutdown() throws Exception {
		AtomicInteger attempts = new AtomicInteger();
		CountDownLatch firstAttempt = new CountDownLatch(1);
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(new RecordingStrategy(), transactionId -> {
					if (attempts.incrementAndGet() == 1) {
						firstAttempt.countDown();
						throw new IOException("forced cleanup failure");
					}
				});

		commitThroughCoordinator(coordinator, "tx-1");
		assertTrue(firstAttempt.await(5, TimeUnit.SECONDS));
		coordinator.close();
		coordinator.awaitTermination();

		assertEquals(2, attempts.get());
	}

	@Test
	public void unremovedMarkersAreRecordedWithEveryLaterUpdate() throws Exception {
		TrackingStrategy strategy = new TrackingStrategy();
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(strategy, transactionId -> {
					throw new IOException("forced cleanup failure");
				});

		commitThroughCoordinator(coordinator, "tx-1");
		commitThroughCoordinator(coordinator, "tx-2");

		assertEquals(Set.of("tx-1", "tx-2"), strategy.recorded);
	}

	@Test
	public void recoverRemovesMarkersOfRecordedTransactionsWithoutARebuild() throws Exception {
		TrackingStrategy strategy = new TrackingStrategy();
		strategy.recorded = Set.of("tx-1");
		RecordingJournalCleaner cleaner = new RecordingJournalCleaner();
		DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(strategy, cleaner);

		coordinator.recover(Set.of("tx-1"));

		awaitJournalCleanerRemoval(cleaner, "tx-1");
		assertEquals(List.of("tx-1"), cleaner.removed);
		assertTrue(strategy.applied.isEmpty());
	}

	@Test
	public void recoverRebuildsTheIndexWhenAnUpdateIsMissing() throws Exception {
		TrackingStrategy strategy = new TrackingStrategy();
		RecordingJournalCleaner cleaner = new RecordingJournalCleaner();
		DirectFtsIndexUpdateCoordinator coordinator = new DirectFtsIndexUpdateCoordinator(strategy, cleaner);

		coordinator.recover(new FtsIndexUpdateCoordinator.CommittedTransactions() {
			@Override
			public Set<String> read() {
				return Set.of("tx-1");
			}

			@Override
			public void replayStore(FtsIndexUpdateCoordinator.StoreReplayConsumer consumer) throws Exception {
				consumer.accept(List.of(new FtsIndexOperation.Clear()));
			}
		});

		assertEquals(1, strategy.applied.size());
		assertEquals(Set.of("tx-1"), strategy.recorded);
		awaitJournalCleanerRemoval(cleaner, "tx-1");
		assertEquals(List.of("tx-1"), cleaner.removed);
	}

	@Test
	public void interruptedAwaitTerminationCanBeRepeatedAndThenClosesTheStrategy() throws Exception {
		CountDownLatch cleanupStarted = new CountDownLatch(1);
		CountDownLatch releaseCleanup = new CountDownLatch(1);
		RecordingStrategy strategy = new RecordingStrategy();
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(strategy, transactionId -> {
					cleanupStarted.countDown();
					releaseCleanup.await(10, TimeUnit.SECONDS);
				});
		commitThroughCoordinator(coordinator, "tx-1");
		assertTrue(cleanupStarted.await(5, TimeUnit.SECONDS));
		coordinator.close();

		AtomicBoolean interrupted = new AtomicBoolean();
		Thread terminator = new Thread(() -> {
			try {
				coordinator.awaitTermination();
			} catch (InterruptedException e) {
				interrupted.set(true);
			} catch (Exception ignored) {
			}
		});
		terminator.start();
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (terminator.getState() != Thread.State.TIMED_WAITING && System.nanoTime() < deadline) {
			Thread.sleep(5);
		}
		terminator.interrupt();
		terminator.join(5000);
		assertTrue(interrupted.get());

		releaseCleanup.countDown();
		coordinator.awaitTermination();
		assertEquals(1, strategy.closeCount.get());
	}

	@Test
	public void prepareRejectsTransactionsWhenTheIndexIsNotWritable() throws Exception {
		RecordingStrategy strategy = new RecordingStrategy() {
			@Override
			public void ensureWritable() throws IOException {
				throw new IOException("index closed");
			}
		};
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(strategy, new RecordingJournalCleaner());
		try (FtsIndexUpdateCoordinator.CommitLock lock = coordinator.acquireCommitLock()) {
			coordinator.prepare("tx-1", lock.nextSequence(), List.of());
			fail("Expected the transaction to be rejected before RDF commits");
		} catch (IOException expected) {
			assertEquals("index closed", expected.getMessage());
		}
	}

	private static RecordingStrategy blockingStrategy(CountDownLatch applyStarted, CountDownLatch releaseApply) {
		return new RecordingStrategy() {
			@Override
			public void apply(FtsIndexUpdate update) throws FtsIndexUpdateException {
				applyStarted.countDown();
				try {
					releaseApply.await(5, TimeUnit.SECONDS);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
				super.apply(update);
			}
		};
	}

	private static void awaitJournalCleanerRemoval(RecordingJournalCleaner cleaner, String transactionId)
			throws InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (!cleaner.removed.contains(transactionId) && System.nanoTime() < deadline) {
			Thread.sleep(5);
		}
	}

	private static void commitThroughCoordinator(DirectFtsIndexUpdateCoordinator coordinator, String transactionId) {
		try {
			FtsIndexUpdateCoordinator.CommitLock lock = coordinator.acquireCommitLock();
			long sequence = lock.nextSequence();
			coordinator.prepare(transactionId, sequence, List.of());
			coordinator.activate(transactionId);
			lock.close();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	private static class RecordingStrategy implements FtsIndexUpdateStrategy {
		final List<FtsIndexUpdate> applied = Collections.synchronizedList(new ArrayList<>());
		final AtomicInteger closeCount = new AtomicInteger();

		@Override
		public void apply(FtsIndexUpdate update) throws FtsIndexUpdateException {
			applied.add(update);
		}

		@Override
		public void close() {
			closeCount.incrementAndGet();
		}
	}

	private static final class TrackingStrategy extends RecordingStrategy {
		volatile Set<String> recorded = Set.of();

		@Override
		public void apply(FtsIndexUpdate update, Set<String> appliedTransactions) throws FtsIndexUpdateException {
			apply(update);
			recorded = Set.copyOf(appliedTransactions);
		}

		@Override
		public Set<String> appliedTransactions() {
			return recorded;
		}
	}

	private static final class RecordingJournalCleaner implements FtsIndexUpdateCoordinator.JournalCleaner {
		final List<String> removed = Collections.synchronizedList(new ArrayList<>());

		@Override
		public void remove(String transactionId) {
			removed.add(transactionId);
		}
	}
}
