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
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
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
	public void recoverThrowsNamingEachTransactionWhenACommittedTransactionHasNoRecordOfBeingApplied()
			throws Exception {
		DirectFtsIndexUpdateCoordinator coordinator =
				new DirectFtsIndexUpdateCoordinator(new RecordingStrategy(), new RecordingJournalCleaner());
		try {
			coordinator.recover(Set.of("orphaned-tx"));
			fail("Expected recover() to refuse to silently resume with an unresolved journal marker");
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

	private static final class RecordingJournalCleaner implements FtsIndexUpdateCoordinator.JournalCleaner {
		final List<String> removed = Collections.synchronizedList(new ArrayList<>());

		@Override
		public void remove(String transactionId) {
			removed.add(transactionId);
		}
	}
}
