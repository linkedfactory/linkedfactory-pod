package io.github.linkedfactory.core.rdf4j.fts;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * WAL-free coordinator for embedded, local-only deployments: applies each FTS update to the
 * strategy synchronously inside {@link #activate}, before {@link FtsSailConnection#commit()}
 * returns, instead of durably staging it for an asynchronous worker.
 * <p>
 * The strategy records the IDs of applied transactions atomically with the index content, so
 * {@link #recover} can tell a leftover RDF journal marker of an applied update from one whose
 * update is missing. Missing updates cannot be replayed individually; the index is rebuilt from
 * the RDF store instead. The same happens if the index itself is new or incomplete.
 */
public final class DirectFtsIndexUpdateCoordinator implements FtsIndexUpdateCoordinator {
	private static final Logger logger = LoggerFactory.getLogger(DirectFtsIndexUpdateCoordinator.class);

	private final FtsIndexUpdateStrategy strategy;
	private final JournalCleaner journalCleaner;
	// Guards ordering across concurrent committers: every prepare()-to-activate() sequence holds
	// this lock for its entire duration, so acquiring it also proves no activate() is in flight.
	private final ReentrantLock commitLock = new ReentrantLock();
	// Removing the journal marker commits a second, independent RDF transaction on the base sail
	// (see FtsSail#removeJournalMarker). Doing that while still holding commitLock would deadlock:
	// another connection can already be holding the base sail's own commit lock (acquired by RDF4J
	// before FtsSailConnection#commit even runs) while it waits for commitLock here, so running the
	// removal on its own thread, off commitLock, breaks that cycle the same way the async
	// coordinator's background worker does.
	private final ExecutorService journalCleanupExecutor = Executors.newSingleThreadExecutor(
			r -> new Thread(r, "fts-direct-journal-cleanup"));
	// Index writes never run on the committing thread: interrupting a thread during file I/O closes
	// its FileChannel, which Lucene treats as a fatal error that closes the IndexWriter for good.
	// This is a separate thread from the journal cleanup, which may block on the base sail.
	private final ExecutorService deliveryExecutor = Executors.newSingleThreadExecutor(
			r -> new Thread(r, "fts-direct-delivery"));
	// Applied transactions whose journal marker may still exist. The strategy persists this set with
	// every update, so a marker that outlives the process is recognised by recover().
	private final Set<String> awaitingCleanup = ConcurrentHashMap.newKeySet();
	// Transactions that are, or may be, committed in RDF but missing from the index.
	private final Set<String> unresolved = ConcurrentHashMap.newKeySet();
	private final AtomicLong sequenceCounter = new AtomicLong();
	private final AtomicBoolean strategyClosed = new AtomicBoolean();
	private volatile boolean closed;
	private volatile long lastSuccessfulDeliveryMillis;
	private volatile String lastFailure;
	// Only ever touched by the single caller currently holding commitLock.
	private String preparedTransactionId;
	private long preparedSequence;
	private Iterable<FtsIndexOperation> preparedOperations;

	public DirectFtsIndexUpdateCoordinator(FtsIndexUpdateStrategy strategy, JournalCleaner journalCleaner) {
		this.strategy = Objects.requireNonNull(strategy, "FTS strategy is required");
		this.journalCleaner = Objects.requireNonNull(journalCleaner, "FTS journal cleaner is required");
	}

	@Override
	public CommitLock acquireCommitLock() throws Exception {
		ensureOpen();
		commitLock.lockInterruptibly();
		return new DirectCommitLock();
	}

	@Override
	public void prepare(String transactionId, long sequence, Iterable<FtsIndexOperation> operations)
			throws Exception {
		ensureOpen();
		Objects.requireNonNull(transactionId, "transactionId");
		if (preparedTransactionId != null) {
			throw new IllegalStateException(
					"A prepared FTS transaction is already staged: " + preparedTransactionId);
		}
		// Reject the transaction while RDF can still be rolled back.
		strategy.ensureWritable();
		preparedTransactionId = transactionId;
		preparedSequence = sequence;
		preparedOperations = operations;
	}

	@Override
	public void activate(String transactionId) throws Exception {
		// Deliberately no ensureOpen(): RDF has already committed, so the update must be applied even
		// if close() was called in the meantime. awaitTermination() waits for commitLock before it
		// closes the strategy.
		if (!transactionId.equals(preparedTransactionId)) {
			throw new IllegalStateException("No matching prepared FTS transaction: " + transactionId);
		}
		try {
			applyAndRecord(new FtsIndexUpdate(transactionId, preparedSequence, preparedOperations),
					Set.of(transactionId));
		} catch (Exception | Error e) {
			markUnresolved(transactionId, e.getMessage() == null ? e.getClass().getName() : e.getMessage());
			throw e;
		} finally {
			clearPrepared();
		}
		if (unresolved.isEmpty()) {
			lastFailure = null;
		}
		scheduleJournalCleanup();
	}

	@Override
	public void rollback(String transactionId) {
		if (!transactionId.equals(preparedTransactionId)) {
			throw new IllegalStateException("No matching prepared FTS transaction to roll back: " + transactionId);
		}
		clearPrepared();
	}

	@Override
	public void recover(CommittedTransactions committedTransactions) throws Exception {
		commitLock.lockInterruptibly();
		try {
			// Collect the applied IDs before reading the journal: a concurrent cleanup may remove a
			// marker, and forget its ID, after the journal has been read.
			Set<String> applied = new LinkedHashSet<>(awaitingCleanup);
			applied.addAll(strategy.appliedTransactions());
			Set<String> outstanding = committedTransactions.read();
			Set<String> missing = new LinkedHashSet<>(outstanding);
			missing.removeAll(applied);
			boolean incomplete = strategy.requiresRebuild() && committedTransactions.canReplayStore();
			if (missing.isEmpty() && !incomplete) {
				awaitingCleanup.addAll(outstanding);
			} else {
				rebuild(committedTransactions, outstanding, missing);
			}
			unresolved.clear();
			lastFailure = null;
			if (!outstanding.isEmpty()) {
				scheduleJournalCleanup();
			}
		} finally {
			commitLock.unlock();
		}
	}

	private void rebuild(CommittedTransactions committedTransactions, Set<String> outstanding, Set<String> missing)
			throws IOException {
		if (missing.isEmpty()) {
			logger.info("The FTS index is new or incomplete; building it from the RDF store");
		} else {
			logger.warn("The FTS index may miss the updates of the committed RDF transactions {}; "
					+ "rebuilding it from the RDF store", missing);
		}
		long startedAt = System.nanoTime();
		try {
			// The store is read on the delivery thread too, so its connection stays on one thread.
			runOnDeliveryThread(() -> {
				committedTransactions.replayStore(operations -> {
					strategy.rebuild(new FtsIndexUpdate("rebuild", sequenceCounter.incrementAndGet(), operations),
							outstanding);
					awaitingCleanup.clear();
					awaitingCleanup.addAll(outstanding);
					lastSuccessfulDeliveryMillis = System.currentTimeMillis();
				});
				return null;
			});
		} catch (Exception e) {
			missing.forEach(id -> markUnresolved(id, "FTS index rebuild failed: " + e.getMessage()));
			throw new IOException("Unable to rebuild the FTS index from the RDF store. Committed RDF transactions "
					+ "missing in the index: " + missing + ". The rebuild is repeated on the next start.", e);
		}
		logger.info("FTS index rebuild completed durationMs={}",
				TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt));
	}

	private void applyAndRecord(FtsIndexUpdate update, Set<String> transactionIds) throws Exception {
		runOnDeliveryThread(() -> {
			applyDirectly(update, transactionIds);
			return null;
		});
	}

	private void applyDirectly(FtsIndexUpdate update, Set<String> transactionIds) throws FtsIndexUpdateException {
		Set<String> recorded = new LinkedHashSet<>(awaitingCleanup);
		recorded.addAll(transactionIds);
		strategy.apply(update, recorded);
		awaitingCleanup.addAll(transactionIds);
		lastSuccessfulDeliveryMillis = System.currentTimeMillis();
	}

	/** Waits uninterruptibly, because the outcome of a started index write must be known. */
	private void runOnDeliveryThread(Callable<Void> task) throws Exception {
		Future<Void> result = deliveryExecutor.submit(task);
		boolean interrupted = false;
		try {
			while (true) {
				try {
					result.get();
					return;
				} catch (InterruptedException e) {
					interrupted = true;
				} catch (ExecutionException e) {
					if (e.getCause() instanceof Error error) {
						throw error;
					}
					throw (Exception) e.getCause();
				}
			}
		} finally {
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}
	}

	/**
	 * Removes all markers of applied transactions. A marker whose removal fails stays in
	 * {@link #awaitingCleanup} and is retried after the next update, on shutdown, and by recover().
	 */
	private void scheduleJournalCleanup() {
		journalCleanupExecutor.execute(() -> {
			for (String transactionId : awaitingCleanup) {
				try {
					journalCleaner.remove(transactionId);
					awaitingCleanup.remove(transactionId);
				} catch (Exception e) {
					logger.warn("Unable to remove completed FTS transaction marker {}; the removal is retried",
							transactionId, e);
				}
			}
		});
	}

	private void markUnresolved(String transactionId, String reason) {
		unresolved.add(transactionId);
		lastFailure = reason;
		logger.error("The FTS index may miss the update of RDF transaction {} until the next recovery or restart: {}",
				transactionId, reason);
	}

	private void clearPrepared() {
		preparedTransactionId = null;
		preparedOperations = null;
	}

	@Override
	public FtsOutboxStatus status() {
		// Delivery never queues: there is no backlog concept for a synchronous coordinator.
		return new FtsOutboxStatus(0, 0, 0, 0, 0, -1, 0, lastSuccessfulDeliveryMillis, lastFailure, 0, null);
	}

	@Override
	public void close() {
		// Reject later prepare() calls only; the strategy may still be mid-apply() on another
		// thread, so it must not be closed until awaitTermination() confirms that has finished.
		// The executors are left running too, since an in-flight activate() still needs them.
		closed = true;
	}

	@Override
	public void awaitTermination() throws Exception {
		// Acquire commitLock only long enough to confirm no activate() is still in flight, then
		// release it before waiting on journalCleanupExecutor: that wait can take a while (the
		// cleanup task commits its own RDF transaction on the base sail), and holding commitLock
		// for all of it would recreate the same AB-BA deadlock activate() avoids by not running
		// cleanup inline -- a separate connection can be parked waiting for commitLock while
		// holding the base sail's own commit lock that the cleanup task needs. close() is always
		// called before awaitTermination() (see FtsSail#shutDown), so once this thread has held
		// commitLock once, no later prepare() can ever succeed and no one will need commitLock again.
		commitLock.lockInterruptibly();
		try {
			if (!journalCleanupExecutor.isShutdown()) {
				if (!awaitingCleanup.isEmpty()) {
					scheduleJournalCleanup();
				}
				journalCleanupExecutor.shutdown();
			}
		} finally {
			commitLock.unlock();
		}
		// An interrupt here leaves the strategy open, so that a repeated call can finish the job.
		if (!journalCleanupExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
			logger.warn("FTS journal marker cleanup did not finish within the shutdown grace period; "
					+ "the remaining markers are removed on the next start");
			journalCleanupExecutor.shutdownNow();
		}
		if (strategyClosed.compareAndSet(false, true)) {
			try {
				runOnDeliveryThread(() -> {
					strategy.close();
					return null;
				});
			} finally {
				deliveryExecutor.shutdown();
			}
		}
	}

	private void ensureOpen() throws IOException {
		if (closed) {
			throw new IOException("Direct FTS update coordinator is closed");
		}
	}

	private final class DirectCommitLock implements CommitLock {
		private boolean released;

		@Override
		public long nextSequence() {
			if (released) {
				throw new IllegalStateException("FTS commit lock is closed");
			}
			return sequenceCounter.incrementAndGet();
		}

		@Override
		public void close() {
			if (released) {
				return;
			}
			released = true;
			try {
				if (preparedTransactionId != null) {
					// Neither activated nor rolled back: the outcome of the RDF commit is unknown. Let
					// other transactions continue; recover() decides by means of the RDF journal.
					markUnresolved(preparedTransactionId, "The outcome of the RDF commit is unknown");
					clearPrepared();
				}
			} finally {
				commitLock.unlock();
			}
		}
	}
}
