package io.github.linkedfactory.core.rdf4j.fts;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * WAL-free coordinator for embedded, local-only deployments: applies each FTS update to the
 * strategy synchronously inside {@link #activate}, before {@link FtsSailConnection#commit()}
 * returns, instead of durably staging it for an asynchronous worker. This trades the async
 * coordinator's crash-time redo capability for immediate search visibility and a simpler
 * execution model: a leftover RDF journal marker found by {@link #recover} after a crash cannot
 * be replayed (there is no durable record of the operations), so recovery fails loudly rather
 * than silently resuming with a possibly inconsistent index.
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
			throws IOException {
		ensureOpen();
		Objects.requireNonNull(transactionId, "transactionId");
		if (preparedTransactionId != null) {
			throw new IllegalStateException(
					"A prepared FTS transaction is already staged: " + preparedTransactionId);
		}
		preparedTransactionId = transactionId;
		preparedSequence = sequence;
		preparedOperations = operations;
	}

	@Override
	public void activate(String transactionId) throws Exception {
		ensureOpen();
		if (!transactionId.equals(preparedTransactionId)) {
			throw new IllegalStateException("No matching prepared FTS transaction: " + transactionId);
		}
		try {
			strategy.apply(new FtsIndexUpdate(transactionId, preparedSequence, preparedOperations));
		} catch (Exception e) {
			lastFailure = e.getMessage() == null ? e.getClass().getName() : e.getMessage();
			throw e;
		}
		preparedTransactionId = null;
		preparedOperations = null;
		lastSuccessfulDeliveryMillis = System.currentTimeMillis();
		lastFailure = null;
		// Only remove the journal marker after a confirmed successful apply: nothing else will
		// ever clean it up for this coordinator, and a failed apply must leave it in place so a
		// later recover() can detect the unresolved transaction. Submitted off-thread rather than
		// called inline: see the journalCleanupExecutor field comment for why running it under
		// commitLock would deadlock.
		journalCleanupExecutor.execute(() -> {
			try {
				journalCleaner.remove(transactionId);
			} catch (Exception e) {
				logger.error("Unable to remove completed FTS transaction marker {}; it will be reported as "
						+ "unresolved by recover() on the next restart until removed manually", transactionId, e);
			}
		});
	}

	@Override
	public void rollback(String transactionId) {
		if (!transactionId.equals(preparedTransactionId)) {
			throw new IllegalStateException("No matching prepared FTS transaction to roll back: " + transactionId);
		}
		preparedTransactionId = null;
		preparedOperations = null;
	}

	@Override
	public void recover(CommittedTransactions committedTransactions) throws Exception {
		Set<String> outstanding = committedTransactions.read();
		if (!outstanding.isEmpty()) {
			throw new IOException("Synchronous FTS delivery keeps no WAL, so these RDF transactions "
					+ "committed but whether their Lucene update was applied before an earlier crash or "
					+ "shutdown cannot be determined: " + outstanding + ". Confirm manually whether each "
					+ "update is already present in the Lucene index, then either remove the matching "
					+ "urn:linkedfactory:fts:committed-transaction journal triple for that transaction, "
					+ "or rebuild the index from the RDF store.");
		}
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
		// journalCleanupExecutor is left running too: an in-flight activate() on another thread
		// may not have submitted its removal task yet, and shutting the executor down here would
		// reject that submission once activate() gets there.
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
		boolean shouldFinish;
		commitLock.lockInterruptibly();
		try {
			shouldFinish = strategyClosed.compareAndSet(false, true);
		} finally {
			commitLock.unlock();
		}
		if (!shouldFinish) {
			return;
		}
		journalCleanupExecutor.shutdown();
		if (!journalCleanupExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
			logger.warn("FTS journal marker cleanup did not finish within the shutdown grace period; "
					+ "any transaction whose marker removal is still pending will be reported as "
					+ "unresolved by recover() on the next restart until removed manually");
			journalCleanupExecutor.shutdownNow();
		}
		strategy.close();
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
			commitLock.unlock();
		}
	}
}
