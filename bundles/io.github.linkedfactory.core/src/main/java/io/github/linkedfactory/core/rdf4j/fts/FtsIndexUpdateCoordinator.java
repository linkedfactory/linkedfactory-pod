package io.github.linkedfactory.core.rdf4j.fts;

import java.util.Set;

/**
 * Coordinates durable transaction handoff and ordered strategy delivery.
 * Implementations own WAL persistence, acknowledgement, retries, and recovery;
 * backend strategies only apply idempotent logical updates. Delivery policy is a
 * coordinator concern and may be asynchronous for remote indexes (see
 * {@link FileFtsIndexUpdateCoordinator}) or synchronous for local indexes (see
 * {@link DirectFtsIndexUpdateCoordinator}).
 */
public interface FtsIndexUpdateCoordinator extends AutoCloseable {
	CommitLock acquireCommitLock() throws Exception;

	void prepare(String transactionId, long sequence, Iterable<FtsIndexOperation> operations) throws Exception;

	void activate(String transactionId) throws Exception;

	void rollback(String transactionId) throws Exception;

	void recover(CommittedTransactions committedTransactions) throws Exception;

	default void recover(Set<String> committedTransactionIds) throws Exception {
		recover(() -> committedTransactionIds);
	}

	FtsOutboxStatus status() throws Exception;

	/**
	 * Waits until this coordinator can no longer invoke its strategy or journal cleaner.
	 * Call after {@link #close()} before shutting down resources used by either callback.
	 */
	void awaitTermination() throws Exception;

	@FunctionalInterface
	interface JournalCleaner {
		void remove(String transactionId) throws Exception;
	}

	@FunctionalInterface
	interface CommittedTransactions {
		Set<String> read() throws Exception;

		/** Returns whether {@link #replayStore(StoreReplayConsumer)} is supported. */
		default boolean canReplayStore() {
			return false;
		}

		/**
		 * Passes operations that rebuild the complete index from the RDF store to the consumer.
		 * The operations can be iterated once and only while the consumer runs. Transactions that
		 * commit in the meantime may be missing, or only be partly contained.
		 */
		default void replayStore(StoreReplayConsumer consumer) throws Exception {
			throw new UnsupportedOperationException("The RDF store is not available for an index rebuild");
		}
	}

	@FunctionalInterface
	interface StoreReplayConsumer {
		void accept(Iterable<FtsIndexOperation> operations) throws Exception;
	}

	interface CommitLock extends AutoCloseable {
		long nextSequence() throws Exception;

		@Override
		void close() throws Exception;
	}

	@Override
	void close() throws Exception;
}
