package io.github.linkedfactory.core.rdf4j.fts;

import java.io.IOException;
import java.util.Set;

public interface FtsIndexUpdateStrategy extends AutoCloseable {
	/**
	 * Applies one committed logical update. The coordinator owns transaction markers,
	 * durable storage, retries, ordering, and recovery; this method must be idempotent
	 * because delivery can be repeated after an uncertain backend acknowledgement.
	 * Coordinators may invoke a strategy asynchronously or synchronously according
	 * to the selected delivery policy.
	 */
	void apply(FtsIndexUpdate update) throws FtsIndexUpdateException;

	/**
	 * Applies an update and records the given transaction IDs as applied, atomically with the
	 * index content. They replace the previously recorded IDs. Strategies that cannot record
	 * them only apply the update; recovery then treats the transactions as not applied.
	 */
	default void apply(FtsIndexUpdate update, Set<String> appliedTransactions) throws FtsIndexUpdateException {
		apply(update);
	}

	/** Returns the transaction IDs recorded with the last durable index content. */
	default Set<String> appliedTransactions() {
		return Set.of();
	}

	/** Fails if the index cannot accept updates anymore, for example after a fatal I/O error. */
	default void ensureWritable() throws IOException {
	}

	@Override
	default void close() throws Exception {
	}
}
