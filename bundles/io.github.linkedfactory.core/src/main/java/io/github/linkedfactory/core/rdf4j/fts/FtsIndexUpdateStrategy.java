package io.github.linkedfactory.core.rdf4j.fts;

import java.io.IOException;
import java.util.List;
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

	/**
	 * Returns whether {@link #applyBatch(List)} makes several updates durable at a lower cost
	 * than applying each of them alone. Coordinators pass only single updates otherwise.
	 */
	default boolean supportsBatches() {
		return false;
	}

	/**
	 * Applies consecutive updates in the given order and returns after all of them are durable.
	 * If it fails, any part of the batch may have been applied, and the coordinator delivers all
	 * of its updates again.
	 */
	default void applyBatch(List<FtsIndexUpdate> updates) throws FtsIndexUpdateException {
		for (FtsIndexUpdate update : updates) {
			apply(update);
		}
	}

	/**
	 * Returns whether the index may lack content that is already in the RDF store, for example
	 * because it is new or because an earlier rebuild was not completed.
	 */
	default boolean requiresRebuild() {
		return false;
	}

	/**
	 * Replaces the whole index content with the given update and records the transaction IDs like
	 * {@link #apply(FtsIndexUpdate, Set)}. Until it has succeeded, {@link #requiresRebuild()} is true,
	 * also after a restart.
	 */
	default void rebuild(FtsIndexUpdate update, Set<String> appliedTransactions) throws FtsIndexUpdateException {
		apply(update, appliedTransactions);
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
