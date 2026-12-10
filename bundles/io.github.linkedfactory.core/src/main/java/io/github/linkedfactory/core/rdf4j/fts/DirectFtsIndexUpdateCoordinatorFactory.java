package io.github.linkedfactory.core.rdf4j.fts;

import java.nio.file.Path;

/** Creates the WAL-free coordinator used for synchronous, local-only FTS delivery. */
public final class DirectFtsIndexUpdateCoordinatorFactory implements FtsIndexUpdateCoordinatorFactory {
	@Override
	public FtsIndexUpdateCoordinator create(Path outboxDirectory, String storeIdentity,
			FtsIndexUpdateStrategy strategy, FtsIndexUpdateCoordinator.JournalCleaner journalCleaner) {
		// outboxDirectory and storeIdentity are unused: synchronous delivery keeps no durable WAL.
		return new DirectFtsIndexUpdateCoordinator(strategy, journalCleaner);
	}
}
