package io.github.linkedfactory.core.kvin.partitioned;

import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.leveldb.KvinLevelDb;

import java.io.File;

/**
 * A hot store in a LevelDB database.
 */
final class LevelDbHotStore extends KvinLevelDb implements HotStore {
	private final IdStore sharedIds;

	LevelDbHotStore(File directory, IdStore ids) {
		super(directory, sharedIds(directory, ids));
		this.sharedIds = sharedIds(directory, ids);
	}

	/**
	 * Returns the given ID store unless the directory holds a hot store of an earlier version
	 * with its own URI-ID mappings.
	 */
	private static IdStore sharedIds(File directory, IdStore ids) {
		return ids == null || KvinLevelDb.hasOwnIds(directory) ? null : ids;
	}

	@Override
	public IdStore sharedIdStore() {
		return sharedIds;
	}
}
