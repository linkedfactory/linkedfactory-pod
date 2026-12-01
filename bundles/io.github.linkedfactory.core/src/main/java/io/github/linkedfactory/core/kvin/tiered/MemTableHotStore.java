package io.github.linkedfactory.core.kvin.tiered;

import io.github.linkedfactory.core.kvin.records.KvinRecord;
import net.enilink.commons.iterator.IExtendedIterator;
import java.util.List;

import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.memtable.KvinMemTable;

import java.io.File;
import java.io.IOException;

/**
 * A hot store in a {@link KvinMemTable}.
 */
final class MemTableHotStore extends KvinMemTable implements HotStore {
	private final IdStore sharedIds;

	MemTableHotStore(File directory, boolean syncWrites, IdStore ids) throws IOException {
		super(directory.toPath(), syncWrites, sharedIds(directory, ids));
		this.sharedIds = sharedIds(directory, ids);
	}

	/**
	 * Returns the given ID store unless the directory holds a hot store of an earlier version
	 * with its own URI-ID mappings.
	 */
	private static IdStore sharedIds(File directory, IdStore ids) {
		return ids == null || KvinMemTable.hasOwnIds(directory.toPath()) ? null : ids;
	}

	@Override
	public IdStore sharedIdStore() {
		return sharedIds;
	}

	@Override
	public List<IExtendedIterator<KvinRecord>> fetchAllRecords(int parts) {
		// the records of a store with own mappings have other IDs than the archive
		return sharedIds == null ? null : super.fetchAllRecords(parts);
	}
}
