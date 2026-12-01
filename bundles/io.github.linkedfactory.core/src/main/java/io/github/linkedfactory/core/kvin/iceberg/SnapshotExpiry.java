package io.github.linkedfactory.core.kvin.iceberg;

import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.HistoryEntry;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.util.PropertyUtil;

import java.util.List;
import java.util.function.Consumer;

/**
 * Expires the snapshots of a table that were replaced by a newer snapshot some time ago.
 */
final class SnapshotExpiry {
	private SnapshotExpiry() {
	}

	/**
	 * The time before which a snapshot of the table must have been replaced to expire, from
	 * the table property {@code history.expire.max-snapshot-age-ms} (default 5 days).
	 */
	static long replacedBefore(Table table) {
		long maxAge = PropertyUtil.propertyAsLong(table.properties(), TableProperties.MAX_SNAPSHOT_AGE_MS,
				TableProperties.MAX_SNAPSHOT_AGE_MS_DEFAULT);
		return System.currentTimeMillis() - maxAge;
	}

	/**
	 * Expires the snapshots that stopped being current before {@code time}, and deletes the
	 * files that no remaining snapshot references with the given function. Reads use the
	 * files of the snapshot that was current when they started, so a snapshot is not expired
	 * just because it was created long ago. Iceberg keeps snapshots of branches and as many as
	 * the table property {@code history.expire.min-snapshots-to-keep} requires.
	 *
	 * @return the expired snapshots
	 */
	static List<Snapshot> expireReplacedBefore(Table table, long time, Consumer<String> deleteFile) {
		return expireReplacedBefore(table, time, deleteFile, false);
	}

	/**
	 * Expires snapshots like {@link #expireReplacedBefore(Table, long, Consumer)}. With
	 * {@code incremental}, Iceberg's incremental cleanup deletes the files: it reads only the
	 * expired snapshots, but deletes a file that a rewrite removed only when the snapshot of
	 * that rewrite expires. Otherwise, the cleanup reads all remaining snapshots and deletes
	 * every file that they do not reach.
	 */
	static List<Snapshot> expireReplacedBefore(Table table, long time, Consumer<String> deleteFile, boolean incremental) {
		table.refresh();
		// the snapshot that was current at the given time; all older snapshots were replaced before
		Snapshot currentAtTime = null;
		for (HistoryEntry entry : table.history()) {
			if (entry.timestampMillis() > time) {
				break;
			}
			Snapshot snapshot = table.snapshot(entry.snapshotId());
			if (snapshot != null) {
				currentAtTime = snapshot;
			}
		}
		if (currentAtTime == null) {
			return List.of();
		}
		long olderThan = currentAtTime.timestampMillis();
		// Iceberg decides which snapshots expire, for example it keeps snapshots of branches
		List<Snapshot> expired = table.expireSnapshots().expireOlderThan(olderThan).apply();
		if (expired.isEmpty()) {
			return List.of();
		}
		/*
		 * Naming the snapshots selects the cleanup that deletes every file the remaining
		 * snapshots do not reach. The default incremental cleanup deletes a data file only
		 * when the snapshot that removed it expires, so files dropped by the latest rewrite
		 * would stay until a later expiry.
		 */
		ExpireSnapshots expire = table.expireSnapshots().expireOlderThan(olderThan).deleteWith(deleteFile::accept);
		if (!incremental) {
			expired.forEach(snapshot -> expire.expireSnapshotId(snapshot.snapshotId()));
		}
		expire.commit();
		return expired;
	}
}
