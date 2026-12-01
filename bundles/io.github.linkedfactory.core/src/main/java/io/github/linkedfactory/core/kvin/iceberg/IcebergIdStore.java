package io.github.linkedfactory.core.kvin.iceberg;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.values.bloomfilter.BlockSplitBloomFilter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Persistent URI-ID mappings in three independent Iceberg tables.
 *
 * <p>New mappings are staged until {@link #flush()} (or close). For a local archive,
 * allocation holds the archive's file lock until flushing, so callers must flush a batch
 * before waiting for another process to allocate IDs. A remote archive has no file lock,
 * so only one process may allocate IDs in it. Instances in this JVM coordinate
 * automatically, flushing a previous allocator before switching writers.
 * Pending batches automatically flush at 8192 mappings.</p>
 *
 * <p>A flush commits the mappings without holding the lock of lookups and allocations, so that
 * other threads go on meanwhile; the mappings it commits are still found. At most one flush
 * commits at a time. A flush whose mappings are committed by the running one waits for it, and
 * the mappings staged meanwhile are committed together by the next one, so that concurrent
 * flushes share commits. Each flush returns once the mappings staged before it are committed.</p>
 *
 * <p>With a local copy of the mappings, see {@link KvinIcebergOptions.Builder#idCacheDirectory},
 * the copy also records the snapshot of each table up to which it has all mappings. Own appends
 * and compactions keep it complete, and the appends of other processes are copied from their
 * data files. A URI that a complete copy does not have is not in the table, so looking up a new
 * URI reads no data files.</p>
 *
 * <p>Each flush appends a small data file to the tables of the new mappings. After an append,
 * tiered compaction runs in a background thread, one compaction at a time per store: a file's
 * tier is {@code floor(log_F(recordCount))}, where F is the table property
 * {@code kvin.compaction.min-files} (default 8, minimum 2), and F files of one tier are merged
 * into one file of a higher tier, so the number of files grows only logarithmically with the
 * number of mappings. Appended and merged files are sorted by ID and have small row groups with
 * a Bloom filter for the URIs, so that lookups read only few row groups. Background compaction
 * failures are logged; {@link #compact()} runs a compaction and throws its failures.
 * {@link #expireSnapshots()} deletes the files that compactions replaced.</p>
 */
public class IcebergIdStore implements IdStore, AutoCloseable {
	private static final Logger log = LoggerFactory.getLogger(IcebergIdStore.class);
	private static final int MAX_COMMIT_RETRIES = 5;
	private static final int ID_CACHE_SIZE = 250_000;
	private static final int BATCH_SIZE = 8192;
	// the most URIs that are remembered as not found by the last scan
	private static final int MAX_ABSENT_URIS = 4 * BATCH_SIZE;
	private static final PartitionSpec SPEC = PartitionSpec.unpartitioned();
	private static final Schema ID_SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()), Types.NestedField.required(2, "value", Types.StringType.get()));
	// the field ID of the id column
	private static final int ID_FIELD = 1;
	private static final long NO_SNAPSHOT = -1L;
	// the number of mappings that are written to the local copy at once when it copies a table
	private static final int MIRROR_COPY_BATCH = 10_000;
	private static final SortOrder ID_SORT_ORDER = SortOrder.builderFor(ID_SCHEMA).asc("id").build();
	static final String COMPACTION_MIN_FILES = "kvin.compaction.min-files";
	static final int DEFAULT_COMPACTION_MIN_FILES = 8;
	// at most this many files are merged at once, so that a merge has a bounded number of readers
	private static final int COMPACTION_MAX_INPUT_FILES = 128;
	// small row groups, so that the ID statistics and the Bloom filters of the URIs skip most of a file
	static final long ID_ROW_GROUP_SIZE = 1024 * 1024;
	/*
	 * Snapshots of the ID tables expire one minute after they were replaced. The tables only
	 * grow, so old snapshots are only needed by reads that started on them. Every flush adds a
	 * snapshot, and each commit and each lookup after a commit reads the metadata with all of
	 * them, so that keeping them for days made flushes and lookups slower with each flush.
	 */
	static final long ID_SNAPSHOT_MAX_AGE_MS = 60_000;
	// the number of snapshots of an ID table above which the compaction thread expires old ones
	static final int ID_SNAPSHOTS_BEFORE_EXPIRY = 100;
	// the compaction thread expires the snapshots of an ID table at most once in this time
	static final long ID_EXPIRY_INTERVAL_MS = 10_000;
	/*
	 * Each commit writes a new metadata file with all snapshots, so that the metadata files
	 * would grow quadratically with the number of flushes. Only the latest versions are kept,
	 * see deleteRemovedMetadataFiles. A table property that is set keeps its value.
	 */
	static final Map<String, String> METADATA_PROPERTIES = Map.of(
			TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "10",
			TableProperties.MAX_SNAPSHOT_AGE_MS, Long.toString(ID_SNAPSHOT_MAX_AGE_MS));
	/*
	 * The false positive rate of the Bloom filters for one URI. A lookup checks the URIs of a
	 * batch at once and reads a row group if one of them passes the filter, so that a rate of
	 * 1% would read nearly every row group for a batch of 1000 URIs.
	 */
	static final double BLOOM_FILTER_FPP = 1e-4;
	// the bytes of a row in a row group besides the ID and the URI, as measured for Parquet 1.18
	private static final int ROW_OVERHEAD_BYTES = 2;
	/*
	 * Runs the tasks of scans and commits in the calling thread. Iceberg polls for tasks of
	 * other threads in steps of up to 10 ms, which takes longer than the tasks of the small
	 * ID tables.
	 */
	private static final ExecutorService IN_CALLER = com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService();
	private static final Cache<String, Coordinator> COORDINATORS = CacheBuilder.newBuilder().weakValues().build();

	private final ArchiveLocation root;
	private final IdTable[] ids = new IdTable[3];
	private final Coordinator coordinator;
	@SuppressWarnings("unchecked")
	private final Map<URI, Long>[] pending = new Map[]{new HashMap<>(), new HashMap<>(), new HashMap<>()};
	// the mappings that the running flush commits; lookups still find them
	@SuppressWarnings("unchecked")
	private final Map<URI, Long>[] committing = new Map[]{new HashMap<>(), new HashMap<>(), new HashMap<>()};
	private FileChannel channel;
	private java.nio.channels.FileLock lock;
	private int pendingCount;
	// whether a flush commits mappings; at most one flush commits at a time
	private boolean flushing;
	// the number of mappings that were staged, and the number of them that are committed
	private long stagedMappings, committedMappings;
	private volatile boolean closed;
	// runs one compaction or snapshot expiry at a time; requests while one is queued are coalesced
	private final ExecutorService compactor = Executors.newSingleThreadExecutor(task -> {
		Thread thread = new Thread(task, "kvin-iceberg-id-compaction");
		thread.setDaemon(true);
		return thread;
	});
	private final AtomicBoolean compactionScheduled = new AtomicBoolean();
	// runs before a flush commits, without the monitor, for tests
	volatile Runnable beforeCommit;
	// the data files that lookups and the local copy read, for tests
	private final java.util.concurrent.atomic.AtomicLong dataFileReads = new java.util.concurrent.atomic.AtomicLong();
	// the local copy of the committed mappings, or null
	private final LocalIdMirror mirror;

	private static final class Coordinator {
		IcebergIdStore writer;
		// serializes the commits of appends and compactions, without blocking lookups
		final Object commits = new Object();
	}

	public IcebergIdStore(String archiveLocation) {
		this(KvinIcebergOptions.builder(archiveLocation).build());
	}

	/**
	 * Opens the URI-ID tables of an archive. Of the settings, only the location and the Hadoop
	 * properties apply to the URI-ID tables.
	 */
	public IcebergIdStore(KvinIcebergOptions options) {
		this(options, false);
	}

	IcebergIdStore(KvinIcebergOptions options, boolean requireExisting) {
		root = ArchiveLocation.of(options.location());
		try {
			String key = root.toString();
			if (root.isLocal()) {
				Files.createDirectories(root.localPath());
				// Canonical paths also coordinate instances opened through directory symlinks.
				key = root.localPath().toRealPath().toString();
			}
			coordinator = COORDINATORS.get(key, Coordinator::new);
			synchronized (coordinator) {
				if (coordinator.writer != null) {
					coordinator.writer.flush();
				}
				try (FileChannel initialization = openLockFile(); var ignored = initialization == null ? null : initialization.lock()) {
					Configuration conf = options.newHadoopConfiguration();
					HadoopTables tables = new HadoopTables(conf);
					String[] names = {"items", "contexts", "properties"};
					if (requireExisting) {
						for (String name : names) {
							String path = "iceberg-ids/" + name;
							if (!root.exists(path + "/metadata", conf)) {
								throw new IOException("Missing Iceberg ID table at " + root.resolve(path));
							}
						}
					}
					for (int kind = 0; kind < names.length; kind++) {
						String path = "iceberg-ids/" + names[kind];
						String location = root.resolve(path);
						Table table = root.exists(path + "/metadata", conf) ? tables.load(location)
								: tables.create(ID_SCHEMA, SPEC, tableProperties(), location);
						if (!table.schema().sameSchema(ID_SCHEMA) || !table.spec().isUnpartitioned()) {
							throw new IllegalStateException("Incompatible Iceberg ID table at " + location);
						}
						Map<String, String> missing = new HashMap<>(METADATA_PROPERTIES);
						missing.keySet().removeAll(table.properties().keySet());
						if (!"false".equals(table.properties().get(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED))) {
							// the store deletes old metadata files itself, see deleteRemovedMetadataFiles
							missing.put(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "false");
						}
						if (!missing.isEmpty()) {
							// tables of earlier versions kept every metadata file or let Iceberg delete them
							var update = table.updateProperties();
							missing.forEach(update::set);
							commitAndDeleteOldMetadata(table, update::commit);
						}
						if (!table.sortOrder().sameOrder(ID_SORT_ORDER)) {
							// new appends and merges are sorted by ID; earlier files are sorted when merged
							commitAndDeleteOldMetadata(table, () -> table.replaceSortOrder().asc("id").commit());
						}
						enableManifestCaching(table);
						// a separate instance, so that compaction neither shares state with nor blocks lookups
						Table compactionTable = tables.load(location);
						enableManifestCaching(compactionTable);
						Table appendTable = tables.load(location);
						enableManifestCaching(appendTable);
						ids[kind] = new IdTable(kind, names[kind], table, compactionTable, appendTable);
					}
				}
			}
		} catch (IOException e) {
			throw new UncheckedIOException("Unable to initialize Iceberg IDs at " + root, e);
		} catch (java.util.concurrent.ExecutionException e) {
			throw new IllegalStateException(e);
		}
		mirror = openMirror(options.idCacheDirectory());
	}

	private LocalIdMirror openMirror(Path directory) {
		if (directory == null) {
			return null;
		}
		try {
			return LocalIdMirror.open(directory, java.util.Arrays.stream(ids).map(idTable -> idTable.table.uuid().toString()).toList());
		} catch (IOException | RuntimeException e) {
			// for example, if another process uses the directory
			log.warn("Unable to open the local copy of the Iceberg IDs at {}; IDs are read from {}", directory, root, e);
			return null;
		}
	}

	/**
	 * Opens the lock file that serializes ID allocation across processes, or returns
	 * {@code null} for a remote archive, which has no file locks.
	 */
	private FileChannel openLockFile() throws IOException {
		if (!root.isLocal()) {
			return null;
		}
		return FileChannel.open(root.localPath().resolve("iceberg-ids.lock"),
				StandardOpenOption.CREATE, StandardOpenOption.WRITE);
	}

	private static int index(IdKind kind) {
		return switch (kind) {
			case ITEM -> 0;
			case CONTEXT -> 1;
			case PROPERTY -> 2;
		};
	}

	private void ensureOpen() {
		if (closed) {
			throw new IllegalStateException("Iceberg ID store is closed");
		}
	}

	private void beginAllocation() {
		if (coordinator.writer == this) {
			return;
		}
		while (coordinator.writer != null && coordinator.writer != this) {
			coordinator.writer.flushAll();
		}
		try {
			channel = openLockFile();
			lock = channel == null ? null : channel.lock();
			coordinator.writer = this;
			for (IdTable idTable : ids) {
				idTable.refresh();
			}
		} catch (IOException | RuntimeException e) {
			releaseAllocation();
			if (e instanceof IOException io) {
				throw new UncheckedIOException(io);
			}
			throw (RuntimeException) e;
		}
	}

	@Override
	public long getId(URI uri, IdKind kind, boolean createIfNotExists) {
		return getIds(List.of(uri), kind, createIfNotExists).getOrDefault(uri, 0L);
	}

	/**
	 * Resolves a batch with a single scan for uncached, unstaged URIs. Missing
	 * mappings are omitted unless {@code create} is true.
	 */
	public Map<URI, Long> resolveIds(List<URI> uris, IdKind kind, boolean create) {
		return getIds(uris, kind, create);
	}

	@Override
	public Map<URI, Long> getIds(Collection<URI> uris, IdKind kind, boolean create) {
		synchronized (coordinator) {
			ensureOpen();
			if (create && !uris.isEmpty()) {
				beginAllocation();
			}
			int k = index(kind);
			List<URI> unstaged = uris.stream().filter(uri -> staged(k, uri) == null).toList();
			Map<URI, Long> result = ids[k].resolveIds(unstaged);
			for (URI uri : uris) {
				Long staged = staged(k, uri);
				if (staged != null) {
					result.put(uri, staged);
				}
				if (create && !result.containsKey(uri)) {
					ids[k].ensureNextId();
					long id = ++ids[k].nextId;
					pending[k].put(uri, id);
					stagedMappings++;
					result.put(uri, id);
					if (++pendingCount >= BATCH_SIZE && !flushing) {
						// Keep the monitor and the lock: lookups for the rest of this batch must stay valid.
						commitPending(false);
					}
				}
			}
			if (pendingCount >= BATCH_SIZE) {
				// a flush was running, so the mappings are committed after it
				flush();
			}
			return result;
		}
	}

	@Override
	public URI getUri(long id, IdKind kind) {
		return getUris(Set.of(id), kind).get(id);
	}

	/**
	 * Returns the ID of a mapping that is staged or committed by the running flush, or null.
	 */
	private Long staged(int k, URI uri) {
		Long id = pending[k].get(uri);
		return id != null ? id : committing[k].get(uri);
	}

	URI cachedUri(long id, IdKind kind) {
		synchronized (coordinator) {
			return ids[index(kind)].reverse.getIfPresent(id);
		}
	}

	Map<Long, URI> resolveUris(Set<Long> requested, IdKind kind) {
		return getUris(requested, kind);
	}

	@Override
	public Map<Long, URI> getUris(Collection<Long> requestedIds, IdKind kind) {
		synchronized (coordinator) {
			ensureOpen();
			Set<Long> requested = new HashSet<>(requestedIds);
			Map<Long, URI> result = new HashMap<>();
			int k = index(kind);
			for (Map<URI, Long> staged : List.of(pending[k], committing[k])) {
				staged.forEach((uri, id) -> {
					if (requested.contains(id)) {
						result.put(id, uri);
					}
				});
			}
			Set<Long> missing = new HashSet<>(requested);
			missing.removeAll(result.keySet());
			result.putAll(ids[k].resolveUris(missing));
			return result;
		}
	}

	/**
	 * Commits the mappings that were staged before this call. If a flush commits mappings,
	 * waits for it, and commits the mappings that were staged meanwhile together, so that
	 * concurrent flushes share commits. The mappings are committed without holding the
	 * monitor, so that lookups and allocations of other threads go on meanwhile.
	 */
	@Override
	public void flush() {
		synchronized (coordinator) {
			ensureOpen();
			long staged = stagedMappings;
			boolean interrupted = false;
			try {
				while (flushing && committedMappings < staged) {
					try {
						coordinator.wait();
					} catch (InterruptedException e) {
						interrupted = true;
					}
				}
			} finally {
				if (interrupted) {
					Thread.currentThread().interrupt();
				}
			}
			if (committedMappings >= staged || pendingCount == 0) {
				releaseIfIdle();
				return;
			}
			prepareCommit();
		}
		commitPrepared(true);
	}

	/**
	 * Flushes until no mappings are staged.
	 */
	private void flushAll() {
		synchronized (coordinator) {
			while (pendingCount > 0 || flushing) {
				flush();
			}
			releaseIfIdle();
		}
	}

	/**
	 * Commits the pending mappings. Requires that no flush is running.
	 *
	 * @param release whether to release the allocation lock if no mappings are staged afterwards
	 */
	private void commitPending(boolean release) {
		prepareCommit();
		commitPrepared(release);
	}

	/**
	 * Moves the pending mappings to the mappings that are committed. Requires the monitor and
	 * that no flush is running.
	 */
	private void prepareCommit() {
		flushing = true;
		for (int k = 0; k < ids.length; k++) {
			committing[k].putAll(pending[k]);
			pending[k].clear();
		}
		pendingCount = 0;
	}

	/**
	 * Commits the prepared mappings. Called with or without the monitor; only the flushing
	 * thread uses the tables of the appends.
	 */
	private void commitPrepared(boolean release) {
		long committed;
		synchronized (coordinator) {
			committed = stagedMappings - pendingCount;
		}
		Snapshot[] snapshots = new Snapshot[ids.length];
		IOException failure = null;
		RuntimeException runtimeFailure = null;
		int k = 0;
		try {
			Runnable hook = beforeCommit;
			if (hook != null) {
				hook.run();
			}
			for (; k < ids.length; k++) {
				snapshots[k] = ids[k].append(committing[k]);
			}
		} catch (IOException e) {
			failure = e;
		} catch (RuntimeException e) {
			runtimeFailure = e;
		}
		synchronized (coordinator) {
			for (int table = 0; table < ids.length; table++) {
				if (table < k) {
					ids[table].committed(committing[table], snapshots[table]);
				} else {
					// Keep the lock after a failed append: published IDs must never be reassigned.
					pending[table].putAll(committing[table]);
					pendingCount += committing[table].size();
				}
				committing[table].clear();
			}
			if (k == ids.length) {
				committedMappings = Math.max(committedMappings, committed);
			}
			flushing = false;
			coordinator.notifyAll();
			if (release) {
				releaseIfIdle();
			}
		}
		if (failure != null) {
			throw new UncheckedIOException("Unable to flush Iceberg IDs", failure);
		}
		if (runtimeFailure != null) {
			throw runtimeFailure;
		}
	}

	private void releaseIfIdle() {
		if (pendingCount == 0 && !flushing && coordinator.writer == this) {
			releaseAllocation();
		}
	}

	private void releaseAllocation() {
		try {
			if (lock != null) {
				lock.close();
			}
			if (channel != null) {
				channel.close();
			}
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		} finally {
			lock = null;
			channel = null;
			if (coordinator.writer == this) {
				coordinator.writer = null;
			}
		}
	}

	/**
	 * Flushes the pending mappings, and waits for a running compaction before closing.
	 */
	@Override
	public void close() {
		synchronized (coordinator) {
			if (closed) {
				return;
			}
			flushAll();
			closed = true;
		}
		compactor.shutdown();
		try {
			while (!compactor.awaitTermination(10, TimeUnit.SECONDS)) {
				log.info("Waiting for the compaction of the Iceberg ID tables at {} before closing", root);
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		for (IdTable idTable : ids) {
			ManifestFiles.dropCache(idTable.table.io());
			ManifestFiles.dropCache(idTable.compactionTable.io());
			ManifestFiles.dropCache(idTable.appendTable.io());
		}
		if (mirror != null) {
			try {
				mirror.close();
			} catch (IOException e) {
				log.warn("Unable to close the local copy of the Iceberg IDs of {}", root, e);
			}
		}
	}

	/**
	 * Starts a background compaction unless one is already queued. A compaction that is
	 * running when this is called is followed by another one, so that new files are considered.
	 */
	private void scheduleCompaction() {
		if (!closed && compactionScheduled.compareAndSet(false, true)) {
			try {
				compactor.execute(() -> {
					compactionScheduled.set(false);
					for (IdTable idTable : ids) {
						try {
							idTable.compactTiers();
						} catch (IOException | RuntimeException e) {
							log.error("Compacting the Iceberg ID table {} failed; its mappings are unchanged",
									idTable.name, e);
						}
						try {
							long now = System.currentTimeMillis();
							if (now - idTable.lastExpiry >= ID_EXPIRY_INTERVAL_MS
									&& idTable.snapshotCount() > ID_SNAPSHOTS_BEFORE_EXPIRY) {
								idTable.lastExpiry = now;
								// reads only the expired snapshots, as there may be many of the last minute
								expire(idTable, true);
							}
						} catch (RuntimeException e) {
							log.warn("Expiring snapshots of the Iceberg ID table {} failed", idTable.name, e);
						}
					}
				});
			} catch (RejectedExecutionException e) {
				// the store is closing
				compactionScheduled.set(false);
			}
		}
	}

	/**
	 * Compacts the files of all ID tables, see the class description, after a running
	 * background compaction.
	 *
	 * @throws UncheckedIOException if reading or writing data files fails
	 */
	public void compact() {
		runInCompactor(() -> {
			for (IdTable idTable : ids) {
				idTable.compactTiers();
			}
			return null;
		});
	}

	/**
	 * Expires the snapshots of the ID tables that were replaced by a newer snapshot longer ago
	 * than the table property {@code history.expire.max-snapshot-age-ms} (default 5 days), and
	 * deletes the files that only they reference, such as the files that compactions merged.
	 * The ID tables only grow, so the current snapshot has all mappings.
	 *
	 * @return the number of expired snapshots
	 */
	public int expireSnapshots() {
		return runInCompactor(() -> {
			int expired = 0;
			for (IdTable idTable : ids) {
				expired += expire(idTable, false);
			}
			if (expired > 0) {
				log.info("Expired {} snapshots of the Iceberg ID tables at {}", expired, root);
			}
			return expired;
		});
	}

	/**
	 * Expires the snapshots of the table that were replaced longer ago than the table property
	 * {@code history.expire.max-snapshot-age-ms}, and deletes the files that only they reference.
	 * Runs in the compaction thread; commits like the appends of this JVM, one at a time.
	 *
	 * @param incremental whether to use the incremental cleanup, see
	 *                    {@link SnapshotExpiry#expireReplacedBefore(Table, long, java.util.function.Consumer, boolean)}
	 * @return the number of expired snapshots
	 */
	private int expire(IdTable idTable, boolean incremental) {
		Table table = idTable.compactionTable;
		int[] count = {0};
		synchronized (coordinator.commits) {
			table.refresh();
			commitAndDeleteOldMetadata(table, () -> count[0] = SnapshotExpiry.expireReplacedBefore(table,
					SnapshotExpiry.replacedBefore(table), table.io()::deleteFile, incremental).size());
		}
		log.debug("Expired {} snapshots of the Iceberg ID table {}", count[0], idTable.name);
		return count[0];
	}

	/**
	 * Returns the number of data files of the ID tables that lookups and the local copy read,
	 * for tests.
	 */
	long dataFileReads() {
		return dataFileReads.get();
	}

	/**
	 * Returns the number of staged mappings that no flush commits yet, for tests.
	 */
	int pendingMappings() {
		synchronized (coordinator) {
			return pendingCount;
		}
	}

	/**
	 * Waits until the background compactions that were scheduled before this call are done.
	 */
	void awaitCompaction() {
		runInCompactor(() -> null);
	}

	private <T> T runInCompactor(Callable<T> task) {
		try {
			return compactor.submit(task).get();
		} catch (RejectedExecutionException e) {
			throw new IllegalStateException("Iceberg ID store is closed", e);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted while waiting for the compaction of Iceberg IDs", e);
		} catch (ExecutionException e) {
			Throwable cause = e.getCause();
			if (cause instanceof RuntimeException runtime) {
				throw runtime;
			}
			if (cause instanceof Error error) {
				throw error;
			}
			if (cause instanceof IOException io) {
				throw new UncheckedIOException("Compacting Iceberg IDs failed", io);
			}
			throw new IllegalStateException("Compacting Iceberg IDs failed", cause);
		}
	}
	/**
	 * Returns a writer of a data file sorted by ID, with small row groups and a Bloom filter for
	 * the URIs. Creates missing parent directories of local files.
	 */
	private static DataWriter<org.apache.iceberg.data.Record> newWriter(Table table, String path, long rows,
			double uriBytes) throws IOException {
		var appender = Parquet.write(table.io().newOutputFile(path)).forTable(table)
				.set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, Long.toString(ID_ROW_GROUP_SIZE))
				.set(TableProperties.PARQUET_BLOOM_FILTER_COLUMN_ENABLED_PREFIX + "value", "true")
				.set(TableProperties.PARQUET_BLOOM_FILTER_MAX_BYTES, Integer.toString(bloomFilterBytes(rows, uriBytes)))
				.writerVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
				.createWriterFunc(message -> GenericParquetWriter.create(ID_SCHEMA, message))
				.<org.apache.iceberg.data.Record>build();
		return new DataWriter<>(appender, FileFormat.PARQUET, path, SPEC, null, null, table.sortOrder());
	}

	/**
	 * Returns the size of the Bloom filter of a row group for a false positive rate of
	 * {@link #BLOOM_FILTER_FPP}. Without an expected number of
	 * values, Parquet gives each row group a filter of the maximum size, which is many times
	 * larger than the row group of an ID table. Row groups are cut at about
	 * {@link #ID_ROW_GROUP_SIZE} bytes of uncompressed rows, so the number of rows of a row
	 * group follows from the average length of the URIs.
	 *
	 * @param rows     the number of rows of the file
	 * @param uriBytes the average length of the URIs in UTF-8
	 */
	static int bloomFilterBytes(long rows, double uriBytes) {
		long rowsPerRowGroup = (long) Math.ceil(ID_ROW_GROUP_SIZE / (Long.BYTES + ROW_OVERHEAD_BYTES + Math.max(1, uriBytes)));
		long values = Math.max(1, Math.min(rows, rowsPerRowGroup));
		long bytes = BlockSplitBloomFilter.optimalNumOfBits(values, BLOOM_FILTER_FPP) / 8;
		// Parquet uses filters with a size that is a power of two
		long size = Long.highestOneBit(Math.max(BlockSplitBloomFilter.LOWER_BOUND_BYTES, bytes));
		if (size < bytes) {
			size <<= 1;
		}
		return (int) Math.min(size, TableProperties.PARQUET_BLOOM_FILTER_MAX_BYTES_DEFAULT);
	}

	/**
	 * Runs a commit of the table and deletes the metadata files that it removed from the
	 * metadata log, one after another in the calling thread. Iceberg would delete them after
	 * the commit with {@code write.metadata.delete-after-commit.enabled}, but in a pool of
	 * threads whose end it polls in steps of up to 10 ms, which take longer than a commit of
	 * the small ID tables. A metadata file that cannot be deleted is kept.
	 */
	private static void commitAndDeleteOldMetadata(Table table, Runnable commit) {
		TableOperations operations = ((HasTableOperations) table).operations();
		TableMetadata base = operations.current();
		commit.run();
		TableMetadata current = operations.current();
		if (base == null || current == null || base == current) {
			return;
		}
		Set<String> removed = new HashSet<>();
		base.previousFiles().forEach(entry -> removed.add(entry.file()));
		current.previousFiles().forEach(entry -> removed.remove(entry.file()));
		removed.remove(current.metadataFileLocation());
		for (String file : removed) {
			try {
				table.io().deleteFile(file);
			} catch (RuntimeException e) {
				log.debug("Unable to delete the old metadata file {}", file, e);
			}
		}
	}

	private static long snapshotId(Table table) {
		Snapshot snapshot = table.currentSnapshot();
		return snapshot == null ? NO_SNAPSHOT : snapshot.snapshotId();
	}

	private static Map<String, String> tableProperties() {
		Map<String, String> properties = new HashMap<>(METADATA_PROPERTIES);
		properties.put(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "false");
		properties.putAll(Map.of(TableProperties.DEFAULT_FILE_FORMAT, FileFormat.PARQUET.name(), TableProperties.FORMAT_VERSION, "2", TableProperties.PARQUET_COMPRESSION, "zstd"));
		return properties;
	}

	private static void enableManifestCaching(Table table) {
		Map<String, String> properties = new HashMap<>(table.io().properties());
		properties.put(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "true");
		table.io().initialize(properties);
	}

	private final class IdTable {
		final int index;
		final String name;
		final Table table;
		final Table compactionTable;
		// when the compaction thread last expired snapshots of the table
		long lastExpiry;
		// the table of the appends, which the flushing thread uses without the monitor
		final Table appendTable;

		final Cache<URI, Long> forward = CacheBuilder.newBuilder().maximumSize(ID_CACHE_SIZE).build();

		final Cache<Long, URI> reverse = CacheBuilder.newBuilder().maximumSize(ID_CACHE_SIZE).build();

		long nextId;
		boolean nextIdInitialized;
		// the snapshot that nextId was calculated for
		long nextIdSnapshot = NO_SNAPSHOT;
		// URIs that the last scan did not find, and the snapshot of that scan; the mappings of
		// a snapshot never change, so another scan of the same snapshot would not find them
		final Set<String> absent = new HashSet<>();
		long absentSnapshot = NO_SNAPSHOT;

		IdTable(int index, String name, Table table, Table compactionTable, Table appendTable) {
			this.index = index;
			this.name = name;
			this.table = table;
			this.compactionTable = compactionTable;
			this.appendTable = appendTable;
		}

		void refresh() {
			table.refresh();

			/*
			 * A different process may have appended ID mappings. We retain cached
			 * mappings but calculate the high-water mark again only if the table
			 * changed and new IDs must be assigned during the current put operation.
			 */
			if (snapshotId(table) != nextIdSnapshot) {
				nextIdInitialized = false;
			}
		}

		synchronized void ensureNextId() {
			if (nextIdInitialized) {
				return;
			}

			nextId = Math.max(nextId, maxId());
			nextIdSnapshot = snapshotId(table);
			nextIdInitialized = true;
		}

		/**
		 * Returns the largest ID of the table. It is the largest upper bound of the
		 * {@code id} column in the manifests, so that only the files without column
		 * metrics are read.
		 */
		long maxId() {
			long max = 0;
			try (CloseableIterable<FileScanTask> tasks = table.newScan().planWith(IN_CALLER).includeColumnStats().planFiles()) {
				for (FileScanTask task : tasks) {
					Map<Integer, ByteBuffer> upperBounds = task.file().upperBounds();
					ByteBuffer upper = upperBounds == null ? null : upperBounds.get(ID_FIELD);
					if (upper != null) {
						max = Math.max(max, Conversions.<Long>fromByteBuffer(Types.LongType.get(), upper));
					} else {
						final long[] fileMax = {max};
						scan(task, Expressions.alwaysTrue(), row -> fileMax[0] = Math.max(fileMax[0], (Long) row.get(0)));
						max = fileMax[0];
					}
				}
			} catch (IOException e) {
				throw new UncheckedIOException("Unable to read Iceberg ID table", e);
			}
			return max;
		}

		long id(URI uri) {
			Long cached = forward.getIfPresent(uri);
			if (cached != null) {
				return cached;
			}

			return resolveIds(List.of(uri), false).getOrDefault(uri, 0L);
		}

		Map<URI, Long> resolveIds(List<URI> uris) {
			return resolveIds(uris, true);
		}

		private Map<URI, Long> resolveIds(List<URI> uris, boolean refresh) {
			Map<URI, Long> result = new HashMap<>();
			Map<String, URI> missing = new HashMap<>();
			for (URI uri : uris) {
				Long cached = forward.getIfPresent(uri);
				if (cached == null) {
					missing.put(uri.toString(), uri);
				} else {
					result.put(uri, cached);
				}
			}

			if (!missing.isEmpty() && mirror != null) {
				fromMirror(() -> mirror.ids(index, missing.values())).forEach((uri, id) -> {
					missing.remove(uri.toString());
					result.put(uri, id);
					forward.put(uri, id);
					reverse.put(id, uri);
				});
			}

			if (!missing.isEmpty() && mirror != null) {
				if (refresh) {
					table.refresh();
					refresh = false;
				}
				if (catchUpMirror()) {
					// the copy has all mappings of the current snapshot, so the other URIs are not in the table
					fromMirror(() -> mirror.ids(index, missing.values())).forEach((uri, id) -> {
						result.put(uri, id);
						forward.put(uri, id);
						reverse.put(id, uri);
					});
					return result;
				}
			}

			if (!missing.isEmpty()) {
				if (refresh) {
					table.refresh();
				}
				long snapshot = snapshotId(table);
				if (snapshot != absentSnapshot) {
					absent.clear();
					absentSnapshot = snapshot;
				} else if (absent.containsAll(missing.keySet())) {
					return result;
				}
				Map<URI, Long> scanned = new HashMap<>();
				scan(Expressions.in("value", missing.keySet()), row -> {
					URI uri = missing.get(row.get(1).toString());
					if (uri == null) {
						return;
					}
					long found = (Long) row.get(0);
					Long previous = scanned.put(uri, found);
					if (previous != null && previous != found) {
						throw new IllegalStateException("Duplicate Iceberg URI mapping for " + uri);
					}
				});
				scanned.forEach((uri, found) -> {
					result.put(uri, found);
					forward.put(uri, found);
					reverse.put(found, uri);
				});
				toMirror(scanned);
				if (absent.size() + missing.size() > MAX_ABSENT_URIS) {
					absent.clear();
				}
				for (Map.Entry<String, URI> entry : missing.entrySet()) {
					if (!scanned.containsKey(entry.getValue())) {
						absent.add(entry.getKey());
					}
				}
			}

			return result;
		}

		Map<Long, URI> resolveUris(Set<Long> requestedIds) {
			Map<Long, URI> result = new HashMap<>();
			Set<Long> missing = new HashSet<>();
			for (long id : requestedIds) {
				URI cached = reverse.getIfPresent(id);
				if (cached == null) {
					missing.add(id);
				} else {
					result.put(id, cached);
				}
			}

			if (!missing.isEmpty() && mirror != null) {
				fromMirror(() -> mirror.uris(index, missing)).forEach((id, uri) -> {
					missing.remove(id);
					result.put(id, uri);
					reverse.put(id, uri);
					forward.put(uri, id);
				});
			}

			if (!missing.isEmpty()) {
				table.refresh();
				Map<URI, Long> scanned = new HashMap<>();
				scan(Expressions.in("id", missing), row -> {
					long id = (Long) row.get(0);
					if (!missing.contains(id)) {
						return;
					}
					URI found = URIs.createURI(row.get(1).toString());
					URI previous = result.put(id, found);
					if (previous != null && !previous.equals(found)) {
						throw new IllegalStateException("Duplicate Iceberg ID mapping for " + id);
					}
				});
				for (long id : missing) {
					if (!result.containsKey(id)) {
						throw new IllegalStateException("Unknown Iceberg URI ID: " + id);
					}
				}
				for (long id : missing) {
					URI uri = result.get(id);
					reverse.put(id, uri);
					forward.put(uri, id);
					scanned.put(uri, id);
				}
				toMirror(scanned);
			}

			return result;
		}

		/**
		 * Reads from the local copy; a failure is logged, and the tables are read instead.
		 */
		private <K, V> Map<K, V> fromMirror(java.util.function.Supplier<Map<K, V>> read) {
			try {
				return read.get();
			} catch (RuntimeException e) {
				log.warn("Reading the local copy of the Iceberg ID table {} failed", name, e);
				return Map.of();
			}
		}

		private void toMirror(Map<URI, Long> mappings) {
			toMirror(mappings, null);
		}

		/**
		 * Adds the mappings to the local copy, and records that it has all mappings of the given
		 * snapshot unless it is null.
		 */
		private void toMirror(Map<URI, Long> mappings, Long completeSnapshot) {
			if (mirror == null) {
				return;
			}
			try {
				mirror.put(index, mappings, completeSnapshot);
			} catch (RuntimeException e) {
				log.warn("Writing the local copy of the Iceberg ID table {} failed", name, e);
			}
		}

		/**
		 * Returns the snapshot of an own append if the local copy has all mappings of the table
		 * with those of the append, or null. That is the case if the copy had all mappings of the
		 * snapshot before the append, or of a snapshot before it that only compactions followed,
		 * as compactions do not change the mappings.
		 */
		private Long completeAfter(Snapshot committed) {
			if (mirror == null || committed == null) {
				return null;
			}
			try {
				Long complete = mirror.completeSnapshot(index);
				if (complete == null) {
					return null;
				}
				Long parent = committed.parentId();
				while ((parent == null ? NO_SNAPSHOT : parent) != complete) {
					Snapshot snapshot = parent == null ? null : appendTable.snapshot(parent);
					if (snapshot == null || !DataOperations.REPLACE.equals(snapshot.operation())) {
						return null;
					}
					parent = snapshot.parentId();
				}
				return committed.snapshotId();
			} catch (RuntimeException e) {
				log.warn("Reading the local copy of the Iceberg ID table {} failed", name, e);
				return null;
			}
		}

		/**
		 * Brings the local copy up to the current snapshot of the table: adds the mappings of
		 * the appends since the snapshot that the copy has all mappings of, or all mappings of
		 * the table if that snapshot is unknown or no longer an ancestor of the current one.
		 *
		 * @return true if the copy has all mappings of the current snapshot
		 */
		private boolean catchUpMirror() {
			try {
				long current = snapshotId(table);
				Long complete = mirror.completeSnapshot(index);
				if (complete != null && complete == current) {
					return true;
				}
				List<Snapshot> appends = complete == null ? null : appendsSince(complete);
				if (appends == null) {
					copyTable(current);
				} else {
					for (Snapshot append : appends) {
						Map<URI, Long> mappings = new HashMap<>();
						for (DataFile file : append.addedDataFiles(table.io())) {
							readFile(file.location(), row -> mappings.put(URIs.createURI(row.get(1).toString()), (Long) row.get(0)));
						}
						mirror.put(index, mappings);
					}
					mirror.put(index, Map.of(), current);
				}
				return true;
			} catch (IOException | RuntimeException e) {
				log.warn("Updating the local copy of the Iceberg ID table {} failed; the table is read instead", name, e);
				return false;
			}
		}

		/**
		 * Returns the appends after the given snapshot up to the current one, oldest first, or
		 * null if the snapshot is not an ancestor of the current one, or if a snapshot between
		 * them changed the table in another way than by an append or a compaction.
		 */
		private List<Snapshot> appendsSince(long complete) {
			List<Snapshot> appends = new ArrayList<>();
			Snapshot snapshot = table.currentSnapshot();
			while (snapshot != null && snapshot.snapshotId() != complete) {
				if (DataOperations.APPEND.equals(snapshot.operation())) {
					appends.add(snapshot);
				} else if (!DataOperations.REPLACE.equals(snapshot.operation())) {
					return null;
				}
				Long parent = snapshot.parentId();
				if (parent == null) {
					return complete == NO_SNAPSHOT ? reversed(appends) : null;
				}
				snapshot = table.snapshot(parent);
			}
			return snapshot == null ? null : reversed(appends);
		}

		private static List<Snapshot> reversed(List<Snapshot> snapshots) {
			java.util.Collections.reverse(snapshots);
			return snapshots;
		}

		/**
		 * Copies all mappings of the given snapshot into the local copy.
		 */
		private void copyTable(long snapshot) throws IOException {
			long start = System.nanoTime();
			long[] count = {0};
			if (snapshot != NO_SNAPSHOT) {
				Map<URI, Long> mappings = new HashMap<>();
				try (CloseableIterable<FileScanTask> tasks = table.newScan().useSnapshot(snapshot).planWith(IN_CALLER).planFiles()) {
					for (FileScanTask task : tasks) {
						scan(task, Expressions.alwaysTrue(), row -> {
							mappings.put(URIs.createURI(row.get(1).toString()), (Long) row.get(0));
							if (mappings.size() == MIRROR_COPY_BATCH) {
								mirror.put(index, mappings);
								count[0] += mappings.size();
								mappings.clear();
							}
						});
					}
				}
				mirror.put(index, mappings);
				count[0] += mappings.size();
			}
			mirror.put(index, Map.of(), snapshot);
			log.info("Copied {} mappings of the Iceberg ID table {} at {} into the local copy in {} ms", count[0], name, root,
					TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
		}

		/**
		 * Reads all rows of a data file of the table.
		 */
		private void readFile(String location, java.util.function.Consumer<org.apache.iceberg.data.Record> consumer) throws IOException {
			dataFileReads.incrementAndGet();
			try (CloseableIterable<org.apache.iceberg.data.Record> rows = Parquet.read(table.io().newInputFile(location))
					.project(ID_SCHEMA).createReaderFunc(schema -> GenericParquetReaders.buildReader(ID_SCHEMA, schema)).build()) {
				for (org.apache.iceberg.data.Record row : rows) {
					consumer.accept(row);
				}
			}
		}

		void scan(Expression filter, java.util.function.Consumer<org.apache.iceberg.data.Record> consumer) {
			try (CloseableIterable<FileScanTask> tasks = table.newScan().planWith(IN_CALLER).filter(filter).planFiles()) {
				for (FileScanTask task : tasks) {
					scan(task, filter, consumer);
				}
			} catch (IOException e) {
				throw new UncheckedIOException("Unable to read Iceberg ID table", e);
			}
		}

		private void scan(FileScanTask task, Expression filter, java.util.function.Consumer<org.apache.iceberg.data.Record> consumer) throws IOException {
			dataFileReads.incrementAndGet();
			if (!task.deletes().isEmpty()) {
				throw new IllegalStateException("Iceberg delete files are not supported by KvinIceberg ID reads");
			}

			try (CloseableIterable<org.apache.iceberg.data.Record> rows = Parquet.read(table.io().newInputFile(task.file().location())).split(task.start(), task.length()).project(ID_SCHEMA).filter(filter).createReaderFunc(schema -> GenericParquetReaders.buildReader(ID_SCHEMA, schema)).build()) {
				for (org.apache.iceberg.data.Record row : rows) {
					consumer.accept(row);
				}
			}
		}

		/**
		 * Writes and commits a data file with the mappings, and copies them into the caches and
		 * the local copy. Runs without the monitor, so it uses only the table of the appends.
		 *
		 * @return the snapshot of the commit, or null if there are no mappings
		 */
		Snapshot append(Map<URI, Long> mappings) throws IOException {
			if (mappings.isEmpty()) {
				return null;
			}

			String path = root.resolve("iceberg-ids/data/" + UUID.randomUUID() + ".parquet");
			double uriBytes = mappings.keySet().stream()
					.mapToInt(uri -> uri.toString().getBytes(StandardCharsets.UTF_8).length).average().orElse(0);
			DataWriter<org.apache.iceberg.data.Record> writer = newWriter(appendTable, path, mappings.size(), uriBytes);
			try (writer) {
				// sorted by ID, so that compaction merges the file without sorting it
				List<Map.Entry<URI, Long>> sorted = new ArrayList<>(mappings.entrySet());
				sorted.sort(Map.Entry.comparingByValue());
				for (Map.Entry<URI, Long> entry : sorted) {
					GenericRecord row = GenericRecord.create(ID_SCHEMA);
					row.set(0, entry.getValue());
					row.set(1, entry.getKey().toString());
					writer.write(row);
				}
			}

			Snapshot committed = commitIdAppend(writer.toDataFile());
			scheduleCompaction();

			// only committed mappings are copied
			toMirror(mappings, completeAfter(committed));
			for (Map.Entry<URI, Long> entry : mappings.entrySet()) {
				forward.put(entry.getKey(), entry.getValue());
				reverse.put(entry.getValue(), entry.getKey());
			}
			return committed;
		}

		/**
		 * Records that the mappings are committed with the given snapshot. Requires the monitor.
		 */
		void committed(Map<URI, Long> mappings, Snapshot snapshot) {
			if (snapshot == null) {
				return;
			}
			for (long id : mappings.values()) {
				nextId = Math.max(nextId, id);
			}
			// other processes append only under the allocation lock, and a concurrent
			// compaction does not change the largest ID
			if (nextIdInitialized) {
				nextIdSnapshot = snapshot.snapshotId();
			}
		}

		/**
		 * Returns the number of snapshots of the table, for the compaction thread.
		 */
		int snapshotCount() {
			compactionTable.refresh();
			int count = 0;
			for (Snapshot ignored : compactionTable.snapshots()) {
				count++;
			}
			return count;
		}

		/**
		 * Merges the files of the lowest tier that has at least {@code kvin.compaction.min-files}
		 * files, until no tier has enough files.
		 */
		void compactTiers() throws IOException {
			while (!closed && compactTier()) {
				// a merge creates a file of a higher tier, which may complete that tier
			}
		}

		/**
		 * Merges the files of the lowest tier that has enough files into one file sorted by ID.
		 *
		 * @return whether files were merged
		 */
		private boolean compactTier() throws IOException {
			Table table = compactionTable;
			String path = null;
			try {
				table.refresh();
				Snapshot snapshot = table.currentSnapshot();
				if (snapshot == null) {
					return false;
				}
				int fanIn = PropertyUtil.propertyAsInt(table.properties(), COMPACTION_MIN_FILES, DEFAULT_COMPACTION_MIN_FILES);
				if (fanIn < 2) {
					throw new IllegalArgumentException("Compacting Iceberg IDs requires kvin.compaction.min-files >= 2");
				}
				TreeMap<Integer, List<DataFile>> tiers = new TreeMap<>();
				try (CloseableIterable<FileScanTask> tasks = table.newScan().planWith(IN_CALLER).useSnapshot(snapshot.snapshotId()).planFiles()) {
					for (FileScanTask task : tasks) {
						if (!task.deletes().isEmpty()) {
							throw new IllegalStateException("Iceberg delete files are not supported by KvinIceberg ID tables");
						}
						List<DataFile> tier = tiers.computeIfAbsent(IcebergRecordStore.tier(task.file().recordCount(), fanIn),
								key -> new ArrayList<>());
						if (tier.size() < Math.max(fanIn, COMPACTION_MAX_INPUT_FILES)) {
							tier.add(task.file().copy());
						}
					}
				}
				List<DataFile> inputs = tiers.values().stream().filter(files -> files.size() >= fanIn).findFirst().orElse(null);
				if (inputs == null) {
					return false;
				}
				path = root.resolve("iceberg-ids/data/" + UUID.randomUUID() + ".parquet");
				DataFile merged = merge(table, inputs, path);
				/*
				 * Appends of this JVM commit under the same lock, so that neither has to retry a
				 * commit after waiting. Appends of other processes are safe; a concurrent
				 * compaction of the same files conflicts.
				 */
				synchronized (coordinator.commits) {
					table.refresh();
					commitAndDeleteOldMetadata(table, () -> table.newRewrite().scanManifestsWith(IN_CALLER)
							.writeManifestsWith(IN_CALLER, 1).validateFromSnapshot(snapshot.snapshotId())
							.rewriteFiles(new LinkedHashSet<>(inputs), Set.of(merged)).commit());
				}
				log.debug("Merged {} files of the Iceberg ID table {}", inputs.size(), name);
				return true;
			} catch (CommitStateUnknownException e) {
				log.error("Commit state of the compaction of the Iceberg ID table {} is unknown; its file is kept", name, e);
				throw e;
			} catch (ValidationException e) {
				// another store merged or removed the files in the meantime
				log.info("Skipped a compaction of the Iceberg ID table {}, as its files changed: {}", name, e.getMessage());
				table.io().deleteFile(path);
				return false;
			} catch (IOException | RuntimeException e) {
				if (path != null) {
					try {
						table.io().deleteFile(path);
					} catch (RuntimeException deleteFailure) {
						e.addSuppressed(deleteFailure);
					}
				}
				throw e;
			}
		}

		/**
		 * Writes the rows of the files to one file, ordered by ID. Files that are sorted by ID
		 * are read while they are merged; other files, written before files were sorted, are
		 * read and sorted one at a time.
		 */
		private DataFile merge(Table table, List<DataFile> files, String path) throws IOException {
			record Cursor(Iterator<org.apache.iceberg.data.Record> rows, org.apache.iceberg.data.Record row) {
			}
			PriorityQueue<Cursor> queue = new PriorityQueue<>(Comparator.comparingLong(cursor -> (Long) cursor.row().get(0)));
			List<CloseableIterable<org.apache.iceberg.data.Record>> readers = new ArrayList<>();
			try {
				for (DataFile file : files) {
					CloseableIterable<org.apache.iceberg.data.Record> rows = Parquet.read(table.io().newInputFile(file.location()))
							.project(ID_SCHEMA).createReaderFunc(schema -> GenericParquetReaders.buildReader(ID_SCHEMA, schema)).build();
					readers.add(rows);
					Iterator<org.apache.iceberg.data.Record> iterator;
					SortOrder order = file.sortOrderId() == null ? null : table.sortOrders().get(file.sortOrderId());
					if (order != null && order.sameOrder(ID_SORT_ORDER)) {
						iterator = rows.iterator();
					} else {
						List<org.apache.iceberg.data.Record> sorted = new ArrayList<>();
						rows.forEach(row -> sorted.add(row.copy()));
						sorted.sort(Comparator.comparingLong(row -> (Long) row.get(0)));
						iterator = sorted.iterator();
					}
					if (iterator.hasNext()) {
						queue.add(new Cursor(iterator, iterator.next()));
					}
				}
				long rows = files.stream().mapToLong(DataFile::recordCount).sum();
				// the first URI of each file estimates the length of all
				double uriBytes = queue.stream()
						.mapToInt(cursor -> cursor.row().get(1).toString().getBytes(StandardCharsets.UTF_8).length)
						.average().orElse(0);
				DataWriter<org.apache.iceberg.data.Record> writer = newWriter(table, path, rows, uriBytes);
				try (writer) {
					org.apache.iceberg.data.Record last = null;
					while (!queue.isEmpty()) {
						Cursor cursor = queue.poll();
						org.apache.iceberg.data.Record row = cursor.row();
						if (last != null && last.get(0).equals(row.get(0))) {
							if (!last.get(1).equals(row.get(1))) {
								throw new IllegalStateException("Duplicate Iceberg ID mapping for " + row.get(0) + " in " + name);
							}
							// the same mapping in several files
						} else {
							writer.write(row);
							last = row;
						}
						if (cursor.rows().hasNext()) {
							queue.add(new Cursor(cursor.rows(), cursor.rows().next()));
						}
					}
				}
				return writer.toDataFile();
			} finally {
				for (CloseableIterable<org.apache.iceberg.data.Record> reader : readers) {
					reader.close();
				}
			}
		}

		/**
		 * Commits the file and returns the snapshot of the commit.
		 */
		private Snapshot commitIdAppend(DataFile file) {
			for (int attempt = 1; attempt <= MAX_COMMIT_RETRIES; attempt++) {
				try {
					synchronized (coordinator.commits) {
						appendTable.refresh();
						commitAndDeleteOldMetadata(appendTable, () -> appendTable.newAppend().scanManifestsWith(IN_CALLER)
								.writeManifestsWith(IN_CALLER, 1).appendFile(file).commit());
						return appendTable.currentSnapshot();
					}
				} catch (CommitFailedException e) {
					if (attempt == MAX_COMMIT_RETRIES) {
						throw e;
					}

					log.warn("Iceberg ID append conflicted; retrying ({}/{})", attempt, MAX_COMMIT_RETRIES);
				}
			}
			throw new IllegalStateException("No commit attempt for Iceberg ID table " + name);
		}
	}

}
