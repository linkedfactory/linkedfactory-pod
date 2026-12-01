package io.github.linkedfactory.core.kvin.tiered;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinException;
import io.github.linkedfactory.core.kvin.KvinListener;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.records.KvinRecord;
import io.github.linkedfactory.core.kvin.iceberg.KvinIceberg;
import io.github.linkedfactory.core.kvin.iceberg.KvinIcebergOptions;
import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.util.AggregatingIterator;
import net.enilink.commons.iterator.IExtendedIterator;
import net.enilink.commons.iterator.NiceIterator;
import net.enilink.commons.iterator.WrappedIterator;
import net.enilink.komma.core.URI;
import org.apache.commons.io.FileUtils;
import org.eclipse.rdf4j.common.concurrent.locks.Lock;
import org.eclipse.rdf4j.common.concurrent.locks.ReadPrefReadWriteLockManager;
import org.eclipse.rdf4j.common.concurrent.locks.ReadWriteLockManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class KvinTiered implements Kvin {
	static final Logger log = LoggerFactory.getLogger(KvinTiered.class);
	// starts the cyclic archivals of all stores; a daemon thread, as it is never shut down
	private static final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1, task -> {
		Thread thread = new Thread(task, "kvin-tiered-scheduler");
		thread.setDaemon(true);
		return thread;
	});
	protected List<KvinListener> listeners = new ArrayList<>();
	protected File path;
	protected Duration archiveInterval;
	// hot store directories: hot-<n>, newer stores have larger numbers
	// the local copy of the URI-IDs of the archive, if the archive options name no other directory
	static final String ID_CACHE_DIRECTORY = "id-cache";
	static final Pattern HOT_STORE_DIRECTORY = Pattern.compile("hot-(\\d+)");
	// hot store directories of earlier versions, kept until they are archived
	static final String LEGACY_HOT_STORE = "current", LEGACY_HOT_STORE_ARCHIVE = "current-archive";
	// the directories of the hot store and of the hot store that is archived
	protected volatile File hotStorePath, hotStoreArchivePath;
	// the number of the next hot store directory
	private long nextHotStoreNr;
	// location of the Iceberg archive, a path or a URI
	protected String archiveLocation;
	protected final HotStore.Factory hotStoreFactory;
	protected volatile HotStore hotStore, hotStoreArchive;
	protected Kvin archiveStore;
	// the URI-ID mappings of the archive, or null if it has none
	protected IdStore sharedIds;
	// the size in bytes at which the hot store is archived, 0 for no limit
	protected final long maxHotStoreSize;
	/**
	 * The most threads that archive a hot store: two less than the processors, so that writes
	 * and compactions keep processors, but at most four.
	 */
	static final int ARCHIVE_THREADS = Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors() - 2));
	// the bytes of a hot store per archival thread
	static final long ARCHIVE_PART_BYTES = 16L * 1024 * 1024;
	// time after a failed archival before a full hot store starts the next one
	long archivalRetryDelayNanos = TimeUnit.MINUTES.toNanos(1);

	// held by each archival run, so that runs do not overlap
	private final ReentrantLock archivalLock = new ReentrantLock();
	// signalled when an archival run ends, to resume stalled writes
	private final Object archivalEnded = new Object();
	// runs the archivals that full hot stores request
	private final ExecutorService archiver = Executors.newSingleThreadExecutor(task -> {
		Thread thread = new Thread(task, "kvin-tiered-archival");
		thread.setDaemon(true);
		return thread;
	});
	private final AtomicBoolean archivalRequested = new AtomicBoolean();
	private volatile long lastFailedArchival;
	private volatile boolean closed;
	private ScheduledFuture<?> cyclicArchival;

	ReadWriteLockManager lockManager = new ReadPrefReadWriteLockManager(true, 5000);

	public KvinTiered(File path) throws IOException {
		this(path, null, (Duration) null);
	}

	public KvinTiered(File path, Duration archiveInterval, Duration retentionPeriod) throws IOException {
		this(path, archiveInterval, KvinIcebergOptions.builder(new File(path, "archive").toString())
				.retentionPeriod(retentionPeriod).build());
	}

	/**
	 * Creates a store whose Iceberg archive uses the given settings. The location of the
	 * settings is the location of the archive: by default the directory {@code archive} in
	 * {@code path}, but it may also be another directory or a remote location such as
	 * {@code s3a://bucket/archive}. The cleanup interval is ignored: the archive is cleaned
	 * up after each archival run.
	 */
	public KvinTiered(File path, Duration archiveInterval, KvinIcebergOptions archiveOptions) throws IOException {
		this(path, archiveInterval, archiveOptions, HotStore.LEVELDB);
	}

	/**
	 * Creates a store whose Iceberg archive uses the given settings, and whose hot stores
	 * the factory opens, see {@link HotStore#LEVELDB} and {@link HotStore#MEMTABLE}. The hot
	 * stores are the directories {@code hot-<n>} in {@code path}; directories {@code current}
	 * and {@code current-archive} of earlier versions are used until they are archived. The
	 * same factory must be used each time the store is opened.
	 */
	public KvinTiered(File path, Duration archiveInterval, KvinIcebergOptions archiveOptions,
	                       HotStore.Factory hotStoreFactory) throws IOException {
		this(path, archiveInterval, archiveOptions, hotStoreFactory, 0);
	}

	/**
	 * Creates a store that also archives its hot store when it reaches the given size in
	 * bytes, see {@link HotStore#sizeInBytes()}; 0 for no limit. While the values of a full
	 * hot store are archived, new values go to an empty hot store. If that store also
	 * reaches the size before the archival ends, writes wait for the end of the archival, so
	 * the hot stores hold at most about twice the size.
	 */
	public KvinTiered(File path, Duration archiveInterval, KvinIcebergOptions archiveOptions,
	                       HotStore.Factory hotStoreFactory, long maxHotStoreSize) throws IOException {
		if (maxHotStoreSize < 0) {
			throw new IllegalArgumentException("The maximum hot store size must not be negative: " + maxHotStoreSize);
		}
		this.path = path;
		this.hotStoreFactory = hotStoreFactory;
		this.maxHotStoreSize = maxHotStoreSize;
		this.archiveInterval = archiveInterval;
		this.archiveLocation = archiveOptions.location();
		try {
			KvinIcebergOptions.Builder options = archiveOptions.toBuilder().cleanUpInterval(null);
			if (archiveOptions.idCacheDirectory() == null) {
				// the hot stores create and read their URI-IDs in the archive
				options.idCacheDirectory(new File(path, ID_CACHE_DIRECTORY).toPath());
			}
			archiveStore = createArchiveStore(options.build());
		} catch (RuntimeException e) {
			archiver.shutdown();
			throw e;
		}
		// the hot stores may use the URI-IDs of the archive, so that their values have the same IDs
		sharedIds = archiveStore instanceof KvinIceberg iceberg ? iceberg.getIdStore() : null;
		try {
			openHotStores();
		} catch (IOException | RuntimeException e) {
			try {
				archiveStore.close();
			} finally {
				archiver.shutdown();
			}
			throw e;
		}
		scheduleCyclicArchival();
	}

	/**
	 * Opens the newest hot store directory as hot store, and an older one as the hot store
	 * that is archived next. Creates the first hot store directory if there is none.
	 */
	private void openHotStores() throws IOException {
		Files.createDirectories(path.toPath());
		SortedMap<Long, File> directories = new TreeMap<>();
		File[] files = path.listFiles(File::isDirectory);
		for (File file : files == null ? new File[0] : files) {
			Matcher matcher = HOT_STORE_DIRECTORY.matcher(file.getName());
			if (matcher.matches()) {
				directories.put(Long.parseLong(matcher.group(1)), file);
			} else if (file.getName().equals(LEGACY_HOT_STORE_ARCHIVE)) {
				directories.put(-2L, file);
			} else if (file.getName().equals(LEGACY_HOT_STORE)) {
				directories.put(-1L, file);
			}
		}
		if (directories.size() > 2) {
			throw new IOException("Expected at most two hot stores, the one for new values and the one that is "
					+ "archived, but found " + directories.values() + " in " + path);
		}
		nextHotStoreNr = directories.isEmpty() ? 1 : Math.max(directories.lastKey(), 0) + 1;
		if (directories.isEmpty()) {
			directories.put(nextHotStoreNr, new File(path, "hot-" + nextHotStoreNr++));
		}
		hotStorePath = directories.get(directories.lastKey());
		Files.createDirectories(hotStorePath.toPath());
		hotStore = hotStoreFactory.open(hotStorePath, sharedIds);
		if (directories.size() == 2) {
			try {
				hotStoreArchivePath = directories.get(directories.firstKey());
				hotStoreArchive = hotStoreFactory.open(hotStoreArchivePath, sharedIds);
			} catch (IOException | RuntimeException e) {
				hotStore.close();
				throw e;
			}
		}
	}

	/**
	 * Creates the store that receives the archived values. Called from the constructor,
	 * so overriding methods must not use instance fields of the subclass.
	 */
	protected Kvin createArchiveStore(KvinIcebergOptions archiveOptions) {
		return new KvinIceberg(archiveOptions);
	}

	Lock writeLock() {
		try {
			return lockManager.getWriteLock();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new KvinException("Interrupted while waiting for lock", e);
		}
	}

	Lock readLock() {
		try {
			return lockManager.getReadLock();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new KvinException("Interrupted while waiting for lock", e);
		}
	}

	/**
	 * Archives the values of the hot store: starts a new hot store, copies the values of the
	 * previous one into the archive store, and then removes it. Waits for a running archival
	 * first. Does nothing after the store is closed.
	 */
	public void runArchival() {
		archivalLock.lock();
		try {
			if (closed) {
				return;
			}
			if (archive()) {
				lastFailedArchival = 0;
			} else {
				lastFailedArchival = Math.max(System.nanoTime(), 1);
			}
		} finally {
			archivalLock.unlock();
			synchronized (archivalEnded) {
				archivalEnded.notifyAll();
			}
		}
	}

	/**
	 * Runs one archival.
	 *
	 * @return true if the values of the previous hot store were archived and the store removed
	 */
	private boolean archive() {
		log.debug("Run archival");
		boolean archived = false;
		// the hot store archive might exist if a previous archival was interrupted
		if (this.hotStoreArchive == null) {
			try {
				createNewHotDataStore();
			} catch (IOException | RuntimeException e) {
				log.error("Creating a new hot store failed", e);
				return false;
			}
		}

		try {
			HotStore archivedStore = hotStoreArchive;
			File archivedPath = hotStoreArchivePath;
			archive(archivedStore);
			// no reader uses the store after the write lock is acquired, so it is closed afterwards
			Lock writeLock = writeLock();
			try {
				this.hotStoreArchive = null;
				this.hotStoreArchivePath = null;
			} finally {
				writeLock.release();
			}
			try {
				archivedStore.close();
				FileUtils.deleteDirectory(archivedPath);
				archived = true;
			} catch (IOException e) {
				log.error("Deleting hot store archive failed", e);
			}
		} catch (Exception e) {
			log.error("Archiving data to archive store failed", e);
		}

		if (archiveStore instanceof KvinIceberg icebergStore) {
			// after the hot store archive is removed, so that a failure does not archive values twice
			try {
				icebergStore.cleanUp();
			} catch (Exception e) {
				log.error("Cleaning up archive store failed", e);
			}
		}
		return archived;
	}

	/**
	 * True while an archival runs, for tests.
	 */
	boolean isArchivalRunning() {
		return archivalLock.isLocked();
	}

	private boolean isFull(HotStore store) {
		return maxHotStoreSize > 0 && store.sizeInBytes() >= maxHotStoreSize;
	}

	/**
	 * Starts an archival in the background unless one is already requested, or an archival
	 * failed less than the retry delay ago.
	 */
	private void requestArchival() {
		long failed = lastFailedArchival;
		if (closed || failed != 0 && System.nanoTime() - failed < archivalRetryDelayNanos) {
			return;
		}
		if (archivalRequested.compareAndSet(false, true)) {
			try {
				archiver.execute(() -> {
					archivalRequested.set(false);
					runArchival();
				});
			} catch (RejectedExecutionException e) {
				// the store is closing
				archivalRequested.set(false);
			}
		}
	}

	/**
	 * Waits while the hot store is full and the previous hot store is still archived, as the
	 * full hot store can only be archived after that.
	 */
	private void awaitHotStoreCapacity() {
		if (maxHotStoreSize == 0) {
			return;
		}
		synchronized (archivalEnded) {
			boolean logged = false;
			while (!closed && archivalLock.isLocked() && hotStoreArchive != null && isFull(hotStore)) {
				if (!logged) {
					log.warn("Hot store is full, writes wait until the running archival ends");
					logged = true;
				}
				try {
					// also checks the condition again if the notification is missed
					archivalEnded.wait(100);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					throw new KvinException("Interrupted while waiting for the archival", e);
				}
			}
		}
	}

	/**
	 * Copies all values of the hot store into the archive store. An Iceberg archive fetches
	 * the values one series at a time in the order of its IDs, so that it writes sorted data
	 * files without sorting the values in memory.
	 */
	private void archive(HotStore store) {
		if (archiveStore instanceof KvinIceberg icebergStore) {
			int parts = archiveParts(store.sizeInBytes());
			// a hot store with the IDs of the archive hands over its records without URIs
			List<IExtendedIterator<KvinRecord>> records = store.sharedIdStore() != null
					&& store.sharedIdStore() == icebergStore.getIdStore() ? store.fetchAllRecords(parts) : null;
			if (records != null) {
				try {
					icebergStore.appendRecords(records.stream().<Iterable<KvinRecord>>map(part -> () -> part).toList());
				} finally {
					records.forEach(IExtendedIterator::close);
				}
				return;
			}
			try (IExtendedIterator<KvinTuple> series = store.fetchLatest()) {
				icebergStore.appendSeries(store, series, parts);
			}
		} else {
			try (IExtendedIterator<KvinTuple> tuples = store.fetchAll()) {
				archiveStore.put(tuples);
			}
		}
	}

	/**
	 * Returns the number of threads that archive a hot store of the given size: one per
	 * {@link #ARCHIVE_PART_BYTES}, so that small hot stores are archived to few files, but at
	 * most {@link #ARCHIVE_THREADS}.
	 */
	static int archiveParts(long hotStoreBytes) {
		return (int) Math.max(1, Math.min(ARCHIVE_THREADS, hotStoreBytes / ARCHIVE_PART_BYTES));
	}

	private void scheduleCyclicArchival() {
		if (this.archiveInterval != null) {
			cyclicArchival = scheduler.scheduleWithFixedDelay(this::runArchival, 0, archiveInterval.toMillis(),
					TimeUnit.MILLISECONDS);
		}
	}

	@Override
	public boolean addListener(KvinListener listener) {
		listeners.add(listener);
		return hotStore.addListener(listener);
	}

	@Override
	public boolean removeListener(KvinListener listener) {
		listeners.remove(listener);
		return hotStore.removeListener(listener);
	}

	@Override
	public void put(KvinTuple... tuples) {
		this.put(Arrays.asList(tuples));
	}

	/**
	 * Stores the tuples in the hot store. If the hot store has a maximum size, a full hot
	 * store starts an archival, and writes wait while the hot store is full and the previous
	 * one is still archived.
	 */
	@Override
	public void put(Iterable<KvinTuple> tuples) {
		awaitHotStoreCapacity();
		Lock readLock = readLock();
		boolean full;
		try {
			hotStore.put(tuples);
			full = isFull(hotStore);
		} finally {
			readLock.release();
		}
		if (full) {
			requestArchival();
		}
	}

	/**
	 * Starts a new hot store for new values, and keeps the previous one as the hot store that
	 * is archived. The new store is opened before the write lock is acquired, so writes wait
	 * only for the swap of the stores.
	 *
	 * @throws IllegalStateException if the previous hot store is not archived yet
	 */
	public void createNewHotDataStore() throws IOException {
		if (hotStoreArchive != null) {
			throw new IllegalStateException("The previous hot store is not archived yet: " + hotStoreArchivePath);
		}
		File newPath = new File(path, "hot-" + nextHotStoreNr++);
		HotStore newStore;
		try {
			Files.createDirectories(newPath.toPath());
			newStore = hotStoreFactory.open(newPath, sharedIds);
		} catch (IOException | RuntimeException e) {
			FileUtils.deleteQuietly(newPath);
			throw e;
		}
		Lock writeLock = writeLock();
		try {
			for (KvinListener listener : listeners) {
				// register listeners on new hot store
				newStore.addListener(listener);
			}
			hotStoreArchive = hotStore;
			hotStoreArchivePath = hotStorePath;
			hotStore = newStore;
			hotStorePath = newPath;
		} finally {
			writeLock.release();
		}
	}

	@Override
	public IExtendedIterator<KvinTuple> fetch(URI item, URI property, URI context, long limit) {
		return fetch(item, property, context, KvinTuple.TIME_MAX_VALUE, 0, limit, 0, null);
	}

	@Override
	public IExtendedIterator<KvinTuple> fetch(List<URI> items, List<URI> properties, URI context, long end, long begin, long limit, long interval, String op) {
		IExtendedIterator<KvinTuple> internalResult = fetchInternal(items, properties, context, end, begin, op == null ? limit : 0L);
		if (op != null) {
			internalResult = new AggregatingIterator<>(internalResult, interval, op.trim().toLowerCase(), limit) {
				@Override
				protected KvinTuple createElement(URI item, URI property, URI context, long time, int seqNr, Object value) {
					return new KvinTuple(context, item, property, time, seqNr, value);
				}
			};
		}
		return internalResult;
	}

	@Override
	public IExtendedIterator<KvinTuple> fetch(URI item, URI property, URI context, long end, long begin, long limit, long interval, String op) {
		var properties = property == null ? Collections.<URI>emptyList() : List.of(property);
		return fetch(List.of(item),	properties, context, end, begin, limit, interval, op);
	}

	/**
	 * Fetches the values of the hot stores and the archive and merges them into one sequence
	 * per series of item and property, newest first. Of values with the same time and sequence
	 * number in several stores, the value of the newest store is returned: of the hot store,
	 * then of the hot store that is archived, then of the archive.
	 * <p>
	 * The merge requires that all stores return the series in the same order. If the hot
	 * stores use the IDs of the archive, the series are ordered by the IDs of item and
	 * property, like in the archive. Otherwise, the stores return the series in different
	 * orders, and values of a series that is split between the stores may be returned in
	 * several parts.
	 */
	protected IExtendedIterator<KvinTuple> fetchInternal(List<URI> items, List<URI> properties, URI context, long end, long begin, long limit) {
		Lock readLock = readLock();
		try {
			List<Kvin> stores = new ArrayList<>();
			stores.add(hotStore);
			if (hotStoreArchive != null) {
				stores.add(hotStoreArchive);
			}
			stores.add(archiveStore);
			boolean sharedOrder = sharedIds != null && hotStore.sharedIdStore() == sharedIds
					&& (hotStoreArchive == null || hotStoreArchive.sharedIdStore() == sharedIds);
			if (!sharedOrder) {
				return merge(stores, items, properties, context, end, begin, limit, LEGACY_ORDER, readLock);
			}

			Map<URI, Long> itemIds = sharedIds.getIds(items, IdKind.ITEM, false);
			// the stores have no values of items without IDs
			List<URI> sortedItems = items.stream().distinct().filter(itemIds::containsKey)
					.sorted(Comparator.comparingLong(itemIds::get)).toList();
			Map<URI, Long> propertyIds = new HashMap<>(sharedIds.getIds(properties, IdKind.PROPERTY, false));
			List<URI> sortedProperties = properties.stream().distinct().filter(propertyIds::containsKey)
					.sorted(Comparator.comparingLong(propertyIds::get)).toList();
			if (sortedItems.isEmpty() || !properties.isEmpty() && sortedProperties.isEmpty()) {
				readLock.release();
				return NiceIterator.emptyIterator();
			}
			Comparator<KvinTuple> order = Comparator.<KvinTuple>comparingLong(t -> itemIds.get(t.item))
					.thenComparingLong(t -> propertyIds.computeIfAbsent(t.property,
							p -> sharedIds.getId(p, IdKind.PROPERTY, false)))
					.thenComparing(SERIES_ORDER);
			return merge(stores, sortedItems, sortedProperties, context, end, begin, limit, order, readLock);
		} catch (RuntimeException e) {
			readLock.release();
			throw e;
		}
	}

	/**
	 * The order of the values of one series: by descending time, nanoseconds, and sequence number.
	 */
	static final Comparator<KvinTuple> SERIES_ORDER = (a, b) -> {
		int diff = KvinTuple.compareTime(b, a);
		return diff != 0 ? diff : Integer.compare(b.seqNr, a.seqNr);
	};

	/**
	 * The order of hot stores without the IDs of the archive.
	 */
	static final Comparator<KvinTuple> LEGACY_ORDER = (a, b) -> {
		int diff = a.property.equals(b.property) ? 0 : a.toString().compareTo(b.toString());
		return diff != 0 ? diff : SERIES_ORDER.compare(a, b);
	};

	/**
	 * Merges the values that the stores return in the given order. Releases the read lock
	 * when the result is closed or exhausted.
	 */
	private IExtendedIterator<KvinTuple> merge(List<Kvin> stores, List<URI> items, List<URI> properties,
	                                           URI context, long end, long begin, long limit,
	                                           Comparator<KvinTuple> order, Lock readLock) {
		// the next value of a store; of equal values, the one of the newest store comes first
		record Head(KvinTuple tuple, IExtendedIterator<KvinTuple> rest, int store) {
		}
		return new NiceIterator<>() {
			final PriorityQueue<Head> nextTuples = new PriorityQueue<>(
					Comparator.comparing(Head::tuple, order).thenComparingInt(Head::store));
			long propertyValueCount;
			KvinTuple prevTuple, nextTuple;
			boolean initialized, closed;

			@Override
			public boolean hasNext() {
				if (nextTuple != null) {
					return true;
				}
				if (closed) {
					return false;
				}
				if (!initialized) {
					initialized = true;
					for (int i = 0; i < stores.size(); i++) {
						IExtendedIterator<KvinTuple> storeTuples = stores.get(i).fetch(items, properties, context, end,
								begin, limit, 0L, null);
						if (storeTuples.hasNext()) {
							nextTuples.add(new Head(storeTuples.next(), storeTuples, i));
						} else {
							storeTuples.close();
						}
					}
				}

				while (nextTuple == null && !nextTuples.isEmpty()) {
					Head min = nextTuples.poll();
					KvinTuple candidate = min.tuple();

					boolean isDuplicate = false;
					if (prevTuple == null ||
							!candidate.property.equals(prevTuple.property) ||
							!candidate.item.equals(prevTuple.item)) {
						propertyValueCount = 0;
					} else {
						// omit duplicates in terms of id, time, nanos, and seqNr
						isDuplicate = prevTuple.time == candidate.time && prevTuple.nanos == candidate.nanos
								&& prevTuple.seqNr == candidate.seqNr;
					}

					if (min.rest().hasNext()) {
						nextTuples.add(new Head(min.rest().next(), min.rest(), min.store()));
					} else {
						min.rest().close();
					}

					// omit duplicates, and the values of a series after its limit
					if (isDuplicate || limit != 0 && propertyValueCount >= limit) {
						continue;
					}
					nextTuple = candidate;
					propertyValueCount++;
				}

				if (nextTuple != null) {
					return true;
				} else {
					close();
					return false;
				}
			}

			@Override
			public KvinTuple next() {
				if (hasNext()) {
					KvinTuple result = nextTuple;
					prevTuple = result;
					nextTuple = null;
					return result;
				}
				throw new NoSuchElementException();
			}

			@Override
			public void close() {
				if (!closed) {
					try {
						while (!nextTuples.isEmpty()) {
							try {
								nextTuples.poll().rest().close();
							} catch (Exception e) {
								log.warn("Closing the values of a store failed", e);
							}
						}
					} finally {
						readLock.release();
						closed = true;
					}
				}
			}
		};
	}

	@Override
	public long delete(URI item, URI property, URI context, long end, long begin) {
		Lock readLock = readLock();
		try {
			return hotStore.delete(item, property, context, end, begin);
		} finally {
			readLock.release();
		}
	}

	@Override
	public boolean delete(URI item, URI context) {
		Lock readLock = readLock();
		try {
			return hotStore.delete(item, context);
		} finally {
			readLock.release();
		}
	}

	/**
	 * Deletes the values of the context in the hot store. Like the other delete methods,
	 * this does not change archived values.
	 */
	@Override
	public long delete(URI context) {
		Lock readLock = readLock();
		try {
			return hotStore.delete(context);
		} finally {
			readLock.release();
		}
	}

	@Override
	public IExtendedIterator<URI> descendants(URI item, URI context) {
		Lock readLock = readLock();
		IExtendedIterator<URI> results = hotStore.descendants(item, context);
		return new NiceIterator<>() {
			boolean closed;

			@Override
			public boolean hasNext() {
				if (results.hasNext()) {
					return true;
				} else {
					close();
					return false;
				}
			}

			@Override
			public URI next() {
				if (hasNext()) {
					return results.next();
				}
				throw new NoSuchElementException();
			}

			@Override
			public void close() {
				if (!closed) {
					try {
						results.close();
					} finally {
						readLock.release();
						closed = true;
					}
				}
			}
		};
	}

	@Override
	public IExtendedIterator<URI> descendants(URI item, URI context, long limit) {
		Lock readLock = readLock();
		IExtendedIterator<URI> results = hotStore.descendants(item, context, limit);
		return new NiceIterator<>() {
			boolean closed;

			@Override
			public boolean hasNext() {
				if (results.hasNext()) {
					return true;
				} else {
					close();
					return false;
				}
			}

			@Override
			public URI next() {
				if (hasNext()) {
					return results.next();
				}
				throw new NoSuchElementException();
			}

			@Override
			public void close() {
				if (!closed) {
					try {
						results.close();
					} finally {
						readLock.release();
						closed = true;
					}
				}
			}
		};
	}

	@Override
	public IExtendedIterator<URI> properties(URI item, URI context) {
		Set<URI> properties = new HashSet<>();
		Lock readLock = readLock();
		try {
			properties.addAll(hotStore.properties(item, context).toList());
			if (hotStoreArchive != null) {
				properties.addAll(hotStoreArchive.properties(item, context).toList());
			}
			properties.addAll(archiveStore.properties(item, context).toList());
		} finally {
			readLock.release();
		}
		return WrappedIterator.create(properties.iterator());
	}

	/**
	 * Closes the store. Cancels further archivals and waits for a running one.
	 */
	@Override
	public void close() {
		if (cyclicArchival != null) {
			cyclicArchival.cancel(false);
		}
		archiver.shutdown();
		archivalLock.lock();
		try {
			closed = true;
		} finally {
			archivalLock.unlock();
		}
		synchronized (archivalEnded) {
			archivalEnded.notifyAll();
		}
		Lock readLock = readLock();
		try {
			try {
				hotStore.close();
				if (hotStoreArchive != null) {
					hotStoreArchive.close();
				}
			} finally {
				archiveStore.close();
			}
		} finally {
			readLock.release();
		}
	}
}
