package io.github.linkedfactory.core.kvin.memtable;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.util.concurrent.Uninterruptibles;
import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinException;
import io.github.linkedfactory.core.kvin.KvinListener;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.Record;
import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.leveldb.LevelDbIdStore;
import io.github.linkedfactory.core.kvin.records.KvinRecord;
import io.github.linkedfactory.core.kvin.util.AggregatingIterator;
import io.github.linkedfactory.core.kvin.util.Values;
import io.github.linkedfactory.core.kvin.util.Varint;
import net.enilink.commons.iterator.IExtendedIterator;
import net.enilink.commons.iterator.NiceIterator;
import net.enilink.commons.iterator.WrappedIterator;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Stream;

public class KvinMemTable implements Kvin {
	private static final Logger log = LoggerFactory.getLogger(KvinMemTable.class);

	// the directory of the own URI-ID mappings, if the store has no external IdStore
	static final String ID_DIRECTORY = "ids.dat";

	/**
	 * Number of tuples of a put whose IDs are looked up together.
	 */
	static final int ID_BATCH_SIZE = 4096;

	final Set<KvinListener> listeners = new CopyOnWriteArraySet<>();

	record CacheKey(URI uri, IdKind kind) {
	}

	// IDs never change, so the caches are never invalidated
	final Cache<CacheKey, Long> uriToIdCache =
			CacheBuilder.newBuilder().maximumSize(20_000).build();

	record IdCacheKey(long id, IdKind kind) {
	}

	private final Cache<IdCacheKey, URI> idToUriCache =
			CacheBuilder.newBuilder().maximumSize(20_000).build();

	// the items with values in this store, by URI, for descendants(); items whose values are
	// deleted are kept
	private final ConcurrentSkipListMap<String, Long> itemsByUri = new ConcurrentSkipListMap<>();
	private final Set<Long> indexedItems = ConcurrentHashMap.newKeySet();

	// handed to the writer after the last batch of a put
	private static final List<KvinRecord> END_OF_BATCHES = new ArrayList<>();
	// batches that a put may hand to the writer before it waits for the writer
	static final int QUEUED_BATCHES = 2;
	final Path path;
	final TableFileSet tableFiles;
	// runs the writers of puts of several batches
	final ExecutorService executor = Executors.newCachedThreadPool();
	boolean async = true;
	// the URI-ID mappings, and the own mappings unless they are external
	final IdStore idStore;
	final LevelDbIdStore ownIdStore;

	// whether each put and delete persists its entries before it returns
	final boolean syncWrites;
	// the number of puts and deletes whose entries are committed
	private final AtomicLong committedWrites = new AtomicLong();
	// guards syncedWrites and syncing, notified when a sync ends
	private final Object syncLock = new Object();
	// the number of puts and deletes whose entries are persisted
	private long syncedWrites;
	// whether a thread syncs the table files
	private boolean syncing;

	/**
	 * Opens the store in the given directory, creating it if required. Written values are
	 * persisted by the operating system, so they survive a crash of the process, but not
	 * necessarily a crash of the operating system.
	 */
	public KvinMemTable(Path path) throws IOException {
		this(path, false);
	}

	/**
	 * Opens the store in the given directory, creating it if required. With
	 * <code>syncWrites</code>, each put and delete persists its values before it returns, so
	 * that they also survive a crash of the operating system or a power loss. This makes small
	 * writes much slower.
	 */
	public KvinMemTable(Path path, boolean syncWrites) throws IOException {
		this(path, syncWrites, null);
	}

	/**
	 * Opens the store in the given directory, creating it if required, with the URI-ID
	 * mappings of the given ID store, see {@link #KvinMemTable(Path, boolean)}. The store
	 * creates the IDs of new URIs in the ID store and flushes it before a put returns, but does
	 * not close it. Several stores, such as the hot stores and the archive of a
	 * {@link io.github.linkedfactory.core.kvin.tiered.KvinTiered} store, may share
	 * an ID store, so that their values have the same IDs. Without an ID store, the store keeps
	 * its own mappings in its directory.
	 * <p>
	 * A directory is always opened in the same way: with own mappings, or with the external
	 * ID store it was written with.
	 *
	 * @throws IOException if the directory has own mappings and an ID store is given, or if it
	 *                     has values but no own mappings and no ID store is given
	 */
	public KvinMemTable(Path path, boolean syncWrites, IdStore idStore) throws IOException {
		this(path, syncWrites, idStore, TableFileSet::new);
	}

	/**
	 * Returns true if the directory has the URI-ID mappings of a store that was opened
	 * without an external ID store.
	 */
	public static boolean hasOwnIds(Path path) {
		return Files.exists(path.resolve(ID_DIRECTORY));
	}

	interface TableFileSetFactory {
		TableFileSet create(Path path) throws IOException;
	}

	/**
	 * Creates a store whose records are kept in the table file set that the factory creates
	 * for the given path.
	 */
	KvinMemTable(Path path, TableFileSetFactory tableFileSetFactory) throws IOException {
		this(path, false, null, tableFileSetFactory);
	}

	KvinMemTable(Path path, boolean syncWrites, IdStore idStore, TableFileSetFactory tableFileSetFactory)
			throws IOException {
		this.path = path;
		this.syncWrites = syncWrites;
		if (idStore != null) {
			if (hasOwnIds(path)) {
				throw new IOException("The store in " + path + " has its own URI-ID mappings");
			}
			this.ownIdStore = null;
			this.idStore = idStore;
		} else {
			if (!hasOwnIds(path) && hasTableFiles(path)) {
				throw new IOException("The store in " + path + " was written with an external ID store");
			}
			this.ownIdStore = new LevelDbIdStore(path.resolve(ID_DIRECTORY).resolve("ids").toFile());
			this.idStore = ownIdStore;
		}
		try {
			this.tableFiles = tableFileSetFactory.create(path);
			indexItems();
		} catch (IOException | RuntimeException e) {
			if (ownIdStore != null) {
				ownIdStore.close();
			}
			executor.shutdown();
			throw e;
		}
	}

	private static boolean hasTableFiles(Path path) throws IOException {
		if (!Files.isDirectory(path)) {
			return false;
		}
		try (Stream<Path> files = Files.list(path)) {
			return files.anyMatch(f -> TableFileSet.FILE_NAME.matcher(f.getFileName().toString()).matches());
		}
	}

	/**
	 * Adds the items of the table files to the index of items by URI.
	 */
	private void indexItems() {
		Set<Long> itemIds = new HashSet<>();
		for (TableFile file : tableFiles.getFiles()) {
			for (TableFile.ItemWithContext key : file.items.keySet()) {
				itemIds.add(key.itemId);
			}
		}
		if (itemIds.isEmpty()) {
			return;
		}
		Map<Long, URI> uris;
		try {
			uris = idStore.getUris(itemIds, IdKind.ITEM);
		} catch (IllegalStateException e) {
			// an ID without URI, for example of a put whose IDs could not be written
			uris = new HashMap<>();
			for (long id : itemIds) {
				URI uri = toUriOrNull(id, IdKind.ITEM);
				if (uri != null) {
					uris.put(id, uri);
				}
			}
		}
		uris.forEach(this::indexItem);
	}

	private void indexItem(long id, URI uri) {
		if (indexedItems.add(id)) {
			itemsByUri.put(uri.toString(), id);
		}
	}

	private URI toUriOrNull(long id, IdKind kind) {
		try {
			return idStore.getUri(id, kind);
		} catch (IllegalStateException e) {
			return null;
		}
	}

	/**
	 * Returns the ID of the URI, or -1 if it has none.
	 */
	long toId(URI uri, IdKind kind) {
		var cacheKey = new CacheKey(uri, kind);
		Long id = uriToIdCache.getIfPresent(cacheKey);
		if (id != null) {
			return id;
		}
		long found = idStore.getId(uri, kind, false);
		if (found == 0) {
			return -1;
		}
		cache(uri, kind, found);
		return found;
	}

	private void cache(URI uri, IdKind kind, long id) {
		uriToIdCache.put(new CacheKey(uri, kind), id);
		idToUriCache.put(new IdCacheKey(id, kind), uri);
	}

	/**
	 * Returns the IDs of the URIs of the tuples, creating the missing ones, and adds the URIs
	 * with created IDs to <code>created</code> unless it is null. IDs are looked up before
	 * they are created, as creating IDs may be expensive for an external ID store even if all
	 * URIs have IDs.
	 */
	private Map<URI, Long> ids(List<KvinTuple> tuples, Function<KvinTuple, URI> uriOf, IdKind kind,
	                           List<URI> created) {
		Map<URI, Long> result = new HashMap<>();
		Set<URI> missing = new LinkedHashSet<>();
		for (KvinTuple tuple : tuples) {
			URI uri = uriOf.apply(tuple);
			if (!result.containsKey(uri) && !missing.contains(uri)) {
				Long id = uriToIdCache.getIfPresent(new CacheKey(uri, kind));
				if (id != null) {
					result.put(uri, id);
				} else {
					missing.add(uri);
				}
			}
		}
		if (!missing.isEmpty()) {
			Map<URI, Long> found = new HashMap<>(idStore.getIds(missing, kind, false));
			List<URI> unknown = missing.stream().filter(uri -> !found.containsKey(uri)).toList();
			if (!unknown.isEmpty()) {
				found.putAll(idStore.getIds(unknown, kind, true));
				if (created != null) {
					created.addAll(unknown);
				}
			}
			found.forEach((uri, id) -> {
				cache(uri, kind, id);
				result.put(uri, id);
			});
		}
		if (kind == IdKind.ITEM) {
			result.forEach((uri, id) -> indexItem(id, uri));
		}
		return result;
	}

	public static byte[] encodeObject(Object valueObject) throws IOException {
		if (valueObject instanceof Record) {
			Record r = (Record) valueObject;
			ByteArrayOutputStream baos = new ByteArrayOutputStream();
			// marker for an object
			baos.write('O');
			int size = r.size();
			byte[] sizeBytes = new byte[Varint.calcLengthUnsigned(size)];
			Varint.writeUnsigned(sizeBytes, 0, size);
			baos.write(sizeBytes);
			for (Record element : r) {
				// write the property
				URI p = element.getProperty();
				byte[] content = p.toString().getBytes(StandardCharsets.UTF_8);
				int lengthBytes = Varint.calcLengthUnsigned(content.length);
				byte[] uriBytes = new byte[lengthBytes + content.length];
				Varint.writeUnsigned(uriBytes, 0, content.length);
				System.arraycopy(content, 0, uriBytes, lengthBytes, content.length);
				baos.write(uriBytes);

				// write the value
				baos.write(encodeObject(element.getValue()));
			}
			return baos.toByteArray();
		} else if (valueObject instanceof Object[]) {
			ByteArrayOutputStream baos = new ByteArrayOutputStream();
			baos.write('[');
			byte[] length = new byte[Varint.calcLengthUnsigned(((Object[]) valueObject).length)];
			Varint.writeUnsigned(length, 0, ((Object[]) valueObject).length);
			baos.write(length);
			for (Object v : (Object[]) valueObject) {
				baos.write(encodeObject(v));
			}
			return baos.toByteArray();
		} else if (valueObject instanceof URI) {
			URI uri = (URI) valueObject;
			byte[] content = uri.toString().getBytes(StandardCharsets.UTF_8);
			int lengthBytes = Varint.calcLengthUnsigned(content.length);
			byte[] uriBytes = new byte[1 + lengthBytes + content.length];
			uriBytes[0] = 'R';
			Varint.writeUnsigned(uriBytes, 1, content.length);
			System.arraycopy(content, 0, uriBytes, 1 + lengthBytes, content.length);
			return uriBytes;
		} else {
			return Values.encode(valueObject);
		}
	}

	@Override
	public boolean addListener(KvinListener listener) {
		return listeners.add(listener);
	}

	@Override
	public boolean removeListener(KvinListener listener) {
		return listeners.remove(listener);
	}

	/**
	 * Notifies the listeners of items whose IDs were created. Failures of listeners are
	 * logged, as the values are already stored.
	 */
	private void notifyEntitiesCreated(List<URI> items) {
		for (URI item : items) {
			for (KvinListener listener : listeners) {
				try {
					listener.entityCreated(item);
				} catch (RuntimeException e) {
					log.warn("Listener {} failed for the new item {}", listener, item, e);
				}
			}
		}
	}

	private void notifyValuesAdded(Iterable<KvinTuple> tuples) {
		for (KvinTuple tuple : tuples) {
			for (KvinListener listener : listeners) {
				try {
					listener.valueAdded(tuple.item, tuple.property, tuple.context, tuple.time, tuple.seqNr, tuple.value);
				} catch (RuntimeException e) {
					log.warn("Listener {} failed for a value of {}", listener, tuple.item, e);
				}
			}
		}
	}

	@Override
	public void put(KvinTuple... tuples) {
		put(Arrays.asList(tuples));
	}

	/**
	 * Stores the tuples. If storing a record fails, the put stops and throws the failure.
	 * The records stored before the failure are kept. Puts of several threads look up their
	 * IDs at the same time and append their records one batch at a time, see
	 * {@link #ID_BATCH_SIZE}. With synced writes, one sync persists the records of all puts
	 * that wait for it.
	 * <p>
	 * After the tuples are stored, the listeners are notified of the items with new IDs and of
	 * each added value. After a failure, the listeners are only
	 * notified of the items whose IDs were stored, and of no values.
	 */
	@Override
	public void put(Iterable<KvinTuple> tuples) {
		boolean notify = !listeners.isEmpty();
		// an iterable that is not a collection may only be iterated once
		List<KvinTuple> added = notify && !(tuples instanceof Collection<?>) ? new ArrayList<>() : null;
		List<URI> newItems = new ArrayList<>();
		RuntimeException failure = null;
		try {
			store(tuples, added, newItems);
		} catch (RuntimeException e) {
			failure = e;
		}
		if (notify) {
			notifyEntitiesCreated(newItems);
		}
		if (failure != null) {
			throw failure;
		}
		if (notify) {
			notifyValuesAdded(added != null ? added : tuples);
		}
	}

	/**
	 * Stores the tuples, adds them to <code>added</code> unless it is null, and adds the items
	 * whose new IDs were written to <code>newItems</code>.
	 * <p>
	 * The IDs are looked up in batches of {@link #ID_BATCH_SIZE} tuples. A put of one batch
	 * writes its records itself. A put of several batches hands them to the writer thread, so
	 * that the IDs of the next batch are looked up while the previous batch is written.
	 */
	private void store(Iterable<KvinTuple> tuples, List<KvinTuple> added, List<URI> newItems) {
		Throwable failure = null;
		List<URI> createdItems = new ArrayList<>();
		BlockingQueue<List<KvinRecord>> batches = null;
		Future<Void> writer = null;
		// whether the records are appended and committed with one lock of the table files
		boolean committed = false;
		try {
			Iterator<KvinTuple> it = tuples.iterator();
			List<KvinTuple> batch = new ArrayList<>();
			while (it.hasNext()) {
				batch.clear();
				while (batch.size() < ID_BATCH_SIZE && it.hasNext()) {
					KvinTuple tuple = it.next();
					if (added != null) {
						added.add(tuple);
					}
					batch.add(tuple);
				}
				List<KvinRecord> records = records(batch, createdItems);
				if (writer == null && !async) {
					tableFiles.put(records);
				} else if (writer == null && !it.hasNext()) {
					tableFiles.putAndCommit(records);
					committed = true;
				} else {
					if (writer == null) {
						BlockingQueue<List<KvinRecord>> queue = new ArrayBlockingQueue<>(QUEUED_BATCHES);
						batches = queue;
						writer = executor.submit(() -> writeBatches(queue));
					}
					if (!handOver(batches, records, writer)) {
						// the writer failed, its failure is thrown below
						break;
					}
				}
			}
		} catch (Throwable e) {
			failure = e;
		}
		// also after a failure, so that the stored records have their URI-ID mappings
		try {
			idStore.flush();
			newItems.addAll(createdItems);
		} catch (Throwable e) {
			failure = addFailure(failure, e);
		}
		if (writer != null) {
			handOver(batches, END_OF_BATCHES, writer);
			try {
				Uninterruptibles.getUninterruptibly(writer);
			} catch (ExecutionException e) {
				failure = addFailure(failure, e.getCause());
			}
		}
		try {
			if (!committed) {
				// closes the group of the written records, also after a failure, so that they are kept
				tableFiles.commit();
			}
			if (syncWrites) {
				// the URI-ID mappings are already persisted
				syncUpTo(committedWrites.incrementAndGet());
			}
		} catch (IOException | RuntimeException e) {
			failure = addFailure(failure, e);
		}
		if (failure != null) {
			throw unchecked(failure);
		}
	}

	/**
	 * Persists the entries of the table files up to the given committed write. A sync takes
	 * the entries of all writes committed before it starts, so the writes that wait for a
	 * running sync are persisted together by the next one, which one of them runs.
	 */
	private void syncUpTo(long write) throws IOException {
		boolean interrupted = false;
		try {
			long committed;
			synchronized (syncLock) {
				while (syncing && syncedWrites < write) {
					try {
						syncLock.wait();
					} catch (InterruptedException e) {
						interrupted = true;
					}
				}
				if (syncedWrites >= write) {
					return;
				}
				syncing = true;
				committed = committedWrites.get();
			}
			// outside the lock, so that the writes persisted by the previous sync can return meanwhile
			boolean synced = false;
			try {
				tableFiles.sync();
				synced = true;
			} finally {
				synchronized (syncLock) {
					syncing = false;
					if (synced) {
						syncedWrites = Math.max(syncedWrites, committed);
					}
					// after a failure, one of the waiting writes syncs again
					syncLock.notifyAll();
				}
			}
		} finally {
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}
	}

	/**
	 * Returns the records of the tuples, creating the missing IDs.
	 */
	private List<KvinRecord> records(List<KvinTuple> batch, List<URI> createdItems) throws IOException {
		Map<URI, Long> contexts = ids(batch, t -> contextOrDefault(t.context), IdKind.CONTEXT, null);
		Map<URI, Long> items = ids(batch, t -> t.item, IdKind.ITEM, createdItems);
		Map<URI, Long> properties = ids(batch, t -> t.property, IdKind.PROPERTY, null);
		List<KvinRecord> records = new ArrayList<>(batch.size());
		for (KvinTuple tuple : batch) {
			records.add(new KvinRecord(
					contexts.get(contextOrDefault(tuple.context)),
					items.get(tuple.item),
					properties.get(tuple.property),
					tuple.time,
					tuple.nanos,
					tuple.seqNr,
					encodeObject(tuple.value)
			));
		}
		return records;
	}

	/**
	 * Persists the entries of a delete if writes are synced.
	 */
	private <T> T synced(T deleted) {
		if (syncWrites) {
			try {
				// each table file commits its tombstone
				syncUpTo(committedWrites.incrementAndGet());
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
		return deleted;
	}

	/**
	 * Writes the batches of one put to the table files until the end marker.
	 */
	private Void writeBatches(BlockingQueue<List<KvinRecord>> batches) throws InterruptedException {
		while (true) {
			List<KvinRecord> batch = batches.take();
			if (batch == END_OF_BATCHES) {
				return null;
			}
			tableFiles.put(batch);
		}
	}

	/**
	 * Hands the batch to the writer, waiting while the queue is full.
	 *
	 * @return false if the writer has stopped, as only a failure stops it before the end marker
	 */
	private static boolean handOver(BlockingQueue<List<KvinRecord>> batches, List<KvinRecord> batch,
	                                Future<Void> writer) {
		boolean interrupted = false;
		try {
			while (!writer.isDone()) {
				try {
					if (batches.offer(batch, 10, TimeUnit.MILLISECONDS)) {
						return true;
					}
				} catch (InterruptedException e) {
					interrupted = true;
				}
			}
			return false;
		} finally {
			if (interrupted) {
				Thread.currentThread().interrupt();
			}
		}
	}

	private static Throwable addFailure(Throwable failure, Throwable e) {
		if (failure == null) {
			return e;
		}
		if (failure != e) {
			failure.addSuppressed(e);
		}
		return failure;
	}

	private static RuntimeException unchecked(Throwable failure) {
		if (failure instanceof Error error) {
			throw error;
		}
		if (failure instanceof RuntimeException runtimeException) {
			return runtimeException;
		}
		if (failure instanceof IOException ioException) {
			return new UncheckedIOException(ioException);
		}
		return new KvinException(failure);
	}

	/**
	 * Decodes a value written by {@link #encodeObject(Object)}.
	 */
	public static Object decodeObject(ByteBuffer b) throws IOException {
		int start = b.position();
		switch (b.get()) {
			// an object
			case 'O': {
				int size = (int) Varint.readUnsigned(b);
				Record record = Record.NULL;
				for (int i = 0; i < size; i++) {
					URI property = readUri(b);
					record = record.append(new Record(property, decodeObject(b)));
				}
				return record;
			}
			// an array
			case '[': {
				int length = (int) Varint.readUnsigned(b);
				Object[] values = new Object[length];
				for (int i = 0; i < length; i++) {
					values[i] = decodeObject(b);
				}
				return values;
			}
			// a URI reference
			case 'R':
				return readUri(b);
			// a scalar value
			default:
				b.position(start);
				return Values.decode(b);
		}
	}

	private static URI readUri(ByteBuffer b) {
		int length = (int) Varint.readUnsigned(b);
		byte[] content = new byte[length];
		b.get(content);
		return URIs.createURI(new String(content, StandardCharsets.UTF_8));
	}

	private static Object decodeValue(Object value) {
		try {
			return decodeObject(ByteBuffer.wrap((byte[]) value));
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	private static URI contextOrDefault(URI context) {
		return context == null ? DEFAULT_CONTEXT : context;
	}

	/**
	 * Returns the URI of the ID, or null if the ID is unknown.
	 */
	URI toUri(long id, IdKind kind) {
		var cacheKey = new IdCacheKey(id, kind);
		URI uri = idToUriCache.getIfPresent(cacheKey);
		if (uri == null) {
			uri = toUriOrNull(id, kind);
			if (uri == null) {
				return null;
			}
			cache(uri, kind, id);
		}
		return uri;
	}

	/**
	 * Returns the URIs of the IDs, without the IDs that are unknown. The IDs that are not
	 * cached are resolved with one lookup.
	 */
	Map<Long, URI> toUris(Collection<Long> ids, IdKind kind) {
		Map<Long, URI> uris = new HashMap<>();
		List<Long> missing = new ArrayList<>();
		for (long id : ids) {
			URI uri = idToUriCache.getIfPresent(new IdCacheKey(id, kind));
			if (uri != null) {
				uris.put(id, uri);
			} else {
				missing.add(id);
			}
		}
		if (missing.isEmpty()) {
			return uris;
		}
		Map<Long, URI> found;
		try {
			found = idStore.getUris(missing, kind);
		} catch (IllegalStateException e) {
			// an unknown ID; the others are looked up one by one
			found = new HashMap<>();
			for (long id : missing) {
				URI uri = toUriOrNull(id, kind);
				if (uri != null) {
					found.put(id, uri);
				}
			}
		}
		found.forEach((id, uri) -> {
			if (uri != null) {
				cache(uri, kind, id);
				uris.put(id, uri);
			}
		});
		return uris;
	}

	@Override
	public IExtendedIterator<KvinTuple> fetch(URI item, URI property, URI context, long limit) {
		return fetch(item, property, context, KvinTuple.TIME_MAX_VALUE, 0L, limit, 0L, null);
	}

	/**
	 * True if each put and delete persists its values before it returns.
	 */
	public boolean isSyncWrites() {
		return syncWrites;
	}

	/**
	 * Returns the number of bytes written to the table files, which grows with the number of
	 * values and with the memory of their index.
	 */
	public long sizeInBytes() {
		return tableFiles.length();
	}

	/**
	 * Returns all values of the store, ordered by the IDs of context, item and property, and
	 * then by descending time and sequence number.
	 */
	public IExtendedIterator<KvinTuple> fetchAll() {
		return tuples(tableFiles.fetchAll());
	}

	/**
	 * Returns all values of the store as records with the IDs of the store's ID store, in the
	 * order of {@link #fetchAll()}, split into at most the given number of parts, see
	 * {@link TableFileSet#fetchAll(int)}. The values of the records are decoded, as in
	 * {@link #fetchAll()}. The parts may be read in parallel; each must be closed.
	 */
	public List<IExtendedIterator<KvinRecord>> fetchAllRecords(int parts) {
		List<IExtendedIterator<KvinRecord>> result = new ArrayList<>();
		for (IExtendedIterator<KvinRecord> records : tableFiles.fetchAll(parts)) {
			result.add(new NiceIterator<>() {
				@Override
				public boolean hasNext() {
					return records.hasNext();
				}

				@Override
				public KvinRecord next() {
					KvinRecord r = records.next();
					return new KvinRecord(r.contextId(), r.itemId(), r.propertyId(), r.time(), r.nanos(), r.seqNr(),
							decodeValue(r.value()));
				}

				@Override
				public void close() {
					records.close();
				}
			});
		}
		return result;
	}

	/**
	 * Returns the newest value of each series of context, item and property, in the order of
	 * {@link #fetchAll()}.
	 */
	public IExtendedIterator<KvinTuple> fetchLatest() {
		return tuples(tableFiles.fetchLatest());
	}

	private IExtendedIterator<KvinTuple> tuples(IExtendedIterator<KvinRecord> records) {
		return new NiceIterator<>() {
			@Override
			public boolean hasNext() {
				return records.hasNext();
			}

			@Override
			public KvinTuple next() {
				KvinRecord r = records.next();
				return new KvinTuple(uri(r.contextId(), IdKind.CONTEXT), uri(r.itemId(), IdKind.ITEM),
						uri(r.propertyId(), IdKind.PROPERTY), r.time(), r.nanos(), r.seqNr(), decodeValue(r.value()));
			}

			@Override
			public void close() {
				records.close();
			}
		};
	}

	private URI uri(long id, IdKind kind) {
		URI uri = toUri(id, kind);
		if (uri == null) {
			throw new KvinException("Unknown " + kind + " ID: " + id);
		}
		return uri;
	}

	/**
	 * Fetches the values of the item, ordered by the ID of the property and then by descending
	 * time and sequence number. The limit applies to each property, 0 means no limit.
	 */
	@Override
	public IExtendedIterator<KvinTuple> fetch(URI item, URI property, URI context, long end, long begin, long limit,
	                                          long interval, String op) {
		IExtendedIterator<KvinTuple> results = fetchInternal(item, property, context, end, begin,
				op == null ? limit : 0L, op == null ? interval : 0L);
		if (op != null) {
			results = new AggregatingIterator<>(results, interval, op.trim().toLowerCase(), limit) {
				@Override
				protected KvinTuple createElement(URI item, URI property, URI context, long time, int seqNr,
				                                  Object value) {
					return new KvinTuple(context, item, property, time, seqNr, value);
				}
			};
		}
		return results;
	}

	private IExtendedIterator<KvinTuple> fetchInternal(URI item, URI property, URI context, long end, long begin,
	                                                   long limit, long interval) {
		URI currentContext = contextOrDefault(context);
		long contextId = toId(currentContext, IdKind.CONTEXT);
		long itemId = toId(item, IdKind.ITEM);
		if (contextId < 0 || itemId < 0) {
			return NiceIterator.emptyIterator();
		}
		List<Long> propertyIds;
		if (property == null) {
			propertyIds = propertyIds(itemId, contextId);
		} else {
			long propertyId = toId(property, IdKind.PROPERTY);
			if (propertyId < 0) {
				return NiceIterator.emptyIterator();
			}
			propertyIds = List.of(propertyId);
		}
		// the URIs of all properties with one lookup
		Map<Long, URI> propertyUris = property != null ? Map.of() : toUris(propertyIds, IdKind.PROPERTY);
		Iterator<Long> properties = propertyIds.iterator();
		long recordLimit = limit == 0 ? Long.MAX_VALUE : limit;
		return new NiceIterator<>() {
			URI currentProperty;
			Iterator<KvinRecord> records = Collections.emptyIterator();

			@Override
			public boolean hasNext() {
				while (!records.hasNext() && properties.hasNext()) {
					long propertyId = properties.next();
					currentProperty = property != null ? property : propertyUris.get(propertyId);
					if (currentProperty != null) {
						try (var it = tableFiles.fetch(itemId, propertyId, contextId, end, begin, recordLimit,
								interval, null)) {
							records = it.toList().iterator();
						}
					}
				}
				return records.hasNext();
			}

			@Override
			public KvinTuple next() {
				if (!hasNext()) {
					throw new NoSuchElementException();
				}
				KvinRecord r = records.next();
				return new KvinTuple(currentContext, item, currentProperty, r.time(), r.nanos(), r.seqNr(), decodeValue(r.value()));
			}
		};
	}

	/**
	 * Deletes the values of the item and property in the time range [begin, end], or of all
	 * properties of the item if the property is null. Each table file records the delete as
	 * a tombstone, so it also applies after the files are opened again.
	 */
	@Override
	public long delete(URI item, URI property, URI context, long end, long begin) {
		long contextId = toId(contextOrDefault(context), IdKind.CONTEXT);
		long itemId = toId(item, IdKind.ITEM);
		if (contextId < 0 || itemId < 0) {
			return 0;
		}
		Long propertyId = null;
		if (property != null) {
			propertyId = toId(property, IdKind.PROPERTY);
			if (propertyId < 0) {
				return 0;
			}
		}
		return synced(tableFiles.delete(itemId, propertyId, contextId, end, begin));
	}

	/**
	 * Deletes all values of the item in the context. The IDs are kept, so the item can be
	 * used again afterwards.
	 */
	@Override
	public boolean delete(URI item, URI context) {
		long contextId = toId(contextOrDefault(context), IdKind.CONTEXT);
		long itemId = toId(item, IdKind.ITEM);
		return contextId >= 0 && itemId >= 0 && synced(tableFiles.delete(itemId, contextId));
	}

	/**
	 * Deletes the values of the context in all table files. Each table file records
	 * the delete as a tombstone, so it also applies after the files are opened again.
	 */
	@Override
	public long delete(URI context) {
		long contextId = toId(contextOrDefault(context), IdKind.CONTEXT);
		return contextId < 0 ? 0 : synced(tableFiles.delete(contextId));
	}

	@Override
	public IExtendedIterator<URI> descendants(URI item, URI context) {
		return descendants(item, context, Long.MAX_VALUE);
	}

	/**
	 * Returns the items whose URI starts with the URI of the given item, including the item
	 * itself, and that have values in the context. The items are ordered by URI.
	 */
	@Override
	public IExtendedIterator<URI> descendants(URI item, URI context, long limit) {
		long contextId = toId(contextOrDefault(context), IdKind.CONTEXT);
		if (contextId < 0 || limit <= 0) {
			return NiceIterator.emptyIterator();
		}
		String prefix = item.toString();
		Iterator<Map.Entry<String, Long>> items = itemsByUri.tailMap(prefix, true).entrySet().iterator();
		return new NiceIterator<>() {
			URI next;
			long count;
			boolean done;

			@Override
			public boolean hasNext() {
				if (next != null) {
					return true;
				}
				while (!done && count < limit && items.hasNext()) {
					var entry = items.next();
					if (!entry.getKey().startsWith(prefix)) {
						break;
					}
					if (!propertyIds(entry.getValue(), contextId).isEmpty()) {
						count++;
						next = URIs.createURI(entry.getKey());
						return true;
					}
				}
				done = true;
				return false;
			}

			@Override
			public URI next() {
				if (!hasNext()) {
					throw new NoSuchElementException();
				}
				URI result = next;
				next = null;
				return result;
			}
		};
	}

	/**
	 * Returns the properties of the item that have values in the context, ordered by URI.
	 */
	@Override
	public IExtendedIterator<URI> properties(URI item, URI context) {
		long contextId = toId(contextOrDefault(context), IdKind.CONTEXT);
		long itemId = toId(item, IdKind.ITEM);
		if (contextId < 0 || itemId < 0) {
			return NiceIterator.emptyIterator();
		}
		return WrappedIterator.create(properties(itemId, contextId).iterator());
	}

	private List<URI> properties(long itemId, long contextId) {
		List<URI> properties = new ArrayList<>(toUris(propertyIds(itemId, contextId), IdKind.PROPERTY).values());
		properties.sort(Comparator.comparing(URI::toString));
		return properties;
	}

	/**
	 * Returns the IDs of the properties of the item that have values in the context, in
	 * ascending order.
	 */
	private List<Long> propertyIds(long itemId, long contextId) {
		List<Long> propertyIds = new ArrayList<>();
		try (IExtendedIterator<Long> it = tableFiles.properties(itemId, contextId)) {
			it.forEachRemaining(propertyIds::add);
		}
		propertyIds.sort(null);
		return propertyIds;
	}

	/**
	 * Closes the store, and its own URI-ID mappings. An external ID store stays open.
	 */
	@Override
	public void close() {
		try {
			tableFiles.close();
		} finally {
			try {
				if (ownIdStore != null) {
					ownIdStore.close();
				}
			} finally {
				executor.shutdown();
			}
		}
	}
}
