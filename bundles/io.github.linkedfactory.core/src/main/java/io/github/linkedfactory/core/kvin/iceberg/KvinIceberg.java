package io.github.linkedfactory.core.kvin.iceberg;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinListener;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.records.KvinRecord;
import io.github.linkedfactory.core.kvin.records.KvinRecordStore;
import io.github.linkedfactory.core.kvin.records.Records;
import net.enilink.commons.iterator.IExtendedIterator;
import net.enilink.commons.iterator.NiceIterator;
import net.enilink.komma.core.URI;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * URI-based KVIN facade composing a numeric record store and a URI-ID store.
 * The location constructors own their components; injected components remain
 * owned by the caller. ID mappings are flushed before records are committed.
 *
 * <p>Records, arrays and URIs are passed to the record store in KVIN's binary encoding with
 * IDs instead of URIs, see {@link Records#encodeWithIds(Object, Map, Map)}, like
 * {@link io.github.linkedfactory.core.kvin.leveldb.KvinLevelDb} stores them. The properties of
 * records have IDs of the kind {@link IdKind#PROPERTY}, URI values IDs of the kind
 * {@link IdKind#ITEM}. Values that a record store returns in the encoding with URIs, for
 * example values that were stored without IDs, are read as well.</p>
 */
public class KvinIceberg implements Kvin {
	private static final Logger log = LoggerFactory.getLogger(KvinIceberg.class);
	private static final int BATCH_SIZE = 8192;
	private static final int READ_BATCH_SIZE = 1024;
	private final KvinRecordStore recordStore;
	private final IdStore idStore;
	private final boolean owned;
	// runs cleanups at the configured interval, or null
	private final ScheduledExecutorService cleaner;

	public KvinIceberg(String archiveLocation) {
		this(archiveLocation, null);
	}

	public KvinIceberg(String archiveLocation, Duration retentionPeriod) {
		this(archiveLocation, retentionPeriod, null);
	}

	/**
	 * Creates an owned store with configurable record partitioning. A null factory
	 * adopts an existing table's spec, or creates an unpartitioned table. With a
	 * retention period, {@link #cleanUp()} removes the values that are older.
	 */
	public KvinIceberg(String archiveLocation, Duration retentionPeriod,
			Function<Schema, PartitionSpec> partitioning) {
		this(KvinIcebergOptions.builder(archiveLocation).retentionPeriod(retentionPeriod)
				.partitioning(partitioning).build());
	}

	/**
	 * Creates an owned store with the given settings, see {@link KvinIcebergOptions}. With a
	 * cleanup interval, {@link #cleanUp()} runs in a background thread at that interval.
	 */
	public KvinIceberg(KvinIcebergOptions options) {
		IcebergRecordStore records = new IcebergRecordStore(options);
		try {
			idStore = new IcebergIdStore(options, records.hasSnapshot());
		} catch (RuntimeException e) {
			records.close();
			throw e;
		}
		recordStore = records;
		owned = true;
		Duration interval = options.cleanUpInterval();
		if (interval != null) {
			cleaner = Executors.newSingleThreadScheduledExecutor(task -> {
				Thread thread = new Thread(task, "kvin-iceberg-cleanup");
				thread.setDaemon(true);
				return thread;
			});
			cleaner.scheduleWithFixedDelay(this::runCleanUp, interval.toMillis(), interval.toMillis(),
					TimeUnit.MILLISECONDS);
		} else {
			cleaner = null;
		}
	}

	private void runCleanUp() {
		try {
			long removed = cleanUp();
			log.info("Cleaned up Iceberg store, removed {} values", removed);
		} catch (Exception e) {
			// the next run tries again
			log.error("Cleaning up Iceberg store failed", e);
		}
	}

	/**
	 * Composes caller-owned stores. Closing this facade does not close either store.
	 */
	public KvinIceberg(KvinRecordStore recordStore, IdStore idStore) {
		this.recordStore = Objects.requireNonNull(recordStore);
		this.idStore = Objects.requireNonNull(idStore);
		owned = false;
		cleaner = null;
	}

	public KvinRecordStore getRecordStore() {
		return recordStore;
	}

	public IdStore getIdStore() {
		return idStore;
	}

	@Override
	public void put(KvinTuple... tuples) {
		put(Arrays.asList(tuples));
	}

	@Override
	public synchronized void put(Iterable<KvinTuple> tuples) {
		recordStore.put(() -> new Iterator<>() {
			final Iterator<KvinTuple> source = tuples.iterator();
			Iterator<KvinRecord> batch = Collections.emptyIterator();

			@Override
			public boolean hasNext() {
				if (!batch.hasNext() && source.hasNext()) {
					List<KvinTuple> input = new ArrayList<>(BATCH_SIZE);
					while (input.size() < BATCH_SIZE && source.hasNext()) {
						input.add(source.next());
					}
					Map<URI, Long> items = idStore.getIds(input.stream().map(t -> t.item).distinct().toList(), IdKind.ITEM, true);
					Map<URI, Long> contexts = idStore.getIds(input.stream().map(t -> context(t.context)).distinct().toList(), IdKind.CONTEXT, true);
					Map<URI, Long> properties = idStore.getIds(input.stream().map(t -> t.property).distinct().toList(), IdKind.PROPERTY, true);
					List<KvinRecord> records = encodeValues(input.stream().map(t -> new KvinRecord(contexts.get(context(t.context)),
							items.get(t.item), properties.get(t.property), t.time, t.nanos, t.seqNr, t.value)).toList());
					idStore.flush();
					batch = records.iterator();
				}
				return batch.hasNext();
			}

			@Override
			public KvinRecord next() {
				if (!hasNext()) {
					throw new java.util.NoSuchElementException();
				}
				return batch.next();
			}
		});
	}

	/**
	 * Appends all values of the given series of another store, for example of a store that is
	 * archived. Each series is given by one of its tuples, of which only the context, item and
	 * property are used. The series are written in the order of the IDs of this store, and the
	 * values of each series in the order in which the source fetches them, newest first. With
	 * an {@link IcebergRecordStore}, the values are therefore written to sorted data files
	 * without sorting them in memory, see {@link IcebergRecordStore#appendSorted(Iterable)}.
	 */
	public void appendSeries(Kvin source, Iterable<KvinTuple> series) {
		appendSeries(source, series, 1);
	}

	/**
	 * Appends all values of the given series of another store like
	 * {@link #appendSeries(Kvin, Iterable)}, but splits the series into the given number of
	 * contiguous ranges with about the same number of series, which are fetched and written in
	 * parallel, each to its own data files, see {@link IcebergRecordStore#appendSorted(List)}.
	 * Other record stores write the series in one thread.
	 */
	public synchronized void appendSeries(Kvin source, Iterable<KvinTuple> series, int parts) {
		if (parts < 1) {
			throw new IllegalArgumentException("The number of parts must be positive: " + parts);
		}
		List<KvinTuple> keys = new ArrayList<>();
		series.forEach(keys::add);
		if (keys.isEmpty()) {
			return;
		}
		Map<URI, Long> contexts = idStore.getIds(keys.stream().map(t -> context(t.context)).distinct().toList(), IdKind.CONTEXT, true);
		Map<URI, Long> items = idStore.getIds(keys.stream().map(t -> t.item).distinct().toList(), IdKind.ITEM, true);
		Map<URI, Long> properties = idStore.getIds(keys.stream().map(t -> t.property).distinct().toList(), IdKind.PROPERTY, true);
		idStore.flush();
		List<Series> sorted = keys.stream()
				.map(t -> new Series(contexts.get(context(t.context)), items.get(t.item), properties.get(t.property),
						t.context, t.item, t.property))
				.distinct()
				.sorted(Comparator.comparingLong(Series::contextId).thenComparingLong(Series::itemId)
						.thenComparingLong(Series::propertyId))
				.toList();
		if (recordStore instanceof IcebergRecordStore iceberg) {
			// contiguous ranges of the series, written in parallel
			parts = Math.min(parts, sorted.size());
			List<SeriesRecords> records = new ArrayList<>(parts);
			try {
				for (int part = 0; part < parts; part++) {
					records.add(new SeriesRecords(source,
							sorted.subList(part * sorted.size() / parts, (part + 1) * sorted.size() / parts)));
				}
				iceberg.appendSorted(records.stream().<Iterable<KvinRecord>>map(r -> () -> encodingValues(r)).toList());
			} finally {
				records.forEach(SeriesRecords::close);
			}
		} else {
			try (SeriesRecords records = new SeriesRecords(source, sorted)) {
				recordStore.put(() -> encodingValues(records));
			}
		}
	}

	/**
	 * Appends records whose IDs are those of the ID store of this store, for example the
	 * records of a store that is archived and uses the same ID store. Each part must be ordered
	 * like {@link KvinRecord#compareTo(KvinRecord)}; the values of each series must be in one
	 * part. With an {@link IcebergRecordStore}, the parts are written in parallel, see
	 * {@link IcebergRecordStore#appendSorted(List)}; other record stores store them one after
	 * another.
	 */
	public synchronized void appendRecords(List<? extends Iterable<KvinRecord>> parts) {
		if (parts.isEmpty()) {
			return;
		}
		List<Iterable<KvinRecord>> encoded = parts.stream()
				.<Iterable<KvinRecord>>map(part -> () -> encodingValues(part.iterator())).toList();
		if (recordStore instanceof IcebergRecordStore iceberg) {
			iceberg.appendSorted(encoded);
		} else {
			encoded.forEach(recordStore::put);
		}
	}

	/**
	 * Returns the records with their values encoded with IDs, see
	 * {@link #encodeValues(List)}. The records are read and encoded in batches, and the IDs
	 * of each batch are flushed before its records are returned.
	 */
	private Iterator<KvinRecord> encodingValues(Iterator<KvinRecord> records) {
		return new Iterator<>() {
			Iterator<KvinRecord> batch = Collections.emptyIterator();

			@Override
			public boolean hasNext() {
				if (!batch.hasNext() && records.hasNext()) {
					List<KvinRecord> input = new ArrayList<>(BATCH_SIZE);
					while (input.size() < BATCH_SIZE && records.hasNext()) {
						input.add(records.next());
					}
					List<KvinRecord> encoded = encodeValues(input);
					idStore.flush();
					batch = encoded.iterator();
				}
				return batch.hasNext();
			}

			@Override
			public KvinRecord next() {
				if (!hasNext()) {
					throw new java.util.NoSuchElementException();
				}
				return batch.next();
			}
		};
	}

	/**
	 * Encodes the records, arrays and URIs among the values of the records with IDs, see
	 * {@link Records#encodeWithIds(Object, Map, Map)}, and returns the records with the
	 * encoded values. The IDs of a batch are looked up at once; missing IDs are created, but
	 * not flushed.
	 */
	private List<KvinRecord> encodeValues(List<KvinRecord> records) {
		Set<URI> properties = new HashSet<>();
		Set<URI> resources = new HashSet<>();
		boolean found = false;
		for (KvinRecord record : records) {
			if (Records.hasUris(record.value())) {
				Records.collectUris(record.value(), properties, resources);
				found = true;
			}
		}
		if (!found) {
			return records;
		}
		Map<URI, Long> propertyIds = properties.isEmpty() ? Map.of() : idStore.getIds(properties, IdKind.PROPERTY, true);
		Map<URI, Long> resourceIds = resources.isEmpty() ? Map.of() : idStore.getIds(resources, IdKind.ITEM, true);
		List<KvinRecord> result = new ArrayList<>(records.size());
		for (KvinRecord r : records) {
			result.add(Records.hasUris(r.value())
					? new KvinRecord(r.contextId(), r.itemId(), r.propertyId(), r.time(), r.nanos(), r.seqNr(),
							Records.encodeWithIds(r.value(), propertyIds, resourceIds))
					: r);
		}
		return result;
	}

	private record Series(long contextId, long itemId, long propertyId, URI context, URI item, URI property) {
	}

	/**
	 * The records of the series in their order, fetched from the source one series at a time.
	 */
	private static final class SeriesRecords implements Iterator<KvinRecord>, AutoCloseable {
		private final Kvin source;
		private final Iterator<Series> remaining;
		private Series current;
		private IExtendedIterator<KvinTuple> values = NiceIterator.emptyIterator();

		SeriesRecords(Kvin source, List<Series> series) {
			this.source = source;
			this.remaining = series.iterator();
		}

		@Override
		public boolean hasNext() {
			while (!values.hasNext()) {
				values.close();
				if (!remaining.hasNext()) {
					values = NiceIterator.emptyIterator();
					return false;
				}
				current = remaining.next();
				values = source.fetch(current.item(), current.property(), current.context(), 0);
			}
			return true;
		}

		@Override
		public KvinRecord next() {
			if (!hasNext()) {
				throw new java.util.NoSuchElementException();
			}
			KvinTuple t = values.next();
			return new KvinRecord(current.contextId(), current.itemId(), current.propertyId(), t.time, t.nanos, t.seqNr, t.value);
		}

		@Override
		public void close() {
			values.close();
		}
	}

	private static URI context(URI context) {
		return context == null ? DEFAULT_CONTEXT : context;
	}

	@Override
	public IExtendedIterator<KvinTuple> fetch(URI item, URI property, URI context, long limit) {
		return fetchRows(List.of(item), property == null ? List.of() : List.of(property), context, null, null, limit, 0, null);
	}

	@Override
	public IExtendedIterator<KvinTuple> fetch(URI item, URI property, URI context, long end, long begin,
			long limit, long interval, String op) {
		return fetch(List.of(item), property == null ? List.of() : List.of(property), context, end, begin, limit, interval, op);
	}

	@Override
	public IExtendedIterator<KvinTuple> fetch(List<URI> items, List<URI> properties, URI context, long end,
			long begin, long limit, long interval, String op) {
		return fetchRows(items, properties, context, end, begin, limit, interval, op);
	}

	// not synchronized, so that fetches do not wait for writes; the ID and record stores are thread-safe
	private IExtendedIterator<KvinTuple> fetchRows(List<URI> items, List<URI> properties, URI context,
			Long end, Long begin, long limit, long interval, String op) {
		if (items.isEmpty()) {
			return NiceIterator.emptyIterator();
		}
		Map<Long, URI> itemUris = reverse(idStore.getIds(items, IdKind.ITEM, false));
		URI requestedContext = context(context);
		long contextId = idStore.getId(requestedContext, IdKind.CONTEXT, false);
		if (itemUris.isEmpty() || contextId == 0) {
			return NiceIterator.emptyIterator();
		}
		Map<Long, URI> propertyUris = reverse(idStore.getIds(properties, IdKind.PROPERTY, false));
		if (!properties.isEmpty() && propertyUris.isEmpty()) {
			return NiceIterator.emptyIterator();
		}
		List<Long> itemIds = new ArrayList<>(itemUris.keySet());
		List<Long> propertyIds = new ArrayList<>(propertyUris.keySet());
		IExtendedIterator<KvinRecord> records = end == null
				? recordStore.fetch(itemIds.getFirst(), propertyIds.isEmpty() ? null : propertyIds.getFirst(), contextId, limit)
				: recordStore.fetch(itemIds, propertyIds, contextId, end, begin, limit, interval, op);
		return new NiceIterator<>() {
			final IExtendedIterator<KvinRecord> base = records;
			final int batchSize = properties.isEmpty()
					? (limit > 0 ? (int) Math.min(limit, READ_BATCH_SIZE) : READ_BATCH_SIZE) : 1;
			final Deque<KvinRecord> batch = new ArrayDeque<>();
			// the URIs of the URI values of records, which have IDs of the kind ITEM
			final Map<Long, URI> resourceUris = new HashMap<>();
			long lastItemId;
			long lastPropertyId;
			URI lastItemUri;
			URI lastPropertyUri;
			KvinTuple next;
			boolean closed;

			@Override
			public boolean hasNext() {
				if (next != null) {
					return true;
				}
				if (closed) {
					return false;
				}
				try {
					if (batch.isEmpty()) {
						Set<Long> missing = new HashSet<>();
						Set<Long> resources = new HashSet<>();
						while (batch.size() < batchSize && base.hasNext()) {
							KvinRecord row = base.next();
							batch.addLast(row);
							missing.add(row.propertyId());
							if (row.value() instanceof byte[] bytes && Records.isIdEncoded(bytes)) {
								Records.collectIds(ByteBuffer.wrap(bytes), missing, resources);
							}
						}
						if (batch.isEmpty()) {
							close();
							return false;
						}
						missing.removeAll(propertyUris.keySet());
						resources.removeAll(resourceUris.keySet());
						if (!missing.isEmpty()) {
							propertyUris.putAll(idStore.getUris(missing, IdKind.PROPERTY));
						}
						if (!resources.isEmpty()) {
							resourceUris.putAll(idStore.getUris(resources, IdKind.ITEM));
						}
					}
					KvinRecord row = batch.removeFirst();
					if (lastPropertyUri == null || lastPropertyId != row.propertyId()) {
						lastPropertyUri = propertyUris.get(row.propertyId());
						if (lastPropertyUri == null) {
							throw new IllegalStateException("Unknown URI ID: " + row.propertyId());
						}
						lastPropertyId = row.propertyId();
					}
					if (lastItemUri == null || lastItemId != row.itemId()) {
						lastItemUri = itemUris.get(row.itemId());
						lastItemId = row.itemId();
					}
					Object value = row.value();
					if (value instanceof byte[] bytes && Records.isIdEncoded(bytes)) {
						value = Records.decodeWithIds(ByteBuffer.wrap(bytes), propertyUris::get, resourceUris::get);
					}
					next = new KvinTuple(requestedContext, lastItemUri, lastPropertyUri,
							row.time(), row.nanos(), row.seqNr(), value);
					return true;
				} catch (IOException | RuntimeException e) {
					try {
						close();
					} catch (RuntimeException failure) {
						if (e != failure) {
							e.addSuppressed(failure);
						}
					}
					throw e instanceof IOException io ? new UncheckedIOException(io) : (RuntimeException) e;
				}
			}

			@Override
			public KvinTuple next() {
				if (!hasNext()) {
					throw new java.util.NoSuchElementException();
				}
				KvinTuple result = next;
				next = null;
				return result;
			}

			@Override
			public void close() {
				if (!closed) {
					closed = true;
					batch.clear();
					base.close();
				}
			}
		};
	}

	private static Map<Long, URI> reverse(Map<URI, Long> mappings) {
		Map<Long, URI> result = new HashMap<>();
		mappings.forEach((uri, id) -> result.put(id, uri));
		return result;
	}

	@Override
	public long delete(URI item, URI property, URI context, long end, long begin) {
		long itemId = idStore.getId(item, IdKind.ITEM, false);
		long contextId = idStore.getId(context(context), IdKind.CONTEXT, false);
		Long propertyId = property == null ? null : idStore.getId(property, IdKind.PROPERTY, false);
		if (itemId == 0 || contextId == 0 || (propertyId != null && propertyId == 0)) {
			return 0;
		}
		return recordStore.delete(itemId, propertyId, contextId, end, begin);
	}

	@Override
	public boolean delete(URI item, URI context) {
		long itemId = idStore.getId(item, IdKind.ITEM, false);
		long contextId = idStore.getId(context(context), IdKind.CONTEXT, false);
		return itemId != 0 && contextId != 0 && recordStore.delete(itemId, contextId);
	}

	@Override
	public long delete(URI context) {
		long contextId = idStore.getId(context(context), IdKind.CONTEXT, false);
		return contextId == 0 ? 0 : recordStore.delete(contextId);
	}

	@Override
	public IExtendedIterator<URI> properties(URI item, URI context) {
		long itemId = idStore.getId(item, IdKind.ITEM, false);
		long contextId = idStore.getId(context(context), IdKind.CONTEXT, false);
		if (itemId == 0 || contextId == 0) {
			return NiceIterator.emptyIterator();
		}
		try (IExtendedIterator<Long> properties = recordStore.properties(itemId, contextId)) {
			List<Long> ids = properties.toList();
			Map<Long, URI> uris = idStore.getUris(ids, IdKind.PROPERTY);
			return net.enilink.commons.iterator.WrappedIterator.create(ids.stream().map(uris::get).iterator());
		}
	}

	/**
	 * Removes the values that are older than the retention period of the record store,
	 * and expires old snapshots of the record store, see {@link IcebergRecordStore#cleanUp()}.
	 * Does nothing for record stores other than {@link IcebergRecordStore}. Then expires old
	 * snapshots of the URI-ID tables of an {@link IcebergIdStore}, see
	 * {@link IcebergIdStore#expireSnapshots()}; URI-ID mappings are kept.
	 *
	 * @return the number of removed values
	 */
	public long cleanUp() {
		long removed = recordStore instanceof IcebergRecordStore iceberg ? iceberg.cleanUp() : 0;
		if (idStore instanceof IcebergIdStore ids) {
			ids.expireSnapshots();
		}
		return removed;
	}

	public void createBranch(String branchName) {
		if (recordStore instanceof IcebergRecordStore iceberg) {
			iceberg.createBranch(branchName);
		} else {
			throw new UnsupportedOperationException("Branches require an Iceberg record store");
		}
	}

	@Override
	public IExtendedIterator<URI> descendants(URI item, URI context) {
		return NiceIterator.emptyIterator();
	}

	@Override
	public IExtendedIterator<URI> descendants(URI item, URI context, long limit) {
		return NiceIterator.emptyIterator();
	}

	@Override
	public boolean addListener(KvinListener listener) {
		return false;
	}

	@Override
	public boolean removeListener(KvinListener listener) {
		return false;
	}

	@Override
	public void close() {
		if (cleaner != null) {
			// cancels the next runs; a running cleanup finishes its commit before the stores close
			cleaner.shutdown();
			try {
				if (!cleaner.awaitTermination(10, TimeUnit.SECONDS)) {
					log.info("Waiting for Iceberg cleanup to finish before closing");
					cleaner.awaitTermination(Long.MAX_VALUE, TimeUnit.MILLISECONDS);
				}
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}
		if (owned) {
			try {
				((IcebergIdStore) idStore).close();
			} finally {
				recordStore.close();
			}
		}
	}
}
