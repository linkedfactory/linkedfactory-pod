package io.github.linkedfactory.core.kvin.memtable;

import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.records.KvinRecord;
import io.github.linkedfactory.core.kvin.records.KvinRecordStore;
import io.github.linkedfactory.core.kvin.util.Varint;
import net.enilink.commons.iterator.IExtendedIterator;
import net.enilink.commons.iterator.NiceIterator;
import net.enilink.commons.iterator.WrappedIterator;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.zip.CRC32C;

/**
 * An append-only file of KVIN records with an in-memory index.
 * <p>
 * Each entry starts with the length of its payload, followed by the payload. The payload starts
 * with a kind field. The kinds 0 to 3 are value records, where the kind is the number of leading
 * IDs shared with the previous value record. The kinds 4 to 6 are tombstones of deletes. A value
 * record continues with the IDs that are not shared, the time, the nanoseconds, the sequence
 * number, and the value. When an
 * existing file is opened, the entries are replayed in order, so a tombstone removes only the
 * records written before it.
 * <p>
 * The entries form groups, each closed by a commit entry with the CRC32C checksum of the
 * group's bytes, see {@link #commit()}. A group ends with each delete, after
 * {@link #MAX_GROUP_BYTES}, on {@link #sync()} and on {@link #close()}. Replaying applies the
 * entries of a group only if its checksum matches, and stops at the first group that does not
 * match or is not closed, as after a crash of the operating system that persisted only some of
 * the written pages. The rest of the file is then cleared, so that entries after it are not
 * read again later. Written entries are only persisted by {@link #sync()}, or by the operating
 * system.
 */
public class TableFile implements KvinRecordStore {
	static long LENGTH = 5L * 1024 * 1024;

	/**
	 * Tombstone of a context: kind, context ID.
	 */
	static final int CONTEXT_TOMBSTONE = 4;
	/**
	 * Tombstone of an item in a context: kind, context ID, item ID.
	 */
	static final int ITEM_TOMBSTONE = 5;
	/**
	 * Tombstone of a time range: kind, context ID, item ID, property ID + 1 (0 for all properties),
	 * end and begin as 8-byte values, as times may be negative.
	 */
	static final int RANGE_TOMBSTONE = 6;

	/**
	 * Commit entry that closes a group: kind, CRC32C checksum of the bytes of the group as a
	 * 4-byte value.
	 */
	static final int COMMIT = 7;

	/**
	 * Number of bytes after which a group is closed, so that a damaged byte drops at most the
	 * entries of one group of this size, or of one put.
	 */
	static int MAX_GROUP_BYTES = 64 * 1024;

	Path path;
	RandomAccessFile rafile;
	FileChannel channel;
	MappedByteBuffer buffer;
	// every mapping of the file, as growing the file maps it again; unmapped on close
	private final List<MappedByteBuffer> mappings = new ArrayList<>();
	// read while fetches read the mappings, written by close, so that no fetch reads an unmapped buffer
	private final ReentrantReadWriteLock mappingLock = new ReentrantReadWriteLock();
	private volatile boolean closed;
	// the position up to which the entries are persisted by sync
	private int syncedPosition;
	// whether the length of the file is persisted, which changes when the file is created or grows
	private boolean lengthSynced;
	// the start of the group that the next commit entry closes
	private int groupStart;
	// whether the constructor completed, so that closing commits the written entries
	private boolean opened;
	// sorted by context first, so that all items of a context form one range
	final ConcurrentSkipListMap<ItemWithContext, List<ItemData>> items = new ConcurrentSkipListMap<>();
	// the same entries as items, for fast lookups by writes; guarded by the lock of the file
	private final Map<ItemWithContext, List<ItemData>> itemsByKey = new HashMap<>();

	// the series of the last put, so that the next record of the same series skips the index lookup;
	// cleared by deletes, which may remove the series from the index
	private ItemData lastItemData;
	private long lastItemId;
	private long lastContextId;

	boolean hasPreviousIds = false;
	long previousItemId;
	long previousContextId;
	long previousPropertyId;

	public TableFile(Path path) throws IOException {
		this.path = path;
		boolean readFile = Files.exists(path);
		rafile = new RandomAccessFile(path.toString(), "rw");
		channel = rafile.getChannel();
		long mappedLength = readFile ? Math.max(channel.size(), LENGTH) : LENGTH;
		try {
			buffer = channel.map(FileChannel.MapMode.READ_WRITE, 0, mappedLength);
			mappings.add(buffer);
			if (readFile && channel.size() > 0) {
				reconstructItems(channel.size());
			}
			opened = true;
		} catch (IOException | RuntimeException e) {
			close();
			throw e;
		}
	}

	private void ensureOpen() {
		if (closed) {
			throw new IllegalStateException("Table file is closed: " + path);
		}
	}

	@Override
	public void put(KvinRecord... records) {
		put(Arrays.asList(records));
	}

	@Override
	public void put(Iterable<KvinRecord> records) {
		for (KvinRecord record : records) {
			try {
				put(record);
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
	}

	/**
	 * Appends the record and returns the number of bytes written to the file afterwards.
	 */
	synchronized int put(KvinRecord record) throws IOException {
		ensureOpen();
		int itemLength = compressedIdsLength(record.itemId(), record.contextId(), record.propertyId());
		int keyLength = Varint.calcLengthUnsigned(record.time())
				+ Varint.calcLengthUnsigned(record.nanos())
				+ Varint.calcLengthUnsigned(record.seqNr());
		int valueLength = ((byte[]) record.value()).length;

		ensureCapacity(Varint.MAX_BYTES + itemLength + keyLength + valueLength);

		int recordStart = buffer.position();
		Varint.writeUnsigned(buffer, itemLength + keyLength + valueLength);
		writeCompressedIds(record.itemId(), record.contextId(), record.propertyId());
		// write key (time, nanos, seqNr) directly, no temporary buffer
		Varint.writeUnsigned(buffer, record.time());
		Varint.writeUnsigned(buffer, record.nanos());
		Varint.writeUnsigned(buffer, record.seqNr());
		buffer.put((byte[]) record.value());

		hasPreviousIds = true;
		previousItemId = record.itemId();
		previousContextId = record.contextId();
		previousPropertyId = record.propertyId();

		ItemData itemData = lastItemData;
		if (itemData == null || itemData.propertyId != record.propertyId() || lastItemId != record.itemId()
				|| lastContextId != record.contextId()) {
			itemData = itemData(new ItemWithContext(record.itemId(), record.contextId()), record.propertyId());
			lastItemData = itemData;
			lastItemId = record.itemId();
			lastContextId = record.contextId();
		}
		itemData.add(recordStart, record.time(), record.nanos(), record.seqNr());
		if (buffer.position() - groupStart >= MAX_GROUP_BYTES) {
			commit();
		}
		return buffer.position();
	}

	/**
	 * Closes the group of the entries written since the last commit with a commit entry. Does
	 * nothing if no entries were written.
	 */
	public synchronized void commit() throws IOException {
		ensureOpen();
		int groupEnd = buffer.position();
		if (groupEnd == groupStart) {
			return;
		}
		int crc = checksum(buffer, groupStart, groupEnd);
		int length = Varint.calcLengthUnsigned(COMMIT) + Integer.BYTES;
		ensureCapacity(Varint.MAX_BYTES + length);
		Varint.writeUnsigned(buffer, length);
		Varint.writeUnsigned(buffer, COMMIT);
		buffer.putInt(crc);
		groupStart = buffer.position();
	}

	/**
	 * Grows the mapping of the file if fewer than the given number of bytes are left.
	 */
	private void ensureCapacity(int required) throws IOException {
		if (buffer.remaining() < required) {
			int position = buffer.position();
			long capacity = buffer.capacity();
			while (capacity - position < required) {
				capacity *= 2;
			}
			buffer = channel.map(FileChannel.MapMode.READ_WRITE, 0, capacity);
			// fetches may still read the previous mapping, so it is only unmapped on close
			mappings.add(buffer);
			lengthSynced = false;
			// a new mapping starts at position 0
			buffer.position(position);
		}
	}

	private void writeTombstone(int kind, long contextId, long itemId, long propertyField, long end, long begin) {
		int length = Varint.calcLengthUnsigned(kind) + Varint.calcLengthUnsigned(contextId);
		if (kind != CONTEXT_TOMBSTONE) {
			length += Varint.calcLengthUnsigned(itemId);
		}
		if (kind == RANGE_TOMBSTONE) {
			length += Varint.calcLengthUnsigned(propertyField) + 2 * Long.BYTES;
		}
		try {
			// closes the group of the preceding records, as a delete is a group of its own
			commit();
			ensureCapacity(Varint.MAX_BYTES + length);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
		Varint.writeUnsigned(buffer, length);
		Varint.writeUnsigned(buffer, kind);
		Varint.writeUnsigned(buffer, contextId);
		if (kind != CONTEXT_TOMBSTONE) {
			Varint.writeUnsigned(buffer, itemId);
		}
		if (kind == RANGE_TOMBSTONE) {
			Varint.writeUnsigned(buffer, propertyField);
			buffer.putLong(end);
			buffer.putLong(begin);
		}
		try {
			commit();
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
		// tombstones do not change the IDs that the next value record is compressed against
	}

	@Override
	public IExtendedIterator<KvinRecord> fetch(long itemId, Long propertyId, Long contextId, long limit) {
		return fetch(itemId, propertyId, contextId, Long.MAX_VALUE, 0, limit, 0, null);
	}

	@Override
	public IExtendedIterator<KvinRecord> fetch(long itemId, Long propertyId, Long contextId, long end, long begin,
	                                           long limit, long interval, String op) {
		mappingLock.readLock().lock();
		try {
			ensureOpen();
			return fetchMapped(itemId, propertyId, contextId, end, begin, limit, interval);
		} finally {
			mappingLock.readLock().unlock();
		}
	}

	private IExtendedIterator<KvinRecord> fetchMapped(long itemId, Long propertyId, Long contextId, long end, long begin,
	                                                  long limit, long interval) {
		if (limit <= 0) {
			return NiceIterator.emptyIterator();
		}
		long ctx = contextOrDefault(contextId);
		var itemDataList = items.get(new ItemWithContext(itemId, ctx));
		if (itemDataList == null || itemDataList.isEmpty()) {
			return NiceIterator.emptyIterator();
		}
		List<ItemData> selected = getSelectedItemData(itemDataList, propertyId);
		if (selected.isEmpty()) {
			return NiceIterator.emptyIterator();
		}

		List<KvinRecord> result = new ArrayList<>();
		long remaining = limit;
		long nextTimeThreshold = end;

		for (ItemData itemData : selected) {
			Offsets offsets = sortedOffsets(itemData);
			// the offsets are in ascending order, so the values are read backwards from the newest one up to end
			for (int i = upperBoundOfTime(offsets.a(), 0, offsets.size(), end) - 1; i >= 0; i--) {
				int recordStart = offsets.a()[i];
				long time = readTime(recordStart);
				if (time < begin) {
					break;
				}
				if (interval > 0 && time > nextTimeThreshold) {
					continue;
				}
				int nanos = readNanos(recordStart);
				int seqNr = readSeqNr(recordStart);
				byte[] value = readValue(recordStart);
				result.add(new KvinRecord(ctx, itemId, itemData.propertyId, time, nanos, seqNr, value));
				if (interval > 0) {
					nextTimeThreshold = time - interval;
				}
				if (--remaining == 0) {
					return WrappedIterator.create(result.iterator());
				}
			}
		}
		return WrappedIterator.create(result.iterator());
	}

	@Override
	public synchronized long delete(long itemId, Long propertyId, Long contextId, long end, long begin) {
		ensureOpen();
		lastItemData = null;
		long ctx = contextOrDefault(contextId);
		Long property = propertyId == null || propertyId == -1 ? null : propertyId;
		if (!items.containsKey(new ItemWithContext(itemId, ctx))) {
			return 0;
		}
		writeTombstone(RANGE_TOMBSTONE, ctx, itemId, property == null ? 0 : property + 1, end, begin);
		return removeRange(itemId, property, ctx, end, begin);
	}

	@Override
	public synchronized boolean delete(long itemId, Long contextId) {
		ensureOpen();
		lastItemData = null;
		long ctx = contextOrDefault(contextId);
		if (!items.containsKey(new ItemWithContext(itemId, ctx))) {
			return false;
		}
		writeTombstone(ITEM_TOMBSTONE, ctx, itemId, 0, 0, 0);
		return removeItem(new ItemWithContext(itemId, ctx), null);
	}

	/**
	 * Deletes all records of the context: appends a tombstone and removes the context's range of items from the index.
	 */
	@Override
	public synchronized long delete(Long contextId) {
		ensureOpen();
		lastItemData = null;
		long ctx = contextOrDefault(contextId);
		if (contextRange(ctx).isEmpty()) {
			return 0;
		}
		writeTombstone(CONTEXT_TOMBSTONE, ctx, 0, 0, 0, 0);
		return removeContext(ctx);
	}

	private NavigableMap<ItemWithContext, List<ItemData>> contextRange(long contextId) {
		return items.subMap(new ItemWithContext(Long.MIN_VALUE, contextId), true,
				new ItemWithContext(Long.MAX_VALUE, contextId), true);
	}

	private long removeContext(long contextId) {
		long deleted = 0;
		for (var entry : contextRange(contextId).entrySet()) {
			List<ItemData> itemDataList = entry.getValue();
			synchronized (itemDataList) {
				if (removeItem(entry.getKey(), itemDataList)) {
					for (ItemData itemData : itemDataList) {
						deleted += size(itemData);
					}
				}
			}
		}
		return deleted;
	}

	private long removeRange(long itemId, Long propertyId, long contextId, long end, long begin) {
		var key = new ItemWithContext(itemId, contextId);
		var itemDataList = items.get(key);
		if (itemDataList == null || itemDataList.isEmpty()) {
			return 0;
		}

		List<ItemData> selected = getSelectedItemData(itemDataList, propertyId);
		if (selected.isEmpty()) {
			return 0;
		}

		long deleted = 0;
		synchronized (itemDataList) {
			Iterator<ItemData> it = itemDataList.iterator();
			while (it.hasNext()) {
				ItemData itemData = it.next();
				if (!selected.contains(itemData)) {
					continue;
				}
				deleted += removeByRange(itemData, begin, end);
				if (isEmpty(itemData)) {
					it.remove();
				}
			}
			if (itemDataList.isEmpty()) {
				removeItem(key, itemDataList);
			}
		}
		return deleted;
	}

	/**
	 * Applies a tombstone while the file is read.
	 *
	 * @return <code>false</code> if the tombstone is incomplete or has an unknown kind
	 */
	/**
	 * A tombstone read from the file, applied when its group is complete.
	 */
	private record Tombstone(int kind, long contextId, long itemId, long propertyField, long end, long begin) {
		void apply(TableFile file) {
			switch (kind) {
				case CONTEXT_TOMBSTONE -> file.removeContext(contextId);
				case ITEM_TOMBSTONE -> file.removeItem(new ItemWithContext(itemId, contextId), null);
				default -> file.removeRange(itemId, propertyField == 0 ? null : propertyField - 1, contextId, end, begin);
			}
		}
	}

	/**
	 * A value record read from the file, added to the index when its group is complete.
	 */
	private record PendingRecord(ItemWithContext key, long propertyId, int recordStart, long time, int nanos,
	                             int seqNr) {
	}

	/**
	 * Reads the tombstone after its kind, or returns null if it is invalid.
	 */
	private static Tombstone readTombstone(ByteBuffer bb, int kind, int payloadEnd) {
		long contextId = Varint.readUnsigned(bb);
		if (kind == CONTEXT_TOMBSTONE) {
			return bb.position() > payloadEnd ? null : new Tombstone(kind, contextId, 0, 0, 0, 0);
		}
		long itemId = Varint.readUnsigned(bb);
		if (kind == ITEM_TOMBSTONE) {
			return bb.position() > payloadEnd ? null : new Tombstone(kind, contextId, itemId, 0, 0, 0);
		}
		long propertyField = Varint.readUnsigned(bb);
		if (bb.position() + 2 * Long.BYTES > payloadEnd) {
			return null;
		}
		return new Tombstone(kind, contextId, itemId, propertyField, bb.getLong(), bb.getLong());
	}


	@Override
	public IExtendedIterator<Long> properties(long itemId, Long contextId) {
		var itemDataList = items.get(new ItemWithContext(itemId, contextOrDefault(contextId)));
		if (itemDataList == null || itemDataList.isEmpty()) {
			return NiceIterator.emptyIterator();
		}
		List<Long> properties = new ArrayList<>();
		synchronized (itemDataList) {
			for (ItemData itemData : itemDataList) {
				if (!isEmpty(itemData)) {
					properties.add(itemData.propertyId);
				}
			}
		}
		return WrappedIterator.create(properties.iterator());
	}

	int compressedIdsLength(long itemId, long contextId, long propertyId) {
		int sharedPrefix = sharedPrefix(itemId, contextId, propertyId);
		int length = Varint.calcLengthUnsigned(sharedPrefix);
		if (sharedPrefix < 1) length += Varint.calcLengthUnsigned(itemId);
		if (sharedPrefix < 2) length += Varint.calcLengthUnsigned(contextId);
		if (sharedPrefix < 3) length += Varint.calcLengthUnsigned(propertyId);
		return length;
	}

	void writeCompressedIds(long itemId, long contextId, long propertyId) {
		int sharedPrefix = sharedPrefix(itemId, contextId, propertyId);
		Varint.writeUnsigned(buffer, sharedPrefix);
		if (sharedPrefix < 1) Varint.writeUnsigned(buffer, itemId);
		if (sharedPrefix < 2) Varint.writeUnsigned(buffer, contextId);
		if (sharedPrefix < 3) Varint.writeUnsigned(buffer, propertyId);
	}

	int sharedPrefix(long itemId, long contextId, long propertyId) {
		if (!hasPreviousIds || itemId != previousItemId) return 0;
		if (contextId != previousContextId) return 1;
		if (propertyId != previousPropertyId) return 2;
		return 3;
	}

	public int findIndex(List<ItemData> itemData, long propertyId) {
		int low = 0;
		int high = itemData.size() - 1;
		while (low <= high) {
			int mid = low + ((high - low) / 2);
			long p = itemData.get(mid).propertyId;
			if (p < propertyId) {
				low = mid + 1;
			} else if (p > propertyId) {
				high = mid - 1;
			} else {
				return mid;
			}
		}
		return -(low + 1);
	}

	/**
	 * Closes the file and unmaps it, if supported, see {@link BufferUnmapper}. Waits for
	 * running fetches, and later reads and writes fail.
	 */
	@Override
	public synchronized void close() {
		mappingLock.writeLock().lock();
		try {
			if (closed) {
				return;
			}
			if (opened) {
				// the written entries are complete, so they are kept when the file is opened again
				commit();
			}
			closed = true;
			for (MappedByteBuffer mapping : mappings) {
				BufferUnmapper.unmap(mapping);
			}
			mappings.clear();
			rafile.close();
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		} finally {
			mappingLock.writeLock().unlock();
		}
	}

	public int size() {
		return buffer.capacity();
	}

	/**
	 * Returns the number of bytes written to the file, which is less than the mapped {@link #size()}.
	 */
	public synchronized long length() {
		return buffer.position();
	}

	long contextOrDefault(Long contextId) {
		return contextId != null ? contextId : DEFAULT_CONTEXT;
	}

	List<ItemData> getSelectedItemData(List<ItemData> itemDataList, Long propertyId) {
		// writes may insert the series of a new property into the list at the same time
		synchronized (itemDataList) {
			if (propertyId == null) {
				return new ArrayList<>(itemDataList);
			}
			int index = findIndex(itemDataList, propertyId);
			if (index < 0) {
				return Collections.emptyList();
			}
			return Collections.singletonList(itemDataList.get(index));
		}
	}

	/**
	 * The first <code>size</code> entries of <code>a</code>, which are never changed afterwards.
	 */
	record Offsets(int[] a, int size) {
	}

	/**
	 * Returns the offsets of the series in ascending order of time, nanoseconds and sequence
	 * number. Records that were added out of order are sorted and merged outside the lock of the
	 * series, so that writes to it are not blocked while a large series is merged.
	 */
	Offsets sortedOffsets(ItemData itemData) {
		while (true) {
			int[] sorted;
			int sortedSize;
			int[] unsorted;
			int version;
			synchronized (itemData) {
				if (itemData.unsorted.isEmpty()) {
					return new Offsets(itemData.sorted, itemData.sortedSize);
				}
				sorted = itemData.sorted;
				sortedSize = itemData.sortedSize;
				unsorted = Arrays.copyOf(itemData.unsorted.a, itemData.unsorted.size);
				version = itemData.version;
			}
			int[] merged = merge(sorted, sortedSize, unsorted);
			synchronized (itemData) {
				// another merge or a delete replaced the offsets in the meantime
				if (itemData.version == version) {
					installMerged(itemData, sortedSize, merged, unsorted.length);
					return new Offsets(itemData.sorted, itemData.sortedSize);
				}
			}
		}
	}

	/**
	 * Replaces the offsets of the series with the merged ones, which contain the first
	 * <code>sortedSize</code> sorted and the first <code>unsortedCount</code> unsorted offsets.
	 * The offsets that were appended since are kept, as all of them are after the merged ones.
	 */
	private static void installMerged(ItemData itemData, int sortedSize, int[] merged, int unsortedCount) {
		int appended = itemData.sortedSize - sortedSize;
		int[] result = Arrays.copyOf(merged, merged.length + appended);
		System.arraycopy(itemData.sorted, sortedSize, result, merged.length, appended);
		itemData.sorted = result;
		itemData.sortedSize = result.length;
		itemData.unsorted.removeFirst(unsortedCount);
		itemData.version++;
	}

	/**
	 * Sorts the unsorted offsets and merges them into the first <code>sortedSize</code> sorted
	 * ones. An unsorted record is placed after the sorted records with the same key.
	 */
	private int[] merge(int[] sorted, int sortedSize, int[] unsorted) {
		record Key(long time, int nanos, int seqNr, int offset) {
		}
		Key[] keys = new Key[unsorted.length];
		for (int i = 0; i < unsorted.length; i++) {
			int rs = unsorted[i];
			keys[i] = new Key(readTime(rs), readNanos(rs), readSeqNr(rs), rs);
		}
		// stable, so records with the same key keep the order in which they were written
		Arrays.sort(keys, Comparator.comparingLong(Key::time).thenComparingInt(Key::nanos)
				.thenComparingInt(Key::seqNr));
		int[] result = new int[sortedSize + unsorted.length];
		int src = 0;
		int dst = 0;
		for (Key key : keys) {
			int pos = upperBound(sorted, src, sortedSize, key.time(), key.nanos(), key.seqNr());
			System.arraycopy(sorted, src, result, dst, pos - src);
			dst += pos - src;
			src = pos;
			result[dst++] = key.offset();
		}
		System.arraycopy(sorted, src, result, dst, sortedSize - src);
		return result;
	}

	/**
	 * The index of the first offset in [from, to) whose key is after the given one.
	 */
	private int upperBound(int[] a, int from, int to, long time, int nanos, int seqNr) {
		int low = from;
		int high = to;
		while (low < high) {
			int mid = (low + high) >>> 1;
			if (compareKey(a[mid], time, nanos, seqNr) <= 0) {
				low = mid + 1;
			} else {
				high = mid;
			}
		}
		return low;
	}

	/**
	 * The index of the first offset in [from, to) whose time is after the given one.
	 */
	private int upperBoundOfTime(int[] a, int from, int to, long time) {
		int low = from;
		int high = to;
		while (low < high) {
			int mid = (low + high) >>> 1;
			if (readTime(a[mid]) <= time) {
				low = mid + 1;
			} else {
				high = mid;
			}
		}
		return low;
	}

	/**
	 * Compares the key of the record with the given key.
	 */
	private int compareKey(int recordStart, long time, int nanos, int seqNr) {
		int p = keyStart(recordStart);
		long t = Varint.readUnsigned(buffer, p);
		if (t != time) {
			return Long.compare(t, time);
		}
		p += Varint.firstToLength(buffer.get(p));
		int n = (int) Varint.readUnsigned(buffer, p);
		if (n != nanos) {
			return Integer.compare(n, nanos);
		}
		p += Varint.firstToLength(buffer.get(p));
		return Integer.compare((int) Varint.readUnsigned(buffer, p), seqNr);
	}

	long size(ItemData itemData) {
		synchronized (itemData) {
			return itemData.sortedSize + itemData.unsorted.size;
		}
	}

	boolean isEmpty(ItemData itemData) {
		synchronized (itemData) {
			return itemData.sortedSize == 0 && itemData.unsorted.isEmpty();
		}
	}

	// ---- record navigation from a single start offset ----

	/**
	 * The CRC32C checksum of the bytes from start to end.
	 */
	static int checksum(ByteBuffer buffer, int start, int end) {
		CRC32C crc = new CRC32C();
		crc.update(buffer.duplicate().limit(end).position(start));
		return (int) crc.getValue();
	}

	/**
	 * Closes the current group and persists the entries written since the last sync, and the
	 * length of the file if it changed. Entries can be written while the sync waits for the
	 * disk; they are persisted by the next sync.
	 */
	public void sync() throws IOException {
		MappedByteBuffer mapping;
		int from;
		int to;
		boolean syncLength;
		synchronized (this) {
			ensureOpen();
			commit();
			mapping = buffer;
			from = syncedPosition;
			to = buffer.position();
			syncLength = !lengthSynced;
		}
		// prevents that close unmaps the buffer while it is forced
		mappingLock.readLock().lock();
		try {
			ensureOpen();
			if (to > from) {
				mapping.force(from, to - from);
			}
			if (syncLength) {
				channel.force(true);
			}
		} finally {
			mappingLock.readLock().unlock();
		}
		synchronized (this) {
			syncedPosition = Math.max(syncedPosition, to);
			// unless the file grew in the meantime, which maps it again
			if (syncLength && mapping == buffer) {
				lengthSynced = true;
			}
		}
	}

	/**
	 * The number of written bytes that no commit entry closes yet, for tests.
	 */
	synchronized int uncommittedBytes() {
		return buffer.position() - groupStart;
	}

	/**
	 * The position up to which the entries are persisted by {@link #sync()}, for tests.
	 */
	synchronized int syncedPosition() {
		return syncedPosition;
	}

	/**
	 * The number of written bytes that are not persisted by {@link #sync()}, for tests.
	 */
	synchronized int unsyncedBytes() {
		return lengthSynced ? buffer.position() - syncedPosition : buffer.position();
	}

	/**
	 * Clears the bytes after the last valid entry if any of them is set, so that entries after
	 * an incomplete one are not read when the file is opened again after new entries.
	 */
	private void clearAfter(int position, long dataLength) {
		int end = (int) Math.min(dataLength, buffer.capacity());
		int set = -1;
		for (int i = position; i < end; i++) {
			if (buffer.get(i) != 0) {
				set = i;
				break;
			}
		}
		if (set < 0) {
			return;
		}
		for (int i = set; i < end; i++) {
			buffer.put(i, (byte) 0);
		}
		buffer.force(set, end - set);
	}

	private int payloadStart(int recordStart) {
		return recordStart + Varint.firstToLength(buffer.get(recordStart));
	}

	private int payloadEnd(int recordStart) {
		int p = payloadStart(recordStart);
		long len = Varint.readUnsigned(buffer, recordStart);
		return p + (int) len;
	}

	private int keyStart(int recordStart) {
		int p = payloadStart(recordStart);
		long sharedPrefix = Varint.readUnsigned(buffer, p);
		p += Varint.firstToLength(buffer.get(p));
		if (sharedPrefix < 1) p += Varint.firstToLength(buffer.get(p));
		if (sharedPrefix < 2) p += Varint.firstToLength(buffer.get(p));
		if (sharedPrefix < 3) p += Varint.firstToLength(buffer.get(p));
		return p;
	}

	long readTime(int recordStart) {
		return Varint.readUnsigned(buffer, keyStart(recordStart));
	}

	int readNanos(int recordStart) {
		int ks = keyStart(recordStart);
		return (int) Varint.readUnsigned(buffer, ks + Varint.firstToLength(buffer.get(ks)));
	}

	/**
	 * The position of the sequence number, after the time and the nanoseconds.
	 */
	private int seqNrStart(int recordStart) {
		int ks = keyStart(recordStart);
		int p = ks + Varint.firstToLength(buffer.get(ks));
		return p + Varint.firstToLength(buffer.get(p));
	}

	int readSeqNr(int recordStart) {
		return (int) Varint.readUnsigned(buffer, seqNrStart(recordStart));
	}

	byte[] readValue(int recordStart) {
		int seqPos = seqNrStart(recordStart);
		int valueStart = seqPos + Varint.firstToLength(buffer.get(seqPos));
		int valueLength = payloadEnd(recordStart) - valueStart;
		byte[] value = new byte[valueLength];
		buffer.get(valueStart, value);
		return value;
	}

	/**
	 * Removes the offsets of the records in the time range [begin, end] and returns their number.
	 * Merges the unsorted offsets first, so that the removed ones form one range.
	 */
	long removeByRange(ItemData itemData, long begin, long end) {
		synchronized (itemData) {
			if (!itemData.unsorted.isEmpty()) {
				int[] unsorted = Arrays.copyOf(itemData.unsorted.a, itemData.unsorted.size);
				installMerged(itemData, itemData.sortedSize, merge(itemData.sorted, itemData.sortedSize, unsorted),
						unsorted.length);
			}
			int[] sorted = itemData.sorted;
			int size = itemData.sortedSize;
			int from = begin == Long.MIN_VALUE ? 0 : upperBoundOfTime(sorted, 0, size, begin - 1);
			int to = upperBoundOfTime(sorted, from, size, end);
			int removed = to - from;
			if (removed == 0) {
				return 0;
			}
			// a new array, as fetches may still read the current one
			int[] remaining = new int[size - removed];
			System.arraycopy(sorted, 0, remaining, 0, from);
			System.arraycopy(sorted, to, remaining, from, size - to);
			itemData.sorted = remaining;
			itemData.sortedSize = remaining.length;
			if (remaining.length > 0) {
				int last = remaining[remaining.length - 1];
				itemData.lastTime = readTime(last);
				itemData.lastNanos = readNanos(last);
				itemData.lastSeqNr = readSeqNr(last);
			}
			itemData.version++;
			return removed;
		}
	}

	/**
	 * Replays the complete groups of the file and clears the bytes after them.
	 */
	void reconstructItems(long dataLength) {
		ByteBuffer bb = buffer.duplicate();
		bb.position(0);
		// the end of the last complete group, where new entries are appended
		int validEnd = 0;
		// the entries of the current group, and the IDs that its records are compressed against
		List<Object> pending = new ArrayList<>();
		long itemIdState = previousItemId, contextIdState = previousContextId, propertyIdState = previousPropertyId;
		boolean hasIdsState = hasPreviousIds;

		while (bb.position() < dataLength) {
			if (bb.get(bb.position()) == 0) {
				break;
			}
			int entryStart = bb.position();
			try {
				long lengthValue = Varint.readUnsigned(bb);
				if (lengthValue <= 0 || lengthValue > Integer.MAX_VALUE) {
					break;
				}
				int payloadEnd = bb.position() + (int) lengthValue;
				if (payloadEnd < bb.position() || payloadEnd > dataLength) {
					break;
				}
				long kind = Varint.readUnsigned(bb);
				if (kind == COMMIT) {
					if (bb.position() + Integer.BYTES != payloadEnd
							|| bb.getInt() != checksum(bb, validEnd, entryStart)) {
						break;
					}
					for (Object entry : pending) {
						if (entry instanceof PendingRecord r) {
							addRange(r.key(), r.propertyId(), r.recordStart(), r.time(), r.nanos(), r.seqNr());
						} else {
							((Tombstone) entry).apply(this);
						}
					}
					pending.clear();
					previousItemId = itemIdState;
					previousContextId = contextIdState;
					previousPropertyId = propertyIdState;
					hasPreviousIds = hasIdsState;
					validEnd = payloadEnd;
				} else if (kind > 3) {
					Tombstone tombstone = kind > RANGE_TOMBSTONE ? null : readTombstone(bb, (int) kind, payloadEnd);
					if (tombstone == null) {
						break;
					}
					pending.add(tombstone);
				} else {
					int sharedPrefix = (int) kind;
					long itemId = sharedPrefix < 1 ? Varint.readUnsigned(bb) : itemIdState;
					long contextId = sharedPrefix < 2 ? Varint.readUnsigned(bb) : contextIdState;
					long propertyId = sharedPrefix < 3 ? Varint.readUnsigned(bb) : propertyIdState;
					// validate that the key can be parsed
					long time = Varint.readUnsigned(bb);
					long nanos = Varint.readUnsigned(bb);
					if (nanos > KvinTuple.NANOS_MAX_VALUE) {
						break;
					}
					long seqNr = Varint.readUnsigned(bb);
					if (bb.position() > payloadEnd) {
						break;
					}
					pending.add(new PendingRecord(new ItemWithContext(itemId, contextId), propertyId, entryStart,
							time, (int) nanos, (int) seqNr));
					hasIdsState = true;
					itemIdState = itemId;
					contextIdState = contextId;
					propertyIdState = propertyId;
				}
				bb.position(payloadEnd);
			} catch (RuntimeException e) {
				break;
			}
		}
		buffer.position(validEnd);
		groupStart = validEnd;
		clearAfter(validEnd, dataLength);
	}


	/**
	 * Removes the item from both indexes if it has the given series, or any series if
	 * <code>itemDataList</code> is null.
	 */
	private boolean removeItem(ItemWithContext key, List<ItemData> itemDataList) {
		boolean removed = itemDataList == null ? items.remove(key) != null : items.remove(key, itemDataList);
		if (removed) {
			itemsByKey.remove(key);
		}
		return removed;
	}

	void addRange(ItemWithContext icp, long propertyId, int recordStart, long time, int nanos, int seqNr) {
		itemData(icp, propertyId).add(recordStart, time, nanos, seqNr);
	}

	/**
	 * Returns the series of the property of the item, adding it to the index if required. Only
	 * deletes remove series from the index, and they do not run at the same time as writes.
	 */
	private ItemData itemData(ItemWithContext icp, long propertyId) {
		var itemDataList = itemsByKey.get(icp);
		if (itemDataList == null) {
			itemDataList = new ArrayList<>();
			items.put(icp, itemDataList);
			itemsByKey.put(icp, itemDataList);
		}
		synchronized (itemDataList) {
			int index = findIndex(itemDataList, propertyId);
			if (index >= 0) {
				return itemDataList.get(index);
			}
			ItemData itemData = new ItemData(propertyId);
			itemDataList.add(-index - 1, itemData);
			return itemData;
		}
	}

	static class ItemWithContext implements Comparable<ItemWithContext> {
		final long itemId;
		final long contextId;

		ItemWithContext(long itemId, long contextId) {
			this.itemId = itemId;
			this.contextId = contextId;
		}

		@Override
		public int compareTo(ItemWithContext o) {
			int c = Long.compare(contextId, o.contextId);
			return c != 0 ? c : Long.compare(itemId, o.itemId);
		}

		@Override
		public boolean equals(Object o) {
			if (this == o) return true;
			if (!(o instanceof ItemWithContext iwc)) return false;
			return itemId == iwc.itemId && contextId == iwc.contextId;
		}

		@Override
		public int hashCode() {
			long h = itemId * 31 + contextId;
			return Long.hashCode(h);
		}
	}

	/**
	 * The offsets of the records of one series. All fields are guarded by the monitor of the
	 * object.
	 */
	public static class ItemData {
		private static final int[] NO_OFFSETS = new int[0];

		final long propertyId;
		/**
		 * The first {@link #sortedSize} entries are in ascending order of time, nanoseconds and
		 * sequence number. New records are appended in place, and the existing entries are never
		 * changed, so that fetches can read them without the lock. A merge or a delete replaces
		 * the array.
		 */
		int[] sorted = NO_OFFSETS;
		int sortedSize;
		// the key of the last sorted record
		long lastTime;
		int lastNanos;
		int lastSeqNr;
		/**
		 * Records that are before the last sorted record, in the order in which they were written.
		 */
		final OffsetList unsorted = new OffsetList(0);
		// changed whenever the sorted array is replaced, so that a merge outside the lock detects conflicts
		int version;

		ItemData(long propertyId) {
			this.propertyId = propertyId;
		}

		/**
		 * Appends the record to the sorted offsets if it is not before the last one, which is the
		 * usual case, or adds it to the unsorted offsets.
		 */
		synchronized void add(int recordStart, long time, int nanos, int seqNr) {
			if (sortedSize > 0 && compareKeys(time, nanos, seqNr, lastTime, lastNanos, lastSeqNr) < 0) {
				unsorted.add(recordStart);
				return;
			}
			if (sortedSize == sorted.length) {
				sorted = Arrays.copyOf(sorted, sortedSize + (sortedSize >> 1) + 8);
			}
			sorted[sortedSize++] = recordStart;
			lastTime = time;
			lastNanos = nanos;
			lastSeqNr = seqNr;
		}

		private static int compareKeys(long time, int nanos, int seqNr, long otherTime, int otherNanos,
		                               int otherSeqNr) {
			int c = Long.compare(time, otherTime);
			if (c == 0) {
				c = Integer.compare(nanos, otherNanos);
			}
			return c != 0 ? c : Integer.compare(seqNr, otherSeqNr);
		}
	}

	/**
	 * Growable primitive int list – stores one record-start offset per record.
	 */
	static final class OffsetList {
		int[] a;
		int size;

		OffsetList(int capacity) {
			a = new int[capacity];
		}

		void add(int v) {
			if (size == a.length) {
				a = Arrays.copyOf(a, size + (size >> 1) + 1);
			}
			a[size++] = v;
		}

		/**
		 * Removes the first <code>count</code> entries.
		 */
		void removeFirst(int count) {
			System.arraycopy(a, count, a, 0, size - count);
			size -= count;
		}

		boolean isEmpty() {
			return size == 0;
		}
	}
}