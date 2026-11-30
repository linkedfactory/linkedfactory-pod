/*
 * Copyright (c) 2022 Fraunhofer IWU.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.linkedfactory.core.kvin.leveldb;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.util.concurrent.Striped;
import io.github.linkedfactory.core.kvin.Data;
import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinException;
import io.github.linkedfactory.core.kvin.KvinListener;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.Record;
import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.util.AggregatingIterator;
import io.github.linkedfactory.core.kvin.util.Values;
import io.github.linkedfactory.core.kvin.util.Varint;
import net.enilink.commons.iterator.IExtendedIterator;
import net.enilink.commons.iterator.NiceIterator;
import net.enilink.commons.iterator.WrappedIterator;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.iq80.leveldb.CompressionType;
import org.iq80.leveldb.DB;
import org.iq80.leveldb.DBIterator;
import org.iq80.leveldb.Options;
import org.iq80.leveldb.WriteBatch;
import org.iq80.leveldb.WriteOptions;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.iq80.leveldb.impl.Iq80DBFactory.factory;

/**
 * Indirect mapping of URIs -> IDs and (context, item, property, time, sequence-nr) -> value.
 * <p>
 * The keys of the values database start with the context ID, followed by the IDs of
 * item and property, so that all values of a context are stored next to each other.
 * They continue with the time, the nanoseconds, and the sequence number. The layout is identified
 * by {@link #FORMAT_VERSION}. A store without this marker or with another version cannot be opened.
 * <p>
 * The URI-ID mappings are kept in the ids database of the store, together with the format
 * version, or in an external {@link IdStore}; the format version is then kept in the file
 * {@value #EXTERNAL_IDS_FORMAT_FILE}.
 */
public class KvinLevelDb extends KvinLevelDbBase implements Kvin {
	/**
	 * The version of the storage format: keys of the values database start with
	 * context, item, and property IDs, followed by time, nanoseconds, and sequence number.
	 */
	public static final int FORMAT_VERSION = 3;

	/**
	 * The key of the format version in the ids database. The prefix 0 is not used by any {@link EntryType}.
	 */
	static final byte[] FORMAT_VERSION_KEY = "\0formatVersion".getBytes(StandardCharsets.UTF_8);

	/**
	 * The file with the format version of a store with an external ID store.
	 */
	static final String EXTERNAL_IDS_FORMAT_FILE = "format-external-ids";

	/**
	 * Number of tuples of a put whose IDs are looked up together.
	 */
	static final int ID_BATCH_SIZE = 4096;

	private static final int DELETE_BATCH_SIZE = 100000;
	private static final int MAX_VALUES_BATCH_SIZE = 1000000;

	/**
	 * Cache key for URI -> ID mappings.
	 */
	protected record UriKey(String uri, int entryType) {
	}

	/**
	 * Cache key for (item, context, property) -> ID mappings.
	 */
	protected record ScpKey(String item, String context, String property) {
	}

	protected final Striped<ReadWriteLock> locks = Striped.readWriteLock(64);

	// IDs never change, so the caches are never invalidated
	protected final Cache<UriKey, byte[]> uriToIdCache = CacheBuilder.newBuilder().maximumSize(20000).build();
	protected final Cache<ScpKey, byte[]> scpToIdCache = CacheBuilder.newBuilder().maximumSize(20000).build();

	// the URI-ID mappings, and the own mappings unless they are external
	protected final IdStore idStore;
	protected final LevelDbIdStore ownIds;
	protected final DB values;
	protected final Set<KvinListener> listeners = new CopyOnWriteArraySet<>();

	// with an external ID store, the items with values in this store by URI, for descendants();
	// items whose values are deleted are kept
	private final ConcurrentSkipListMap<String, byte[]> itemsByUri = new ConcurrentSkipListMap<>();
	private final Set<URI> indexedItems = ConcurrentHashMap.newKeySet();

	/**
	 * Opens the store in the given directory with its own URI-ID mappings, creating it if
	 * required.
	 */
	public KvinLevelDb(File path) {
		this(path, null);
	}

	/**
	 * Opens the store in the given directory, creating it if required, with the URI-ID
	 * mappings of the given ID store. The store creates the IDs of new URIs in the ID store and
	 * flushes it before a put returns, but does not close it. Several stores may share an ID
	 * store, so that their values have the same IDs. URIs that values refer to get the IDs of
	 * items. Without an ID store, the store keeps its own mappings in its directory.
	 * <p>
	 * A directory is always opened in the same way: with own mappings, or with the external
	 * ID store it was written with.
	 *
	 * @throws KvinException if the directory has own mappings and an ID store is given, or if
	 *                       it was written with an external ID store and none is given
	 */
	public KvinLevelDb(File path, IdStore idStore) {
		File idsDirectory = new File(path, "ids");
		File externalFormat = new File(path, EXTERNAL_IDS_FORMAT_FILE);
		if (idStore != null && idsDirectory.exists()) {
			executor.shutdown();
			throw new KvinException("The LevelDB store at " + path + " has its own URI-ID mappings");
		}
		if (idStore == null && externalFormat.exists()) {
			executor.shutdown();
			throw new KvinException("The LevelDB store at " + path + " was written with an external ID store");
		}
		LevelDbIdStore openedIds = null;
		DB openedValues = null;
		try {
			if (idStore == null) {
				openedIds = new LevelDbIdStore(idsDirectory, createOptions(false));
			}
			openedValues = factory.open(new File(path, "values"), createOptions(true));
			if (openedIds != null) {
				checkFormatVersion(path, openedIds.db(), openedValues);
			} else {
				checkFormatVersion(path, externalFormat, openedValues);
			}
		} catch (IOException | RuntimeException e) {
			closeQuietly(openedValues, e);
			if (openedIds != null) {
				try {
					openedIds.close();
				} catch (RuntimeException closeFailure) {
					e.addSuppressed(closeFailure);
				}
			}
			executor.shutdown();
			throw e instanceof KvinException ke ? ke : new KvinException(e);
		}
		this.ownIds = openedIds;
		this.idStore = idStore != null ? idStore : openedIds;
		values = openedValues;
		if (ownIds == null) {
			indexItems();
		}
	}

	/**
	 * Writes the format version to an empty store or verifies the version of an existing store.
	 *
	 * @throws KvinException if the store is not empty and has no or another format version
	 */
	private static void checkFormatVersion(File path, DB ids, DB values) {
		byte[] versionBytes = ids.get(FORMAT_VERSION_KEY);
		if (versionBytes == null) {
			if (!isEmpty(ids) || !isEmpty(values)) {
				throw new KvinException("The LevelDB store at " + path + " has no format version. "
						+ "It was created by an earlier version and has to be recreated.");
			}
			ids.put(FORMAT_VERSION_KEY, formatVersionBytes(), new WriteOptions().sync(true));
		} else {
			checkFormatVersion(path, versionBytes);
		}
	}

	/**
	 * Writes the format version of a store with an external ID store to the given file, or
	 * verifies it.
	 */
	private static void checkFormatVersion(File path, File file, DB values) throws IOException {
		if (!file.exists()) {
			if (!isEmpty(values)) {
				throw new KvinException("The LevelDB store at " + path + " has no format version. "
						+ "It was created by an earlier version and has to be recreated.");
			}
			try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.CREATE_NEW,
					StandardOpenOption.WRITE)) {
				channel.write(ByteBuffer.wrap(formatVersionBytes()));
				channel.force(true);
			}
		} else {
			checkFormatVersion(path, Files.readAllBytes(file.toPath()));
		}
	}

	private static byte[] formatVersionBytes() {
		byte[] bytes = new byte[Integer.BYTES];
		ByteBuffer.wrap(bytes).order(BYTE_ORDER).putInt(FORMAT_VERSION);
		return bytes;
	}

	private static void checkFormatVersion(File path, byte[] versionBytes) {
		int version = versionBytes.length == Integer.BYTES ?
				ByteBuffer.wrap(versionBytes).order(BYTE_ORDER).getInt() : -1;
		if (version != FORMAT_VERSION) {
			throw new KvinException("The LevelDB store at " + path + " has the unsupported format version "
					+ version + ", expected " + FORMAT_VERSION + ".");
		}
	}

	private static boolean isEmpty(DB db) {
		try (DBIterator it = db.iterator()) {
			it.seekToFirst();
			return !it.hasNext();
		}
	}

	private static void closeQuietly(DB db, Exception cause) {
		if (db != null) {
			try {
				db.close();
			} catch (IOException | RuntimeException e) {
				cause.addSuppressed(e);
			}
		}
	}

	/**
	 * Returns true if the directory has the URI-ID mappings of a store that was opened
	 * without an external ID store.
	 */
	public static boolean hasOwnIds(File path) {
		return new File(path, "ids").exists();
	}

	/**
	 * Returns the own URI-ID mappings, or null if the store uses an external ID store.
	 */
	public LevelDbIdStore getOwnIdStore() {
		return ownIds;
	}

	// open the LevelDB instance
	protected Options createOptions(boolean timeSeries) {
		Options options = new Options();
		options.createIfMissing(true);
		// set compression type
		options.compressionType(CompressionType.SNAPPY);
		// can be increased for write performance
		options.writeBufferSize(options.writeBufferSize() * 4);

		// default is 4096
		options.blockSize(4096 * 2);

		if (timeSeries) {
			// default is 16
			options.blockRestartInterval(64);
			//      options.reverseOrdering(true)
			//      options.timeSeriesMode(true)
		}

		return options;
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
	 * The kind of IDs in an external ID store for the given type of mapping.
	 */
	private static IdKind kind(EntryType entryType) {
		return switch (entryType) {
			case SubjectToId, ResourceToId -> IdKind.ITEM;
			case PropertyToId -> IdKind.PROPERTY;
			case ContextToId -> IdKind.CONTEXT;
		};
	}

	private long lookupId(URI uri, EntryType entryType, boolean create) {
		return ownIds != null ? ownIds.getId(uri, entryType, create) : idStore.getId(uri, kind(entryType), create);
	}

	private static byte[] idBytes(long id) {
		byte[] bytes = new byte[Varint.calcLengthUnsigned(id)];
		Varint.writeUnsigned(bytes, 0, id);
		return bytes;
	}

	/**
	 * Returns the ID of the URI, or null if it has none and <code>generate</code> is false.
	 * New IDs are written by {@link #flushIds()}.
	 */
	protected byte[] toId(URI uri, EntryType entryType, boolean generate) {
		UriKey cacheKey = new UriKey(uri.toString(), entryType.id());
		byte[] idBytes = uriToIdCache.getIfPresent(cacheKey);
		if (idBytes != null) {
			return idBytes;
		}
		long id = lookupId(uri, entryType, false);
		if (id == 0 && generate) {
			ReentrantReadWriteLock lock = lockFor(uri);
			boolean hadReadLock = acquireWriteLock(lock);
			try {
				// another thread may have created the ID in the meantime
				id = lookupId(uri, entryType, false);
				if (id == 0) {
					id = lookupId(uri, entryType, true);
					if (entryType == EntryType.SubjectToId) {
						for (KvinListener l : listeners) {
							l.entityCreated(uri);
						}
					}
				}
			} finally {
				releaseWriteLock(lock, hadReadLock);
			}
		}
		if (id == 0) {
			return null;
		}
		idBytes = idBytes(id);
		uriToIdCache.put(cacheKey, idBytes);
		return idBytes;
	}

	/**
	 * Looks up the IDs of the URIs of the tuples together and creates the missing ones, so that
	 * the IDs of the following puts are found in the cache. An external ID store may look up
	 * several URIs much faster than one at a time.
	 */
	private void resolveIds(List<KvinTuple> tuples) {
		Set<URI> contexts = new LinkedHashSet<>(), items = new LinkedHashSet<>(), properties = new LinkedHashSet<>();
		for (KvinTuple tuple : tuples) {
			contexts.add(contextOrDefault(tuple.context));
			items.add(tuple.item);
			properties.add(tuple.property);
		}
		resolveIds(contexts, EntryType.ContextToId);
		resolveIds(items, EntryType.SubjectToId);
		resolveIds(properties, EntryType.PropertyToId);
	}

	private void resolveIds(Set<URI> uris, EntryType entryType) {
		List<URI> missing = new ArrayList<>();
		for (URI uri : uris) {
			if (uriToIdCache.getIfPresent(new UriKey(uri.toString(), entryType.id())) == null) {
				missing.add(uri);
			}
		}
		if (missing.isEmpty()) {
			return;
		}
		Map<URI, Long> found = new HashMap<>(lookupIds(missing, entryType, false));
		List<URI> unknown = missing.stream().filter(uri -> !found.containsKey(uri)).toList();
		if (!unknown.isEmpty()) {
			if (entryType == EntryType.SubjectToId) {
				// the locks ensure that each new item is reported once
				List<ReentrantReadWriteLock> itemLocks = new ArrayList<>();
				locks.bulkGet(unknown).forEach(lock -> itemLocks.add((ReentrantReadWriteLock) lock));
				itemLocks.forEach(lock -> lock.writeLock().lock());
				try {
					Map<URI, Long> existing = lookupIds(unknown, entryType, false);
					List<URI> created = unknown.stream().filter(uri -> !existing.containsKey(uri)).toList();
					found.putAll(existing);
					found.putAll(lookupIds(created, entryType, true));
					for (URI item : created) {
						for (KvinListener l : listeners) {
							l.entityCreated(item);
						}
					}
				} finally {
					itemLocks.forEach(lock -> lock.writeLock().unlock());
				}
			} else {
				found.putAll(lookupIds(unknown, entryType, true));
			}
		}
		found.forEach((uri, id) -> uriToIdCache.put(new UriKey(uri.toString(), entryType.id()), idBytes(id)));
	}

	private Map<URI, Long> lookupIds(List<URI> uris, EntryType entryType, boolean create) {
		if (uris.isEmpty()) {
			return Map.of();
		}
		if (ownIds != null) {
			Map<URI, Long> result = new HashMap<>();
			for (URI uri : uris) {
				long id = ownIds.getId(uri, entryType, create);
				if (id != 0) {
					result.put(uri, id);
				}
			}
			return result;
		}
		return idStore.getIds(uris, kind(entryType), create);
	}

	/**
	 * Writes the new IDs, before a put returns.
	 */
	private void flushIds() {
		idStore.flush();
	}

	/**
	 * Adds the item to the index of items by URI, if the store has an external ID store.
	 */
	private void indexItem(URI item) {
		if (ownIds == null && indexedItems.add(item)) {
			byte[] id = toId(item, EntryType.SubjectToId, false);
			if (id != null) {
				itemsByUri.put(item.toString(), id);
			}
		}
	}

	/**
	 * Adds the items of the values database to the index of items by URI, by seeking from one
	 * item to the next.
	 */
	private void indexItems() {
		Map<Long, byte[]> itemIds = new HashMap<>();
		try (DBIterator it = values.iterator()) {
			it.seekToFirst();
			while (it.hasNext()) {
				byte[] key = it.next().getKey();
				ByteBuffer bb = ByteBuffer.wrap(key);
				int contextLength = Varint.firstToLength(bb.get(0));
				long contextId = Varint.readUnsigned(bb);
				int itemLength = Varint.firstToLength(bb.get(contextLength));
				long itemId = Varint.readUnsigned(bb);
				itemIds.putIfAbsent(itemId, Arrays.copyOfRange(key, contextLength, contextLength + itemLength));
				// the first key after all keys of the item in the context
				byte[] next = new byte[contextLength + Varint.calcLengthUnsigned(itemId + 1)];
				ByteBuffer nextBuffer = ByteBuffer.wrap(next);
				Varint.writeUnsigned(nextBuffer, contextId);
				Varint.writeUnsigned(nextBuffer, itemId + 1);
				it.seek(next);
			}
		}
		if (itemIds.isEmpty()) {
			return;
		}
		Map<Long, URI> uris = idStore.getUris(itemIds.keySet(), IdKind.ITEM);
		uris.forEach((id, uri) -> {
			indexedItems.add(uri);
			itemsByUri.put(uri.toString(), itemIds.get(id));
		});
	}

	public URI contextOrDefault(URI context) {
		return context == null ? Kvin.DEFAULT_CONTEXT : context;
	}

	public byte[] toId(URI item, URI property, URI context, boolean generate) {
		ScpKey cacheKey = new ScpKey(item.toString(), contextOrDefault(context).toString(), property.toString());
		byte[] id = scpToIdCache.getIfPresent(cacheKey);
		if (id != null) {
			return id;
		}
		byte[] itemId = toId(item, EntryType.SubjectToId, generate);
		if (itemId == null) {
			return null;
		}
		byte[] contextId = toId(contextOrDefault(context), EntryType.ContextToId, generate);
		if (contextId == null) {
			return null;
		}
		byte[] propertyId = toId(property, EntryType.PropertyToId, generate);
		if (propertyId != null) {
			id = new byte[contextId.length + itemId.length + propertyId.length];

			System.arraycopy(contextId, 0, id, 0, contextId.length);
			System.arraycopy(itemId, 0, id, contextId.length, itemId.length);
			System.arraycopy(propertyId, 0, id, contextId.length + itemId.length, propertyId.length);

			scpToIdCache.put(cacheKey, id);
		}
		return id;
	}

	/**
	 * Returns the URIs of the IDs, without the IDs that are unknown. An external ID store
	 * resolves them with one lookup.
	 */
	Map<Long, URI> toUris(Collection<Long> ids, EntryType entryType) {
		Map<Long, URI> uris = new HashMap<>();
		if (ownIds != null) {
			for (long id : ids) {
				URI uri = ownIds.getUri(id, entryType);
				if (uri != null) {
					uris.put(id, uri);
				}
			}
			return uris;
		}
		try {
			uris.putAll(idStore.getUris(ids, kind(entryType)));
		} catch (IllegalStateException e) {
			// an unknown ID; the others are looked up one by one
			for (long id : ids) {
				try {
					uris.put(id, idStore.getUri(id, kind(entryType)));
				} catch (IllegalStateException unknown) {
					// the ID is unknown
				}
			}
		}
		uris.values().removeIf(Objects::isNull);
		return uris;
	}

	/**
	 * Returns the URI for the given ID.
	 *
	 * @return the URI or <code>null</code> if the ID is unknown
	 */
	public URI toUri(byte[] id, EntryType entryType) {
		long value = Varint.readUnsigned(ByteBuffer.wrap(id));
		if (ownIds != null) {
			return ownIds.getUri(value, entryType);
		}
		try {
			return idStore.getUri(value, kind(entryType));
		} catch (IllegalStateException e) {
			// the ID is unknown
			return null;
		}
	}

	@Override
	public boolean delete(URI item, URI context) {
		byte[] contextId = toId(contextOrDefault(context), EntryType.ContextToId, false);
		byte[] itemId = toId(item, EntryType.SubjectToId, false);
		if (itemId == null || contextId == null) {
			return false;
		}
		byte[] prefix = new byte[contextId.length + itemId.length];
		System.arraycopy(contextId, 0, prefix, 0, contextId.length);
		System.arraycopy(itemId, 0, prefix, contextId.length, itemId.length);
		return deleteByPrefix(prefix) > 0;
	}

	/**
	 * Deletes all values of the context with one range scan, as the context ID is the leading part of the keys.
	 */
	@Override
	public long delete(URI context) {
		byte[] contextId = toId(contextOrDefault(context), EntryType.ContextToId, false);
		return contextId == null ? 0L : deleteByPrefix(contextId);
	}

	/**
	 * Deletes all values whose keys start with the given prefix.
	 *
	 * @return the number of deleted values
	 */
	private long deleteByPrefix(byte[] prefix) {
		long count = 0L;
		WriteBatch batch = null;
		try (DBIterator it = values.iterator()) {
			it.seek(prefix);
			while (it.hasNext()) {
				byte[] key = it.next().getKey();
				if (!startsWith(key, prefix)) {
					break;
				}
				if (batch == null) {
					batch = values.createWriteBatch();
				}
				count += 1;
				batch.delete(key);
				if (count % DELETE_BATCH_SIZE == 0) {
					values.write(batch, new WriteOptions().sync(false));
					closeUnchecked(batch);
					batch = null;
				}
			}
			if (batch != null) {
				values.write(batch, new WriteOptions().sync(false));
			}
		} finally {
			if (batch != null) {
				closeUnchecked(batch);
			}
		}
		return count;
	}

	@Override
	public long delete(URI item, URI property, URI context, long end, long begin) {
		ReentrantReadWriteLock lock = lockFor(item);
		lock.readLock().lock();
		try {
			byte[] id = toId(item, property, context, false);
			if (id == null) {
				return 0L;
			}
			byte[] idTimePrefix = new byte[id.length + Varint.MAX_BYTES];
			ByteBuffer prefixBuffer = ByteBuffer.wrap(idTimePrefix).order(BYTE_ORDER);
			prefixBuffer.put(id);
			writeVarint(prefixBuffer, end);
			WriteBatch batch = null;
			long count = 0L;
			try (DBIterator it = values.iterator()) {
				it.seek(idTimePrefix);
				while (it.hasNext()) {
					Map.Entry<byte[], byte[]> entry = it.next();
					byte[] key = entry.getKey();
					if (!startsWith(key, id)) {
						break;
					}
					ByteBuffer bb = ByteBuffer.wrap(key, id.length, key.length - id.length).order(BYTE_ORDER);
					long time = readVarint(bb);
					if (time > end || time < begin) {
						break;
					}
					if (batch == null) {
						batch = values.createWriteBatch();
					}
					count += 1;
					batch.delete(key);
					if (count % DELETE_BATCH_SIZE == 0) {
						values.write(batch, new WriteOptions().sync(false));
						closeUnchecked(batch);
						batch = values.createWriteBatch();
					}
				}
				if (batch != null && count % DELETE_BATCH_SIZE != 0) {
					values.write(batch, new WriteOptions().sync(false));
				}
			} finally {
				if (batch != null) {
					closeUnchecked(batch);
				}
			}
			return count;
		} finally {
			lock.readLock().unlock();
		}
	}

	@Override
	public IExtendedIterator<URI> descendants(URI uri, URI context) {
		return descendants(uri, context, Long.MAX_VALUE);
	}

	@Override
	public IExtendedIterator<URI> descendants(URI uri, URI context, long limit) {
		return entries(EntryType.SubjectToId, uri, context, limit);
	}

	/**
	 * Returns the URIs of the given type that start with the given prefix and have values in
	 * the context, ordered by URI. With an external ID store, only items are found.
	 */
	public IExtendedIterator<URI> entries(EntryType entryType, URI uriPrefix, URI context, long limit) {
		byte[] contextId = toId(contextOrDefault(context), EntryType.ContextToId, false);
		if (contextId == null) {
			return NiceIterator.emptyIterator();
		}
		if (ownIds == null) {
			if (entryType != EntryType.SubjectToId) {
				throw new UnsupportedOperationException("Only items are listed with an external ID store");
			}
			return indexedEntries(uriPrefix, contextId, limit);
		}
		byte[] uriBytes = uriPrefix.toString().getBytes(StandardCharsets.UTF_8);
		byte[] prefix = new byte[uriBytes.length + 1];
		prefix[0] = (byte) entryType.id();
		System.arraycopy(uriBytes, 0, prefix, 1, uriBytes.length);

		byte[] valuesPrefix = new byte[(LONG_BYTES + 1) * 2];

		DBIterator it = ownIds.db().iterator();
		it.seek(prefix);

		DBIterator valuesIt = values.iterator();
		return new StoreIterator<URI>(it) {
			final Set<URI> seen = new HashSet<>();
			long count = 0L;

			@Override
			protected URI computeNext() {
				while (it.hasNext()) {
					Map.Entry<byte[], byte[]> entry = it.next();
					byte[] key = entry.getKey();
					if (!startsWith(key, prefix) || count >= limit) {
						break;
					}
					byte[] itemId = entry.getValue();
					System.arraycopy(contextId, 0, valuesPrefix, 0, contextId.length);
					System.arraycopy(itemId, 0, valuesPrefix, contextId.length, itemId.length);
					Arrays.fill(valuesPrefix, contextId.length + itemId.length, valuesPrefix.length, (byte) 0);

					// test if there is an entry with the given context in the values table
					valuesIt.seek(valuesPrefix);
					if (valuesIt.hasNext() &&
							Arrays.compare(valuesIt.next().getKey(), 0, contextId.length + itemId.length,
									valuesPrefix, 0, contextId.length + itemId.length) == 0) {
						// create array of character bytes without prefix and without trailing 0
						byte[] uriBytes = new byte[indexOf(key, (byte) 0) - 1];
						System.arraycopy(key, 1, uriBytes, 0, uriBytes.length);
						URI uri = URIs.createURI(new String(uriBytes, StandardCharsets.UTF_8));
						if (seen.add(uri)) {
							count += 1;
							return uri;
						}
					}
				}
				return null;
			}

			@Override
			public void close() {
				try {
					if (open) {
						valuesIt.close();
					}
				} finally {
					super.close();
				}
			}
		};
	}

	/**
	 * Returns the indexed items whose URI starts with the given prefix and that have values in
	 * the context.
	 */
	private IExtendedIterator<URI> indexedEntries(URI uriPrefix, byte[] contextId, long limit) {
		String prefix = uriPrefix.toString();
		Iterator<Map.Entry<String, byte[]>> items = itemsByUri.tailMap(prefix, true).entrySet().iterator();
		DBIterator valuesIt = values.iterator();
		return new StoreIterator<URI>(valuesIt) {
			long count = 0L;

			@Override
			protected URI computeNext() {
				while (count < limit && items.hasNext()) {
					Map.Entry<String, byte[]> entry = items.next();
					if (!entry.getKey().startsWith(prefix)) {
						break;
					}
					byte[] contextAndItem = new byte[contextId.length + entry.getValue().length];
					System.arraycopy(contextId, 0, contextAndItem, 0, contextId.length);
					System.arraycopy(entry.getValue(), 0, contextAndItem, contextId.length, entry.getValue().length);
					// test if there is an entry with the given context in the values table
					valuesIt.seek(contextAndItem);
					if (valuesIt.hasNext() && startsWith(valuesIt.next().getKey(), contextAndItem)) {
						count += 1;
						return URIs.createURI(entry.getKey());
					}
				}
				return null;
			}
		};
	}

	private static int indexOf(byte[] bytes, byte value) {
		for (int i = 0; i < bytes.length; i++) {
			if (bytes[i] == value) {
				return i;
			}
		}
		return -1;
	}

	@Override
	public IExtendedIterator<URI> properties(URI item, URI context) {
		byte[] contextId = toId(contextOrDefault(context), EntryType.ContextToId, false);
		byte[] itemId = toId(item, EntryType.SubjectToId, false);
		if (contextId == null || itemId == null) {
			return NiceIterator.emptyIterator();
		}
		byte[] contextAndItemId = new byte[contextId.length + itemId.length];
		System.arraycopy(contextId, 0, contextAndItemId, 0, contextId.length);
		System.arraycopy(itemId, 0, contextAndItemId, contextId.length, itemId.length);

		byte[] prefix = new byte[contextId.length + itemId.length + Long.BYTES + 1];
		System.arraycopy(contextAndItemId, 0, prefix, 0, contextAndItemId.length);

		List<Long> propertyIds = new ArrayList<>();
		try (DBIterator it = values.iterator()) {
			it.seek(prefix);
			while (it.hasNext()) {
				byte[] key = it.next().getKey();
				if (!startsWith(key, contextAndItemId)) {
					break;
				}
				long propertyId = Varint.readUnsigned(ByteBuffer.wrap(key, contextAndItemId.length,
						key.length - contextAndItemId.length));
				propertyIds.add(propertyId);
				Varint.writeUnsigned(prefix, contextId.length + itemId.length, propertyId + 1);
				// go to next property
				it.seek(prefix);
			}
		}
		// the URIs of all properties with one lookup
		Map<Long, URI> uris = toUris(propertyIds, EntryType.PropertyToId);
		return WrappedIterator.create(propertyIds.stream().map(uris::get).filter(Objects::nonNull).iterator());
	}

	/**
	 * Returns all tuples in this store
	 *
	 * @return iterator with all tuples
	 */
	public IExtendedIterator<KvinTuple> fetchAll() {
		DBIterator it = values.iterator();
		return new StoreIterator<KvinTuple>(it) {
			URI item, property, context;
			long itemId, propertyId, contextId;

			byte[] subArray(byte[] key, int index, int length) {
				byte[] sub = new byte[length];
				System.arraycopy(key, index, sub, 0, length);
				return sub;
			}

			@Override
			protected KvinTuple computeNext() {
				KvinTuple next = null;
				while (next == null && it.hasNext()) {
					Map.Entry<byte[], byte[]> entry = it.next();
					byte[] key = entry.getKey();
					ByteBuffer keyBb = ByteBuffer.wrap(key);

					int contextIdLength = Varint.firstToLength(keyBb.get(keyBb.position()));
					long newContextId = Varint.readUnsigned(keyBb);
					if (newContextId != contextId) {
						context = toUri(subArray(key, 0, contextIdLength), EntryType.ContextToId);
						contextId = newContextId;
					}
					int itemIdLength = Varint.firstToLength(keyBb.get(keyBb.position()));
					long newItemId = Varint.readUnsigned(keyBb);
					if (newItemId != itemId) {
						item = toUri(subArray(key, contextIdLength, itemIdLength), EntryType.SubjectToId);
						itemId = newItemId;
					}
					int propertyIdLength = Varint.firstToLength(keyBb.get(keyBb.position()));
					long newPropertyId = Varint.readUnsigned(keyBb);
					if (newPropertyId != propertyId) {
						property = toUri(subArray(key, contextIdLength + itemIdLength, propertyIdLength),
								EntryType.PropertyToId);
						propertyId = newPropertyId;
					}

					if (item != null && property != null && context != null) {
						long time = readVarint(keyBb);
						int nanos = (int) readVarint(keyBb);
						int seq = keyBb.hasRemaining() ? (int) readVarint(keyBb) : 0;
						next = new KvinTuple(context, item, property, time, nanos, seq, decode(entry.getValue()));
					}
				}
				return next;
			}
		};
	}

	public ReentrantReadWriteLock lockFor(URI uri) {
		return (ReentrantReadWriteLock) locks.get(uri);
	}

	/**
	 * Acquires the write lock. A read lock held by the current thread is released first.
	 *
	 * @return <code>true</code> if a read lock was released and has to be reacquired
	 * by {@link #releaseWriteLock(ReentrantReadWriteLock, boolean)}
	 */
	protected boolean acquireWriteLock(ReentrantReadWriteLock lock) {
		boolean hadReadLock = false;
		if (lock.getReadHoldCount() > 0) {
			hadReadLock = true;
			lock.readLock().unlock();
		}
		lock.writeLock().lock();
		return hadReadLock;
	}

	protected void releaseWriteLock(ReentrantReadWriteLock lock, boolean hadReadLock) {
		lock.writeLock().unlock();
		if (hadReadLock) {
			lock.readLock().lock();
		}
	}

	private byte[] valueKey(byte[] prefix, KvinTuple entry) {
		byte[] key = new byte[prefix.length + Varint.calcLengthUnsigned(entry.time) +
				Varint.calcLengthUnsigned(entry.nanos) + Varint.calcLengthUnsigned(entry.seqNr)];
		ByteBuffer bb = ByteBuffer.wrap(key).order(BYTE_ORDER);
		bb.put(prefix);
		writeVarint(bb, entry.time);
		writeVarint(bb, entry.nanos);
		writeVarint(bb, entry.seqNr);
		return key;
	}

	private void notifyValueAdded(Iterable<KvinTuple> tuples) {
		for (KvinTuple entry : tuples) {
			for (KvinListener l : listeners) {
				l.valueAdded(entry.item, entry.property, entry.context, entry.time, entry.seqNr, entry.value);
			}
		}
	}

	@Override
	public void put(KvinTuple... entries) {
		if (entries.length > 5) {
			// write in batch
			put(Arrays.asList(entries));
			return;
		}
		// write directly
		for (KvinTuple entry : entries) {
			// encode value first to circumvent problems with locks
			byte[] encodedValue = encode(entry.value);
			ReentrantReadWriteLock lock = lockFor(entry.item);
			lock.readLock().lock();
			try {
				byte[] prefix = toId(entry.item, entry.property, entry.context, true);
				indexItem(entry.item);
				// the IDs are written before the values that use them
				flushIds();
				values.put(valueKey(prefix, entry), encodedValue);

				// remove timed-out entries
				ttl(entry.item).ifPresent(ttl -> asyncRemoveByTtl(values, prefix, ttl));
			} finally {
				lock.readLock().unlock();
			}
		}
		notifyValueAdded(Arrays.asList(entries));
	}

	@Override
	public void put(Iterable<KvinTuple> entries) {
		List<KvinTuple> notifyTuples = null;
		if (!listeners.isEmpty() && entries instanceof IExtendedIterator<?>) {
			// buffer tuples if entries are given via iterator
			notifyTuples = new ArrayList<>();
		}

		WriteBatch batch = values.createWriteBatch();
		URI lastItem = null;
		URI lastProperty = null;
		URI lastContext = null;
		byte[] lastPrefix = null;
		ReentrantReadWriteLock lastLock = null;
		try {
			Iterator<KvinTuple> it = entries.iterator();
			List<KvinTuple> chunk = new ArrayList<>();
			while (it.hasNext()) {
				chunk.clear();
				while (chunk.size() < ID_BATCH_SIZE && it.hasNext()) {
					chunk.add(it.next());
				}
				resolveIds(chunk);
				for (KvinTuple entry : chunk) {
					// encode value first to circumvent problems with locks
					byte[] encodedValue = encode(entry.value);
					boolean samePrefix = lastPrefix != null && Objects.equals(entry.item, lastItem) &&
							Objects.equals(entry.property, lastProperty) && Objects.equals(entry.context, lastContext);
					ReentrantReadWriteLock lock = samePrefix ? lastLock : lockFor(entry.item);
					lock.readLock().lock();
					try {
						byte[] prefix;
						if (samePrefix) {
							prefix = lastPrefix;
						} else {
							prefix = toId(entry.item, entry.property, entry.context, true);
							indexItem(entry.item);
							lastItem = entry.item;
							lastProperty = entry.property;
							lastContext = entry.context;
							lastPrefix = prefix;
							lastLock = lock;
						}

						batch.put(valueKey(prefix, entry), encodedValue);
						if (notifyTuples != null) {
							notifyTuples.add(entry);
						}

						boolean flush = batch.size() > MAX_VALUES_BATCH_SIZE;
						if (flush) {
							writeValues(batch);
							closeUnchecked(batch);
							batch = values.createWriteBatch();

							// send notifications
							if (notifyTuples != null) {
								notifyValueAdded(notifyTuples);
								notifyTuples.clear();
							}
						}

						// remove timed-out entries
						ttl(entry.item).ifPresent(ttl -> asyncRemoveByTtl(values, prefix, ttl));
					} finally {
						lock.readLock().unlock();
					}
				}
			}
			writeValues(batch);
		} finally {
			closeUnchecked(batch);
		}
		notifyValueAdded(notifyTuples != null ? notifyTuples : entries);
	}

	/**
	 * Writes the new IDs, in parallel, and the values of the batch.
	 */
	private void writeValues(WriteBatch batch) {
		Future<?> writeIds = executor.submit(this::flushIds);
		try {
			if (batch.size() > 0) {
				values.write(batch);
			}
		} finally {
			await(writeIds);
		}
	}

	static void await(Future<?> future) {
		try {
			future.get();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new KvinException("Interrupted while writing IDs", e);
		} catch (ExecutionException e) {
			if (e.getCause() instanceof RuntimeException re) {
				throw re;
			} else if (e.getCause() instanceof Error err) {
				throw err;
			}
			throw new KvinException("Writing IDs failed", e.getCause());
		}
	}

	@Override
	public IExtendedIterator<KvinTuple> fetch(URI item, URI property, URI context, long limit) {
		return fetchInternal(item, property, context, KvinTuple.TIME_MAX_VALUE, 0L, limit, 0L);
	}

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

	public byte[] encode(Object value) {
		if (value instanceof Data<?> d) {
			ByteArrayOutputStream baos = new ByteArrayOutputStream();
			// marker for an object
			baos.write('O');
			int size = d.size();
			byte[] length = new byte[Varint.calcLengthUnsigned(size)];
			Varint.writeUnsigned(length, 0, size);
			baos.writeBytes(length);
			for (Data<?> element : d) {
				// write the property
				URI p = element.getProperty();
				byte[] pId = toId(p, EntryType.PropertyToId, true);
				baos.writeBytes(pId);

				// write the value
				baos.writeBytes(encode(element.getValue()));
			}
			return baos.toByteArray();
		} else if (value != null && value.getClass().isArray()) {
			ByteArrayOutputStream baos = new ByteArrayOutputStream();
			// marker for an array
			baos.write('[');
			int arrayLength = Array.getLength(value);
			byte[] length = new byte[Varint.calcLengthUnsigned(arrayLength)];
			Varint.writeUnsigned(length, 0, arrayLength);
			baos.writeBytes(length);
			for (int i = 0; i < arrayLength; i++) {
				baos.writeBytes(encode(Array.get(value, i)));
			}
			return baos.toByteArray();
		} else if (value instanceof URI ref) {
			byte[] refId = toId(ref, EntryType.ResourceToId, true);
			byte[] refData = new byte[1 + refId.length];
			refData[0] = 'R';
			System.arraycopy(refId, 0, refData, 1, refId.length);
			return refData;
		} else {
			return Values.encode(value);
		}
	}

	public Object decode(byte[] data) {
		return decode(ByteBuffer.wrap(data).order(ByteOrder.BIG_ENDIAN));
	}

	public Object decode(ByteBuffer b) {
		int oldPos = b.position();
		switch (b.get()) {
			// this is an object
			case 'O': {
				int length = (int) Varint.readUnsigned(b);
				Record dataObj = Record.NULL;
				for (int i = 0; i < length; i++) {
					byte[] pId = new byte[varIntLength(b)];
					b.get(pId);
					URI pUri = toUri(pId, EntryType.PropertyToId);
					Object value = decode(b);
					if (pUri != null) {
						dataObj = dataObj.append(new Record(pUri, value));
					}
				}
				return dataObj;
			}
			// an array
			case '[': {
				int length = (int) Varint.readUnsigned(b);
				Object[] values = new Object[length];
				for (int i = 0; i < length; i++) {
					values[i] = decode(b);
				}
				return values;
			}
			// a URI reference
			case 'R': {
				byte[] refId = new byte[varIntLength(b)];
				b.get(refId);
				URI uri = toUri(refId, EntryType.ResourceToId);
				return uri != null ? uri : URIs.createURI("urn:invalid:" + Varint.readUnsigned(ByteBuffer.wrap(refId)));
			}
			// a scalar value
			default:
				b.position(oldPos);
				try {
					return Values.decode(b);
				} catch (IOException e) {
					throw new KvinException(e);
				}
		}
	}

	public int varIntLength(byte[] bytes, int pos) {
		return Varint.firstToLength(bytes[pos]);
	}

	public int varIntLength(ByteBuffer bb) {
		return Varint.firstToLength(bb.get(bb.position()));
	}

	public IExtendedIterator<KvinTuple> fetchInternal(URI item, URI property, URI context, long end, long begin,
	                                                  long limit, long interval) {
		URI currentContext = contextOrDefault(context);
		IExtendedIterator<URI> propertiesIt = property == null ?
				properties(item, context) : WrappedIterator.create(List.of(property).iterator());

		if (!propertiesIt.hasNext()) {
			return NiceIterator.emptyIterator();
		}
		DBIterator it = values.iterator();
		return new StoreIterator<KvinTuple>(it) {
			final byte[] idTimePrefix = new byte[Varint.MAX_BYTES * 4];
			final ByteBuffer prefixBuffer = ByteBuffer.wrap(idTimePrefix).order(BYTE_ORDER);
			URI currentProperty;
			byte[] id;
			int intervalSeq = 0;
			long count = 0;

			{
				// initialize first property
				nextProperty();
			}

			void nextProperty() {
				boolean validProperty = false;
				while (!validProperty && propertiesIt.hasNext()) {
					currentProperty = propertiesIt.next();
					id = toId(item, currentProperty, context, false);
					if (id != null) {
						validProperty = true;
						Arrays.fill(idTimePrefix, (byte) 0);
						prefixBuffer.clear();
						prefixBuffer.put(id);
						writeVarint(prefixBuffer, end);
					}
				}
				if (validProperty) {
					count = 0;
					it.seek(idTimePrefix);
				} else {
					close();
				}
			}

			@Override
			protected KvinTuple computeNext() {
				Map.Entry<byte[], byte[]> entry = it.next();
				byte[] key = entry.getKey();
				if (startsWith(key, id)) {
					ByteBuffer bb = ByteBuffer.wrap(key, id.length, key.length - id.length).order(BYTE_ORDER);
					long time = readVarint(bb);
					int nanos = (int) readVarint(bb);
					int seq = bb.hasRemaining() ? (int) readVarint(bb) : 0;
					if (time <= end && time >= begin && (limit == 0 || count < limit)) {
						count += 1;

						// skips time intervals if requested, the upper value is exclusive, the lower value is inclusive
						if (interval > 0) {
							long intervalStart = time - (time % interval);
							// seek to next interval
							Arrays.fill(idTimePrefix, id.length, idTimePrefix.length, (byte) 0);
							writeVarint(prefixBuffer, id.length, intervalStart - 1);
							it.seek(idTimePrefix);

							intervalSeq += 1;
							return new KvinTuple(currentContext, item, currentProperty, intervalStart,
									intervalSeq, decode(entry.getValue()));
						} else {
							return new KvinTuple(currentContext, item, currentProperty, time, nanos, seq,
									decode(entry.getValue()));
						}
					}
				}
				nextProperty();
				return open ? computeNext() : null;
			}

			@Override
			public void close() {
				propertiesIt.close();
				super.close();
			}
		};
	}

	/**
	 * Closes the store, and its own URI-ID mappings. An external ID store stays open.
	 */
	@Override
	public void close() {
		RuntimeException error = null;
		if (ownIds != null) {
			try {
				ownIds.close();
			} catch (RuntimeException e) {
				error = e;
			}
		}
		try {
			values.close();
		} catch (IOException e) {
			KvinException failure = new KvinException(e);
			if (error != null) {
				failure.addSuppressed(error);
			}
			error = failure;
		}
		executor.shutdown();
		if (error != null) {
			throw error;
		}
	}
}
