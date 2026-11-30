package io.github.linkedfactory.core.kvin.leveldb;

import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.util.Varint;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.iq80.leveldb.CompressionType;
import org.iq80.leveldb.DB;
import org.iq80.leveldb.Options;
import org.iq80.leveldb.WriteBatch;
import org.iq80.leveldb.WriteOptions;
import org.iq80.leveldb.impl.Iq80DBFactory;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * URI-ID mappings in a LevelDB database, the own mappings of a {@link KvinLevelDb} or a
 * {@link io.github.linkedfactory.core.kvin.memtable.KvinMemTable} that has no external
 * {@link IdStore}. The keys are those of {@link EntryType}.
 * <p>
 * New IDs are staged until {@link #flush()} and found by lookups while they are staged. A
 * staged ID is never assigned again: if writing it fails, the next flush writes it again.
 * Every {@link #MAX_PENDING_IDS} new IDs are written without waiting for a flush.
 */
public final class LevelDbIdStore implements IdStore, AutoCloseable {
	/**
	 * Number of new IDs after which they are written. Each new ID adds two entries to the
	 * write, the forward and the reverse mapping.
	 */
	public static final int MAX_PENDING_IDS = 5_000;

	static EntryType entryType(IdKind kind) {
		return switch (kind) {
			case ITEM -> EntryType.SubjectToId;
			case PROPERTY -> EntryType.PropertyToId;
			case CONTEXT -> EntryType.ContextToId;
		};
	}

	record Key(URI uri, EntryType type) {
	}

	record IdKey(long id, EntryType type) {
	}

	private final DB db;
	private final long[] nextIds = new long[EntryType.values().length];

	// the staged IDs, removed after they are written, so that a concurrent lookup finds an
	// ID either as staged or in the database
	private final Map<Key, Long> pendingIds = new ConcurrentHashMap<>();
	private final Map<IdKey, URI> pendingUris = new ConcurrentHashMap<>();
	// guarded by this
	private final List<Key> pendingKeys = new ArrayList<>();
	private WriteBatch batch;

	/**
	 * Opens the mappings in the given directory, creating it if required.
	 */
	public LevelDbIdStore(File directory) throws IOException {
		this(directory, new Options().createIfMissing(true).compressionType(CompressionType.SNAPPY));
	}

	/**
	 * Opens the mappings in the given directory with the given LevelDB options.
	 */
	public LevelDbIdStore(File directory, Options options) throws IOException {
		this.db = Iq80DBFactory.factory.open(directory, options);
		for (EntryType type : EntryType.values()) {
			nextIds[type.index()] = readNextId(type);
		}
		batch = db.createWriteBatch();
	}

	/**
	 * The database of the mappings, which also holds the format version of a
	 * {@link KvinLevelDb} under a key without {@link EntryType}.
	 */
	DB db() {
		return db;
	}

	private long readNextId(EntryType type) {
		try (var it = db.iterator()) {
			byte reverse = (byte) type.reverse();
			it.seek(new byte[]{reverse, (byte) 0xFF});
			if (it.hasPrev()) {
				var prev = it.peekPrev();
				if (prev.getKey()[0] == reverse) {
					return Varint.readUnsigned(ByteBuffer.wrap(prev.getKey()), 1) + 1L;
				}
			}
		}
		// the first ID is 1
		return 1L;
	}

	/**
	 * Returns the ID that the next new URI of the type gets.
	 */
	public synchronized long nextId(EntryType type) {
		return nextIds[type.index()];
	}

	/**
	 * Returns true if new IDs are not written yet.
	 */
	public boolean hasPendingIds() {
		return !pendingIds.isEmpty();
	}

	static byte[] uriKey(EntryType type, URI uri) {
		byte[] uriBytes = uri.toString().getBytes(StandardCharsets.UTF_8);
		// append 0 after the uri to ensure that it is not a prefix of another string
		byte[] key = new byte[uriBytes.length + 2];
		key[0] = (byte) type.id();
		System.arraycopy(uriBytes, 0, key, 1, uriBytes.length);
		return key;
	}

	private static byte[] idKey(EntryType type, byte[] id) {
		byte[] key = new byte[id.length + 1];
		key[0] = (byte) type.reverse();
		System.arraycopy(id, 0, key, 1, id.length);
		return key;
	}

	private static byte[] idBytes(long id) {
		byte[] bytes = new byte[Varint.calcLengthUnsigned(id)];
		Varint.writeUnsigned(bytes, 0, id);
		return bytes;
	}

	@Override
	public long getId(URI uri, IdKind kind, boolean createIfNotExists) {
		return getId(uri, entryType(kind), createIfNotExists);
	}

	/**
	 * Returns the ID of the URI for the given type of mapping, see
	 * {@link #getId(URI, IdKind, boolean)}.
	 */
	public long getId(URI uri, EntryType type, boolean createIfNotExists) {
		Key key = new Key(uri, type);
		Long id = pendingIds.get(key);
		if (id != null) {
			return id;
		}
		byte[] uriKey = uriKey(type, uri);
		byte[] value = db.get(uriKey);
		if (value != null) {
			return Varint.readUnsigned(ByteBuffer.wrap(value));
		}
		if (!createIfNotExists) {
			return 0;
		}
		synchronized (this) {
			// another thread may have created the ID in the meantime
			id = pendingIds.get(key);
			if (id != null) {
				return id;
			}
			value = db.get(uriKey);
			if (value != null) {
				return Varint.readUnsigned(ByteBuffer.wrap(value));
			}
			long newId = nextIds[type.index()]++;
			byte[] newIdBytes = idBytes(newId);
			batch.put(uriKey, newIdBytes);
			batch.put(idKey(type, newIdBytes), uri.toString().getBytes(StandardCharsets.UTF_8));
			pendingIds.put(key, newId);
			pendingUris.put(new IdKey(newId, type), uri);
			pendingKeys.add(key);
			if (pendingKeys.size() >= MAX_PENDING_IDS) {
				flush();
			}
			return newId;
		}
	}

	@Override
	public URI getUri(long id, IdKind kind) {
		return getUri(id, entryType(kind));
	}

	/**
	 * Returns the URI of the ID for the given type of mapping, or null if the ID is unknown.
	 */
	public URI getUri(long id, EntryType type) {
		URI uri = pendingUris.get(new IdKey(id, type));
		if (uri != null) {
			return uri;
		}
		byte[] uriBytes = db.get(idKey(type, idBytes(id)));
		return uriBytes == null ? null : URIs.createURI(new String(uriBytes, StandardCharsets.UTF_8));
	}

	/**
	 * Writes the staged IDs. The write is synced, as the IDs change rarely, so that the
	 * operating system might write them to disk only much later.
	 */
	@Override
	public void flush() {
		// without the lock, as most puts create no IDs; the IDs are removed after they are written
		if (pendingIds.isEmpty()) {
			return;
		}
		synchronized (this) {
			flushPending();
		}
	}

	private void flushPending() {
		if (pendingKeys.isEmpty()) {
			return;
		}
		try {
			db.write(batch, new WriteOptions().sync(true));
			batch.close();
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
		batch = db.createWriteBatch();
		for (Key key : pendingKeys) {
			Long id = pendingIds.remove(key);
			if (id != null) {
				pendingUris.remove(new IdKey(id, key.type()));
			}
		}
		pendingKeys.clear();
	}

	/**
	 * Writes the staged IDs and closes the database.
	 */
	@Override
	public synchronized void close() {
		try {
			flush();
		} finally {
			try {
				batch.close();
				db.close();
			} catch (IOException e) {
				throw new UncheckedIOException(e);
			}
		}
	}
}
