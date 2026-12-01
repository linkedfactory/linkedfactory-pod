package io.github.linkedfactory.core.kvin.iceberg;

import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.iq80.leveldb.CompressionType;
import org.iq80.leveldb.DB;
import org.iq80.leveldb.Options;
import org.iq80.leveldb.WriteBatch;
import org.iq80.leveldb.impl.Iq80DBFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A local copy of URI-ID mappings of the Iceberg ID tables in a LevelDB database, which
 * answers lookups without planning and reading Iceberg files.
 * <p>
 * The mappings of the ID tables never change, so a mapping in the copy is valid as long as the
 * tables exist. The copy holds the UUIDs of the tables and is cleared if the tables were
 * replaced, for example by a new archive at the same location. It only has mappings that were
 * committed to the tables. For each table, it may also hold the snapshot up to which it has all
 * mappings of the table: if the table is at that snapshot, a URI that is not in the copy is not in
 * the table either. Otherwise, a URI that is not in it may still be in the table. Writes are not
 * synced, as lost mappings are read from the tables again; the snapshot is written together with
 * the mappings, so it is never kept without them.
 */
final class LocalIdMirror implements AutoCloseable {
	// prefixes of the keys after the byte of the ID table
	private static final byte URI_TO_ID = 0;
	private static final byte ID_TO_URI = 1;
	private static final byte[] TABLES_KEY = "\0tables".getBytes(StandardCharsets.UTF_8);
	// followed by the byte of the ID table
	private static final byte[] COMPLETE_KEY = "\0complete".getBytes(StandardCharsets.UTF_8);

	private final DB db;

	private LocalIdMirror(DB db) {
		this.db = db;
	}

	/**
	 * Opens the copy in the directory, and clears it if it belongs to other tables.
	 *
	 * @param tables the UUIDs of the ID tables, in the order of their indexes
	 */
	static LocalIdMirror open(Path directory, List<String> tables) throws IOException {
		byte[] expected = String.join(",", tables).getBytes(StandardCharsets.UTF_8);
		Options options = new Options().createIfMissing(true).compressionType(CompressionType.SNAPPY);
		DB db = Iq80DBFactory.factory.open(directory.toFile(), options);
		byte[] stored = db.get(TABLES_KEY);
		if (stored != null && !java.util.Arrays.equals(stored, expected)) {
			db.close();
			FileUtils.deleteDirectory(directory.toFile());
			db = Iq80DBFactory.factory.open(directory.toFile(), options);
			stored = null;
		}
		if (stored == null) {
			db.put(TABLES_KEY, expected);
		}
		return new LocalIdMirror(db);
	}

	private static byte[] uriKey(int table, URI uri) {
		byte[] uriBytes = uri.toString().getBytes(StandardCharsets.UTF_8);
		byte[] key = new byte[2 + uriBytes.length];
		key[0] = (byte) (table + 1);
		key[1] = URI_TO_ID;
		System.arraycopy(uriBytes, 0, key, 2, uriBytes.length);
		return key;
	}

	private static byte[] idKey(int table, long id) {
		return ByteBuffer.allocate(2 + Long.BYTES).put((byte) (table + 1)).put(ID_TO_URI).putLong(id).array();
	}

	/**
	 * Returns the IDs of the URIs that the copy has.
	 */
	Map<URI, Long> ids(int table, Collection<URI> uris) {
		Map<URI, Long> result = new HashMap<>();
		for (URI uri : uris) {
			byte[] value = db.get(uriKey(table, uri));
			if (value != null) {
				result.put(uri, ByteBuffer.wrap(value).getLong());
			}
		}
		return result;
	}

	/**
	 * Returns the URIs of the IDs that the copy has.
	 */
	Map<Long, URI> uris(int table, Collection<Long> ids) {
		Map<Long, URI> result = new HashMap<>();
		for (long id : ids) {
			byte[] value = db.get(idKey(table, id));
			if (value != null) {
				result.put(id, URIs.createURI(new String(value, StandardCharsets.UTF_8)));
			}
		}
		return result;
	}

	/**
	 * Adds mappings that are committed to the ID table.
	 */
	void put(int table, Map<URI, Long> mappings) {
		put(table, mappings, null);
	}

	/**
	 * Adds mappings that are committed to the ID table, and records that the copy has all
	 * mappings of the given snapshot of the table unless it is null.
	 */
	void put(int table, Map<URI, Long> mappings, Long completeSnapshot) {
		if (mappings.isEmpty() && completeSnapshot == null) {
			return;
		}
		try (WriteBatch batch = db.createWriteBatch()) {
			mappings.forEach((uri, id) -> {
				batch.put(uriKey(table, uri), ByteBuffer.allocate(Long.BYTES).putLong(id).array());
				batch.put(idKey(table, id), uri.toString().getBytes(StandardCharsets.UTF_8));
			});
			if (completeSnapshot != null) {
				batch.put(completeKey(table), ByteBuffer.allocate(Long.BYTES).putLong(completeSnapshot).array());
			}
			db.write(batch);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	/**
	 * Returns the snapshot of the ID table up to which the copy has all mappings, or null if
	 * it is not known.
	 */
	Long completeSnapshot(int table) {
		byte[] value = db.get(completeKey(table));
		return value == null ? null : ByteBuffer.wrap(value).getLong();
	}

	private static byte[] completeKey(int table) {
		byte[] key = Arrays.copyOf(COMPLETE_KEY, COMPLETE_KEY.length + 1);
		key[COMPLETE_KEY.length] = (byte) (table + 1);
		return key;
	}

	@Override
	public void close() throws IOException {
		db.close();
	}
}
