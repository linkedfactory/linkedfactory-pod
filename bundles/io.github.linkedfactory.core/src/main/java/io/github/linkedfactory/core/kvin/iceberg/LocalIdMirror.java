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
 * committed to the tables; a URI that is not in it may still be in the tables. Writes are not
 * synced, as lost mappings are read from the tables again.
 */
final class LocalIdMirror implements AutoCloseable {
	// prefixes of the keys after the byte of the ID table
	private static final byte URI_TO_ID = 0;
	private static final byte ID_TO_URI = 1;
	private static final byte[] TABLES_KEY = "\0tables".getBytes(StandardCharsets.UTF_8);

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
		if (mappings.isEmpty()) {
			return;
		}
		try (WriteBatch batch = db.createWriteBatch()) {
			mappings.forEach((uri, id) -> {
				batch.put(uriKey(table, uri), ByteBuffer.allocate(Long.BYTES).putLong(id).array());
				batch.put(idKey(table, id), uri.toString().getBytes(StandardCharsets.UTF_8));
			});
			db.write(batch);
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	@Override
	public void close() throws IOException {
		db.close();
	}
}
