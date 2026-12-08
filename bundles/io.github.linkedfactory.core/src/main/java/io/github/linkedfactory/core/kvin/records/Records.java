package io.github.linkedfactory.core.kvin.records;

import io.github.linkedfactory.core.kvin.Record;
import io.github.linkedfactory.core.kvin.leveldb.EntryType;
import io.github.linkedfactory.core.kvin.util.Values;
import io.github.linkedfactory.core.kvin.util.Varint;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.function.LongFunction;

/**
 * KVIN's binary encoding of values that are records, arrays or URIs.
 */
public class Records {
	/**
	 * The first byte of a value of {@link #encodeWithIds(Object, Map, Map)}. It is no type tag
	 * of {@link Values} or of {@link #encodeRecord(Object)}.
	 */
	public static final byte ID_ENCODED = '#';

	public static Object decodeRecord(ByteBuffer bb) throws IOException {
		byte type = bb.get();
		if (type == 'O') {
			int length = (int) Varint.readUnsigned(bb);
			Record dataObj = Record.NULL;
			while (length-- > 0) {
				int contentLength = (int) Varint.readUnsigned(bb);
				byte[] content = new byte[contentLength];
				bb.get(content);
				URI property = URIs.createURI(new String(content, StandardCharsets.UTF_8));
				Object value = decodeRecord(bb);
				dataObj = dataObj.append(new Record(property, value));
			}
			return dataObj;
		} else if (type == '[') {
			int length = (int) Varint.readUnsigned(bb);
			Object[] values = new Object[length];
			for (int i = 0; i < length; i++) {
				values[i] = decodeRecord(bb);
			}
			return values;
		} else if (type == 'R') {
			int uriLength = (int) Varint.readUnsigned(bb);
			byte[] content = new byte[uriLength];
			bb.get(content);
			return URIs.createURI(new String(content, StandardCharsets.UTF_8));
		} else {
			bb.position(bb.position() - 1);
			return Values.decode(bb);
		}
	}

	public static byte[] encodeRecord(Object record) throws IOException {
		if (record instanceof Record r) {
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
				baos.write(encodeRecord(element.getValue()));
			}
			return baos.toByteArray();
		} else if (record instanceof Object[]) {
			ByteArrayOutputStream baos = new ByteArrayOutputStream();
			baos.write('[');
			byte[] length = new byte[Varint.calcLengthUnsigned(((Object[]) record).length)];
			Varint.writeUnsigned(length, 0, ((Object[]) record).length);
			baos.write(length);
			for (Object v : (Object[]) record) {
				baos.write(encodeRecord(v));
			}
			return baos.toByteArray();
		} else if (record instanceof URI uri) {
			byte[] content = uri.toString().getBytes(StandardCharsets.UTF_8);
			int lengthBytes = Varint.calcLengthUnsigned(content.length);
			byte[] uriBytes = new byte[1 + lengthBytes + content.length];
			uriBytes[0] = 'R';
			Varint.writeUnsigned(uriBytes, 1, content.length);
			System.arraycopy(content, 0, uriBytes, 1 + lengthBytes, content.length);
			return uriBytes;
		} else {
			return Values.encode(record);
		}
	}

	/**
	 * Whether a value contains URIs, as properties of records or as values, and is therefore
	 * stored with {@link #encodeWithIds(Object, Map, Map)} by stores with a URI-ID store.
	 */
	public static boolean hasUris(Object value) {
		return value instanceof Record || value instanceof URI || value instanceof Object[];
	}

	/**
	 * Adds the properties of the records in the value and the URIs that are values to the
	 * given sets, see {@link #encodeWithIds(Object, Map, Map)}.
	 */
	public static void collectUris(Object value, Set<URI> properties, Set<URI> resources) {
		if (value instanceof Record r) {
			for (Record element : r) {
				properties.add(element.getProperty());
				collectUris(element.getValue(), properties, resources);
			}
		} else if (value instanceof Object[] values) {
			for (Object v : values) {
				collectUris(v, properties, resources);
			}
		} else if (value instanceof URI uri) {
			resources.add(uri);
		}
	}

	/**
	 * Encodes a value like {@link #encodeRecord(Object)}, but with IDs instead of URIs, as
	 * {@link io.github.linkedfactory.core.kvin.leveldb.KvinLevelDb} does: a record field is
	 * stored as the varint ID of its property, a URI value as {@code 'R'} and its varint ID.
	 * The encoding starts with {@link #ID_ENCODED}, so that it can be told apart from that of
	 * {@link #encodeRecord(Object)}.
	 *
	 * @param properties the IDs of the properties of the records, see {@link #collectUris}
	 * @param resources  the IDs of the URIs that are values
	 */
	public static byte[] encodeWithIds(Object value, Map<URI, Long> properties, Map<URI, Long> resources) {
		ByteArrayOutputStream baos = new ByteArrayOutputStream();
		baos.write(ID_ENCODED);
		encodeWithIds(value, properties, resources, baos);
		return baos.toByteArray();
	}

	private static void encodeWithIds(Object value, Map<URI, Long> properties, Map<URI, Long> resources,
			ByteArrayOutputStream out) {
		if (value instanceof Record r) {
			out.write('O');
			writeVarint(out, r.size());
			for (Record element : r) {
				writeVarint(out, id(properties, element.getProperty()));
				encodeWithIds(element.getValue(), properties, resources, out);
			}
		} else if (value instanceof Object[] values) {
			out.write('[');
			writeVarint(out, values.length);
			for (Object v : values) {
				encodeWithIds(v, properties, resources, out);
			}
		} else if (value instanceof URI uri) {
			out.write('R');
			writeVarint(out, id(resources, uri));
		} else {
			out.writeBytes(Values.encode(value));
		}
	}

	private static long id(Map<URI, Long> ids, URI uri) {
		Long id = ids.get(uri);
		if (id == null) {
			throw new IllegalArgumentException("No ID for URI " + uri);
		}
		return id;
	}

	private static void writeVarint(ByteArrayOutputStream out, long value) {
		byte[] bytes = new byte[Varint.calcLengthUnsigned(value)];
		Varint.writeUnsigned(bytes, 0, value);
		out.writeBytes(bytes);
	}

	/**
	 * Whether the bytes, from their position on, are a value of
	 * {@link #encodeWithIds(Object, Map, Map)}.
	 */
	public static boolean isIdEncoded(ByteBuffer bb) {
		return bb.remaining() > 0 && bb.get(bb.position()) == ID_ENCODED;
	}

	/**
	 * Whether the bytes are a value of {@link #encodeWithIds(Object, Map, Map)}.
	 */
	public static boolean isIdEncoded(byte[] bytes) {
		return bytes.length > 0 && bytes[0] == ID_ENCODED;
	}

	/**
	 * Adds the IDs of a value of {@link #encodeWithIds(Object, Map, Map)} to the given sets,
	 * so that they can be resolved at once for {@link #decodeWithIds}. Does not change the
	 * position of the buffer.
	 */
	public static void collectIds(ByteBuffer bb, Set<Long> properties, Set<Long> resources) throws IOException {
		ByteBuffer b = bb.duplicate();
		expectIdEncoded(b);
		collectIdsOfValue(b, properties, resources);
	}

	private static void collectIdsOfValue(ByteBuffer b, Set<Long> properties, Set<Long> resources) throws IOException {
		switch (b.get(b.position())) {
			case 'O' -> {
				b.get();
				long size = Varint.readUnsigned(b);
				for (long i = 0; i < size; i++) {
					properties.add(Varint.readUnsigned(b));
					collectIdsOfValue(b, properties, resources);
				}
			}
			case '[' -> {
				b.get();
				long length = Varint.readUnsigned(b);
				for (long i = 0; i < length; i++) {
					collectIdsOfValue(b, properties, resources);
				}
			}
			case 'R' -> {
				b.get();
				resources.add(Varint.readUnsigned(b));
			}
			default -> Values.skip(b);
		}
	}

	/**
	 * Decodes a value of {@link #encodeWithIds(Object, Map, Map)}.
	 *
	 * @param properties the URIs of the property IDs
	 * @param resources  the URIs of the IDs of URI values
	 * @throws IllegalStateException if an ID has no URI
	 */
	public static Object decodeWithIds(ByteBuffer bb, LongFunction<URI> properties, LongFunction<URI> resources)
			throws IOException {
		expectIdEncoded(bb);
		return decodeValueWithIds(bb, properties, resources);
	}

	private static Object decodeValueWithIds(ByteBuffer b, LongFunction<URI> properties,
			LongFunction<URI> resources) throws IOException {
		switch (b.get(b.position())) {
			case 'O' -> {
				b.get();
				long size = Varint.readUnsigned(b);
				Record record = Record.NULL;
				for (long i = 0; i < size; i++) {
					URI property = uri(properties, Varint.readUnsigned(b));
					record = record.append(new Record(property, decodeValueWithIds(b, properties, resources)));
				}
				return record;
			}
			case '[' -> {
				b.get();
				Object[] values = new Object[(int) Varint.readUnsigned(b)];
				for (int i = 0; i < values.length; i++) {
					values[i] = decodeValueWithIds(b, properties, resources);
				}
				return values;
			}
			case 'R' -> {
				b.get();
				return uri(resources, Varint.readUnsigned(b));
			}
			default -> {
				return Values.decode(b);
			}
		}
	}

	private static URI uri(LongFunction<URI> uris, long id) {
		URI uri = uris.apply(id);
		if (uri == null) {
			throw new IllegalStateException("Unknown URI ID: " + id);
		}
		return uri;
	}

	private static void expectIdEncoded(ByteBuffer b) throws IOException {
		byte marker = b.get();
		if (marker != ID_ENCODED) {
			throw new IOException("Not an ID-encoded value: " + (char) marker);
		}
	}
}
