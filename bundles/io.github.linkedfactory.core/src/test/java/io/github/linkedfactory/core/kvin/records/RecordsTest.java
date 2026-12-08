package io.github.linkedfactory.core.kvin.records;

import io.github.linkedfactory.core.kvin.Record;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.*;

public class RecordsTest {
	// longer than 240 bytes, so that its length needs a varint of more than one byte
	private static final URI LONG_FIELD = URIs.createURI("urn:test:" + "f".repeat(300));
	private static final URI FIELD = URIs.createURI("urn:test:field");
	private static final URI NESTED = URIs.createURI("urn:test:nested");
	private static final URI LINK = URIs.createURI("urn:test:link");
	private static final URI TARGET = URIs.createURI("urn:test:target");

	@Test
	public void encodesRecordsWithLongPropertyUris() throws IOException {
		Record record = new Record(LONG_FIELD, "value").append(new Record(FIELD, 42));
		assertEquals(record, Records.decodeRecord(ByteBuffer.wrap(Records.encodeRecord(record))));
	}

	@Test
	public void encodesValuesWithIds() throws IOException {
		Record nested = new Record(FIELD, 1.5).append(new Record(LINK, TARGET));
		Record record = new Record(FIELD, "text")
				.append(new Record(NESTED, nested))
				.append(new Record(LINK, TARGET))
				.append(new Record(LONG_FIELD, new Object[]{TARGET, 7L, nested}));

		Set<URI> properties = new HashSet<>();
		Set<URI> resources = new HashSet<>();
		Records.collectUris(record, properties, resources);
		assertEquals(Set.of(FIELD, NESTED, LINK, LONG_FIELD), properties);
		assertEquals(Set.of(TARGET), resources);

		Map<URI, Long> propertyIds = Map.of(FIELD, 1L, NESTED, 2L, LINK, 300L, LONG_FIELD, 4L);
		Map<URI, Long> resourceIds = Map.of(TARGET, 100_000L);
		byte[] encoded = Records.encodeWithIds(record, propertyIds, resourceIds);
		assertTrue(Records.isIdEncoded(encoded));
		assertTrue(Records.isIdEncoded(ByteBuffer.wrap(encoded)));
		assertFalse(new String(encoded, StandardCharsets.ISO_8859_1).contains("urn:"));
		assertTrue(encoded.length < Records.encodeRecord(record).length / 4);

		Set<Long> propertyIdsFound = new HashSet<>();
		Set<Long> resourceIdsFound = new HashSet<>();
		ByteBuffer buffer = ByteBuffer.wrap(encoded);
		Records.collectIds(buffer, propertyIdsFound, resourceIdsFound);
		assertEquals(0, buffer.position());
		assertEquals(new HashSet<>(propertyIds.values()), propertyIdsFound);
		assertEquals(Set.of(100_000L), resourceIdsFound);

		Map<Long, URI> propertyUris = reverse(propertyIds);
		Map<Long, URI> resourceUris = reverse(resourceIds);
		Record decoded = (Record) Records.decodeWithIds(ByteBuffer.wrap(encoded), propertyUris::get,
				resourceUris::get);
		assertEquals(4, decoded.size());
		assertEquals("text", decoded.first(FIELD).getValue());
		assertEquals(nested, decoded.first(NESTED).getValue());
		assertEquals(TARGET, decoded.first(LINK).getValue());
		assertArrayEquals(new Object[]{TARGET, 7L, nested}, (Object[]) decoded.first(LONG_FIELD).getValue());
	}

	@Test
	public void encodesUrisAndArraysWithIds() throws IOException {
		Map<URI, Long> resourceIds = Map.of(TARGET, 5L);
		Map<Long, URI> resourceUris = Map.of(5L, TARGET);
		byte[] uri = Records.encodeWithIds(TARGET, Map.of(), resourceIds);
		assertEquals(TARGET, Records.decodeWithIds(ByteBuffer.wrap(uri), id -> null, resourceUris::get));

		Object[] array = {1, "two", TARGET};
		byte[] encoded = Records.encodeWithIds(array, Map.of(), resourceIds);
		assertArrayEquals(array, (Object[]) Records.decodeWithIds(ByteBuffer.wrap(encoded), id -> null,
				resourceUris::get));
	}

	@Test
	public void rejectsUnknownIds() {
		byte[] encoded = Records.encodeWithIds(new Record(FIELD, 1), Map.of(FIELD, 9L), Map.of());
		assertThrows(IllegalStateException.class,
				() -> Records.decodeWithIds(ByteBuffer.wrap(encoded), id -> null, id -> null));
		assertThrows(IllegalArgumentException.class,
				() -> Records.encodeWithIds(new Record(FIELD, 1), Map.of(), Map.of()));
	}

	@Test
	public void encodingWithUrisIsNotIdEncoded() throws IOException {
		assertFalse(Records.isIdEncoded(Records.encodeRecord(new Record(FIELD, 1))));
		assertFalse(Records.isIdEncoded(Records.encodeRecord(TARGET)));
		assertFalse(Records.isIdEncoded(Records.encodeRecord(new Object[]{1})));
	}

	private static Map<Long, URI> reverse(Map<URI, Long> ids) {
		Map<Long, URI> result = new HashMap<>();
		ids.forEach((uri, id) -> result.put(id, uri));
		return result;
	}
}
