/*
 * Copyright (c) 2024 Fraunhofer IWU.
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
package io.github.linkedfactory.core.kvin.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.Record;
import net.enilink.komma.core.URIs;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class JsonFormatParserTest {
	private final ObjectMapper mapper = new ObjectMapper();

	@Test
	public void shouldParseJsonResource() throws Exception {
		List<KvinTuple> tuples = parse(readResource("/JsonFormatParserTestContent.json"));

		assertEquals(11, tuples.size());
		assertTrue(tuples.get(2).value instanceof java.lang.Integer);
		assertTrue(tuples.get(3).value instanceof java.math.BigInteger);
		assertTrue(tuples.get(4).value instanceof java.lang.Double);
		assertTrue(tuples.get(5).value instanceof java.lang.Long);
		assertTrue(tuples.get(6).value instanceof java.lang.Boolean);
		assertTrue(tuples.get(7).value instanceof Record);
		assertTrue(tuples.get(10).value instanceof Record);
	}

	@Test
	public void shouldResolvePrefixesFromContext() throws Exception {
		String json = """
		{
		  "@context": {"pref": "http://test1.example/", "pref2": "http://pref2.example/"},
		  "@context": {"pref": "http://test2.example/"},
		  "pref": {
		    "pref:rest": [{"value": "val"}],
		    "pref2:rest": [{"value": "val2"}]
		  }
		}""";

		List<KvinTuple> tuples = parse(json, 1619424246100L);

		assertEquals(2, tuples.size());
		assertEquals("http://test2.example/", tuples.getFirst().item.toString());
		assertEquals("http://test2.example/rest", tuples.get(0).property.toString());
		assertEquals("val", tuples.get(0).value);
		assertEquals("http://test2.example/", tuples.get(1).item.toString());
		assertEquals("http://pref2.example/rest", tuples.get(1).property.toString());
		assertEquals("val2", tuples.get(1).value);
	}

	@Test
	public void shouldParseNestedRecords() throws Exception {
		ObjectNode root = mapper.createObjectNode();
		ObjectNode item = root.putObject("http://example.root/item");
		ArrayNode values = item.putArray("http://example.root/nested");
		ObjectNode value = values.addObject().putObject("value");
		value.put("msg", "Error 1");
		value.put("nr", 1);
		value.putObject("test_prop").put("msg", "test");
		value.putObject("id_prop").put("@id", "http://example.org/properties/test3");

		List<KvinTuple> tuples = parse(root, 1619424246100L);
		Record expectedValue = new Record(URIs.createURI("msg"), "Error 1").append(new Record(URIs.createURI("nr"), 1).append(new Record(URIs.createURI("test_prop"), new Record(URIs.createURI("msg"), "test")).append(new Record(URIs.createURI("id_prop"), URIs.createURI("http://example.org/properties/test3")))));
		List<KvinTuple> expected = List.of(new KvinTuple(Kvin.DEFAULT_CONTEXT, URIs.createURI("http://example.root/item"), URIs.createURI("http://example.root/nested"), 1619424246100L, 0, expectedValue));

		assertEquals(expected, tuples);
	}

	@Test
	public void shouldRejectMissingValueField() throws Exception {
		String json = "{ \"item1\": { \"prop1\": [ { \"seqNr\": 1 } ] } }";

		try {
			parse(json);
			fail("Expected RuntimeException due to missing 'value' field");
		} catch (RuntimeException e) {
			assertTrue(e.getCause() instanceof IOException);
		}
	}

	@Test
	public void shouldParseNanos() throws Exception {
		String json = "{ \"item\": { \"prop\": [ { \"time\": 1732960000000, \"nanos\": 123456, \"value\": 1 } ] } }";

		KvinTuple tuple = parse(json).getFirst();

		assertEquals(1732960000000L, tuple.time);
		assertEquals(123456, tuple.nanos);
	}

	@Test
	public void shouldParseFractionalTimeExactly() throws Exception {
		// a double would round this time to 1732960000000.1235
		String json = "{ \"item\": { \"prop\": [ "
				+ "{ \"time\": 1732960000000.123456, \"value\": 1 }, "
				+ "{ \"time\": 1732960000000.5, \"value\": 2 }, "
				+ "{ \"time\": 1732960000000.000001, \"value\": 3 }, "
				+ "{ \"time\": 1732960000000.0, \"nanos\": 7, \"value\": 4 } ] } }";

		List<KvinTuple> tuples = parse(json);

		assertEquals(List.of(1732960000000L, 1732960000000L, 1732960000000L, 1732960000000L),
				tuples.stream().map(t -> t.time).toList());
		assertEquals(List.of(123456, 500000, 1, 7), tuples.stream().map(t -> t.nanos).toList());
	}

	@Test
	public void shouldSplitNegativeMillisDownwards() {
		long[] split = JsonFormatParser.splitMillis(new java.math.BigDecimal("-1.5"));

		assertEquals(-2L, split[0]);
		assertEquals(500000L, split[1]);
	}

	@Test
	public void shouldRejectInvalidNanos() {
		for (String time : List.of(
				// finer than a nanosecond
				"\"time\": 1732960000000.1234567",
				// both a fraction and nanoseconds
				"\"time\": 1732960000000.5, \"nanos\": 1",
				"\"nanos\": 1000000",
				"\"nanos\": -1",
				"\"nanos\": 1.5",
				"\"nanos\": \"1\"")) {
			String json = "{ \"item\": { \"prop\": [ { " + time + ", \"value\": 1 } ] } }";
			try {
				parse(json);
				fail("Expected RuntimeException for " + time);
			} catch (Exception e) {
				assertTrue(e.getCause() instanceof IOException);
			}
		}
	}

	@Test
	public void shouldWriteNanosOnlyIfSet() throws Exception {
		KvinTuple withNanos = new KvinTuple(Kvin.DEFAULT_CONTEXT, URIs.createURI("http://example.org/item"),
				URIs.createURI("http://example.org/p"), 1732960000000L, 123456, 0, 1);
		KvinTuple withoutNanos = new KvinTuple(Kvin.DEFAULT_CONTEXT, URIs.createURI("http://example.org/item"),
				URIs.createURI("http://example.org/p"), 1732959999999L, 0, 0, 2);

		String json = JsonFormatWriter.toJsonString(net.enilink.commons.iterator.WrappedIterator.create(
				List.of(withNanos, withoutNanos).iterator()));

		JsonNode values = mapper.readTree(json).get("http://example.org/item").get("http://example.org/p");
		assertEquals(123456, values.get(0).get("nanos").intValue());
		assertTrue(values.get(1).get("nanos") == null);
		assertEquals(List.of(withNanos, withoutNanos), parse(json));
	}

	private List<KvinTuple> parse(JsonNode node) throws Exception {
		return parse(node, System.currentTimeMillis());
	}

	private List<KvinTuple> parse(JsonNode node, long currentTime) throws Exception {
		return parseBytes(mapper.writeValueAsBytes(node), currentTime);
	}

	private List<KvinTuple> parse(String json) throws Exception {
		return parse(json, System.currentTimeMillis());
	}

	private List<KvinTuple> parse(String json, long currentTime) throws Exception {
		return parseBytes(json.getBytes(StandardCharsets.UTF_8), currentTime);
	}

	private List<KvinTuple> parseBytes(byte[] bytes, long currentTime) throws Exception {
		JsonFormatParser parser = new JsonFormatParser(new ByteArrayInputStream(bytes));
		try (var tuples = parser.parse(currentTime)) {
			return tuples.toList();
		}
	}

	private JsonNode readResource(String path) throws Exception {
		InputStream stream = getClass().getResourceAsStream(path);
		try (stream) {
			assertNotNull(stream);
			return mapper.readTree(stream);
		}
	}
}