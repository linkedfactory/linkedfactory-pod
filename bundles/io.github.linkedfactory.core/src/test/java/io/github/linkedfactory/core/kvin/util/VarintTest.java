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
package io.github.linkedfactory.core.kvin.util;

import org.junit.Test;

import java.nio.ByteBuffer;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class VarintTest {

	long[] values = new long[] {
			240, 2287, 67823, 16777215, 4294967295L, 1099511627775L, 281474976710655L, 72057594037927935L,
			72057594037927935L + 1
	};

	@Test
	public void testVarint() {
		ByteBuffer bb = ByteBuffer.allocate(9);
		for (int i = 0; i < values.length; i++) {
			bb.clear();
			Varint.writeUnsigned(bb, values[i]);
			bb.flip();
			assertEquals("Encoding should use " + (i + 1) + " bytes", i + 1, bb.remaining());
			assertEquals("Encoded and decoded value should be equal", values[i], Varint.readUnsigned(bb));
		}
	}

	@Test
	public void testVarintAtPosition() {
		ByteBuffer bb = ByteBuffer.allocate(3 + 9);
		// 3000 uses the 3-byte form with different second and third bytes
		long[] positional = {0, 240, 241, 2287, 2288, 3000, 67823, 67824, 16777215, 72057594037927935L + 1};
		for (long value : positional) {
			bb.clear();
			bb.put(new byte[]{7, 7, 7});
			Varint.writeUnsigned(bb, value);
			assertEquals("Positional decoding of " + value, value, Varint.readUnsigned(bb, 3));
			assertEquals(Varint.calcLengthUnsigned(value), Varint.firstToLength(bb.get(3)));
		}
	}

	@Test
	public void testPositionalWritersMatchTheBufferEncoding() {
		long[] lengths = {0, 240, 241, 2287, 2288, 67823, 67824, 100000, 16777215, 16777216 + 67824,
				4294967295L, 1099511627775L, 281474976710655L, 72057594037927935L, 72057594037927935L + 1,
				Long.MAX_VALUE};
		for (long value : lengths) {
			ByteBuffer expected = ByteBuffer.allocate(Varint.MAX_BYTES);
			Varint.writeUnsigned(expected, value);
			byte[] expectedBytes = java.util.Arrays.copyOf(expected.array(), expected.position());

			byte[] array = new byte[2 + expectedBytes.length];
			Varint.writeUnsigned(array, 2, value);
			assertArrayEquals("Array encoding of " + value, expectedBytes,
					java.util.Arrays.copyOfRange(array, 2, array.length));
			assertEquals(value, Varint.readUnsigned(ByteBuffer.wrap(array), 2));

			ByteBuffer inverted = ByteBuffer.allocate(Varint.MAX_BYTES);
			Varint.writeUnsignedInverted(inverted, value);
			ByteBuffer positional = ByteBuffer.allocate(2 + Varint.MAX_BYTES);
			Varint.writeUnsignedInverted(positional, 2, value);
			assertArrayEquals("Inverted positional encoding of " + value,
					java.util.Arrays.copyOf(inverted.array(), inverted.position()),
					java.util.Arrays.copyOfRange(positional.array(), 2, 2 + inverted.position()));
			positional.position(2);
			assertEquals(value, Varint.readUnsignedInverted(positional));
		}
	}

	@Test
	public void testVarintList() {
		ByteBuffer bb = ByteBuffer.allocate(2 + 4 * Long.BYTES);
		for (int i = 0; i < values.length - 4; i++) {
			long[] expected = new long[4];
			System.arraycopy(values, 0, expected, 0, 4);
			bb.clear();
			Varint.writeListUnsigned(bb, expected);
			bb.flip();
			long[] actual = new long[4];
			Varint.readListUnsigned(bb, actual);
			assertArrayEquals("Encoded and decoded value should be equal", expected, actual);
		}
	}
}