package io.github.linkedfactory.core.kvin.records;

/**
 * A KVIN value with numeric IDs. Records are ordered by context, item, and property,
 * then by descending time, nanoseconds, and sequence number.
 *
 * @param nanos the nanoseconds within the millisecond {@code time}
 * @param value the value; a {@code byte[]} or {@link java.nio.ByteBuffer} is a value in KVIN's
 *              binary encoding, see {@link Records#encodeRecord(Object)}, or in its encoding with
 *              URI IDs, see {@link Records#encodeWithIds(Object, java.util.Map, java.util.Map)},
 *              not a value of its own
 */
public record KvinRecord(long contextId, long itemId, long propertyId, long time, int nanos, int seqNr, Object value) implements Comparable<KvinRecord> {
	public KvinRecord() {
		this(-1, -1, -1, 0, 0, 0, null);
	}

	/**
	 * Creates a record without nanoseconds.
	 */
	public KvinRecord(long contextId, long itemId, long propertyId, long time, int seqNr, Object value) {
		this(contextId, itemId, propertyId, time, 0, seqNr, value);
	}

	@Override
	public int compareTo(KvinRecord o) {
		long diffL = contextId - o.contextId;
		if (diffL != 0) {
			return diffL > 0 ? 1 : -1;
		}
		diffL = itemId - o.itemId;
		if (diffL != 0) {
			return diffL > 0 ? 1 : -1;
		}
		diffL = propertyId - o.propertyId;
		if (diffL != 0) {
			return diffL > 0 ? 1 : -1;
		}
		diffL = time - o.time;
		if (diffL != 0) {
			// time is reverse
			return -diffL > 0 ? 1 : -1;
		}
		int diff = nanos - o.nanos;
		if (diff != 0) {
			// nanos is reverse
			return -diff;
		}
		diff = seqNr - o.seqNr;
		if (diff != 0) {
			// seqNr is reverse
			return -diff;
		}
		return 0;
	}
}
