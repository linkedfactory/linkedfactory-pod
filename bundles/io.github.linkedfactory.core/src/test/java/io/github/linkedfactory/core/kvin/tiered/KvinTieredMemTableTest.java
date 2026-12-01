package io.github.linkedfactory.core.kvin.tiered;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.iceberg.KvinIcebergOptions;
import io.github.linkedfactory.core.kvin.memtable.KvinMemTable;
import io.github.linkedfactory.core.kvin.Record;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Tests KvinTiered with KvinMemTable hot stores.
 */
public class KvinTieredMemTableTest {
	static final URI ITEM = URIs.createURI("http://example.org/machine");
	static final URI CHILD = URIs.createURI("http://example.org/machine/axis");
	static final URI PROPERTY = URIs.createURI("http://example.org/temperature");
	static final URI OTHER_PROPERTY = URIs.createURI("http://example.org/pressure");

	File tempDir;
	KvinTiered store;

	@Before
	public void setup() throws IOException {
		tempDir = Files.createTempDirectory("kvinTieredMemTable").toFile();
		store = open();
	}

	@After
	public void cleanup() throws IOException {
		store.close();
		FileUtils.deleteDirectory(tempDir);
	}

	KvinTiered open() throws IOException {
		return new KvinTiered(tempDir, null,
				KvinIcebergOptions.builder(new File(tempDir, "archive").toString()).build(), HotStore.MEMTABLE);
	}

	static List<Long> times(List<KvinTuple> tuples) {
		return tuples.stream().map(t -> t.time).toList();
	}

	@Test
	public void archivesLargerHotStoresInMoreThreads() {
		long part = KvinTiered.ARCHIVE_PART_BYTES;
		assertEquals("a hot store of unknown size", 1, KvinTiered.archiveParts(-1));
		assertEquals(1, KvinTiered.archiveParts(0));
		assertEquals(1, KvinTiered.archiveParts(2 * part - 1));
		assertEquals(Math.min(2, KvinTiered.ARCHIVE_THREADS), KvinTiered.archiveParts(2 * part));
		assertEquals(KvinTiered.ARCHIVE_THREADS, KvinTiered.archiveParts(100 * part));
		assertTrue(KvinTiered.ARCHIVE_THREADS >= 1 && KvinTiered.ARCHIVE_THREADS <= 4);
	}

	@Test
	public void usesMemTableHotStores() {
		assertTrue(store.hotStore instanceof KvinMemTable);
	}

	@Test
	public void archivesTheHotStore() {
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 1.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 2, 2.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, OTHER_PROPERTY, 1, 3.0));
		File archivedPath = store.hotStorePath;
		store.runArchival();

		assertEquals(0, store.hotStore.fetchAll().toList().size());
		assertNull(store.hotStoreArchive);
		assertFalse(archivedPath.exists());
		assertEquals(List.of(2L, 1L), times(store.archiveStore.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList()));

		// archived and hot values are merged
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 3, 4.0));
		List<KvinTuple> tuples = store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList();
		assertEquals(List.of(3L, 2L, 1L), times(tuples));
		assertEquals(4.0, tuples.get(0).value);
		assertEquals(2, store.properties(ITEM, Kvin.DEFAULT_CONTEXT).toList().size());
	}

	@Test
	public void archivesTheRecordsOfAHotStoreWithTheIdsOfTheArchive() {
		List<Object> values = List.of(1, 2L, 3.5f, 4.5, "text", true, URIs.createURI("http://example.org/value"),
				new Record(OTHER_PROPERTY, 7.0), new Object[]{1, "a"}, java.math.BigInteger.TEN,
				new java.math.BigDecimal("1.25"), (short) 3);
		for (int i = 0; i < values.size(); i++) {
			store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, i + 1, i % 3, 0, values.get(i)));
		}
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, OTHER_PROPERTY, 1, "child"));
		List<KvinTuple> hot = store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList();
		// the hot store uses the IDs of the archive, so archival hands over its records
		assertNotNull(store.hotStore.fetchAllRecords(2));

		store.runArchival();
		List<KvinTuple> archived = store.archiveStore.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList();
		assertEquals(hot.size(), archived.size());
		for (int i = 0; i < hot.size(); i++) {
			assertEquals(hot.get(i).time, archived.get(i).time);
			assertEquals(hot.get(i).nanos, archived.get(i).nanos);
			Object expected = hot.get(i).value, actual = archived.get(i).value;
			if (expected instanceof Object[] array) {
				assertTrue(java.util.Arrays.equals(array, (Object[]) actual));
			} else {
				assertEquals(expected, actual);
			}
		}
		assertEquals("child", store.fetch(CHILD, OTHER_PROPERTY, Kvin.DEFAULT_CONTEXT, 0).next().value);
	}

	@Test
	public void archivesAHotStoreWithOwnIdsThroughItsUris() throws IOException {
		store.close();
		FileUtils.deleteDirectory(tempDir);
		// a hot store of an earlier version with its own URI-ID mappings
		try (KvinMemTable own = new KvinMemTable(new File(tempDir, "hot-1").toPath())) {
			own.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, OTHER_PROPERTY, 1, "first"),
					new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 2, 2.0),
					new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 1.0));
		}
		store = open();
		assertNull(store.hotStore.sharedIdStore());
		assertNull(store.hotStore.fetchAllRecords(1));

		store.runArchival();
		assertEquals(List.of(2L, 1L), times(store.archiveStore.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList()));
		assertEquals("first", store.archiveStore.fetch(CHILD, OTHER_PROPERTY, Kvin.DEFAULT_CONTEXT, 0).next().value);
	}

	@Test
	public void mergesNanosOfArchivedAndHotValues() {
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 0, 1.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 600, 0, 2.0));
		store.runArchival();
		assertEquals(List.of(600, 0), store.archiveStore.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList()
				.stream().map(t -> t.nanos).toList());

		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 300, 0, 3.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 999_999, 0, 4.0),
				// replaces the archived value with the same time, nanoseconds and sequence number
				new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 600, 0, 5.0));
		List<KvinTuple> tuples = store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList();
		assertEquals(List.of(999_999, 600, 300, 0), tuples.stream().map(t -> t.nanos).toList());
		assertEquals(List.of(4.0, 5.0, 3.0, 1.0), tuples.stream().map(t -> t.value).toList());
	}

	@Test
	public void readsAndDeletesHotValues() {
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 1.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, PROPERTY, 1, 2.0));

		assertEquals(List.of(ITEM, CHILD), store.descendants(ITEM, Kvin.DEFAULT_CONTEXT).toList());
		assertEquals(1, store.delete(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 1, 1));
		assertEquals(List.of(), store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList());
		assertTrue(store.delete(CHILD, Kvin.DEFAULT_CONTEXT));
		assertEquals(List.of(), store.descendants(ITEM, Kvin.DEFAULT_CONTEXT).toList());
	}

	@Test
	public void keepsHotValuesAfterReopening() throws IOException {
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 1.0));
		store.close();

		store = open();
		assertEquals(List.of(1L), times(store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList()));
	}

	@Test
	public void archivesAnInterruptedArchivalAfterReopening() throws IOException {
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 1.0));
		// archival stops after the hot store was moved
		store.createNewHotDataStore();
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 2, 2.0));
		store.close();

		store = open();
		assertNotNull(store.hotStoreArchive);
		assertEquals(List.of(2L, 1L), times(store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList()));

		store.runArchival();
		assertNull(store.hotStoreArchive);
		assertEquals(List.of(1L), times(store.archiveStore.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList()));
		assertEquals(List.of(2L, 1L), times(store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList()));
	}

	@Test
	public void unmapsTheArchivedHotStore() throws Exception {
		org.junit.Assume.assumeTrue(java.nio.file.Files.isReadable(java.nio.file.Path.of("/proc/self/maps")));
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 1.0));
		String archived = store.hotStorePath.toPath().toRealPath().toString();
		assertTrue(mappedFiles().stream().anyMatch(file -> file.startsWith(archived + "/")));

		store.runArchival();
		assertEquals(List.of(), mappedFiles().stream().filter(file -> file.startsWith(archived + "/")).toList());
	}

	static List<String> mappedFiles() throws IOException {
		try (var lines = java.nio.file.Files.lines(java.nio.file.Path.of("/proc/self/maps"))) {
			return lines.map(line -> line.indexOf('/') < 0 ? "" : line.substring(line.indexOf('/'))).toList();
		}
	}

	@Test
	public void keepsListenersOfTheHotStoreAfterArchival() {
		List<KvinTuple> values = new java.util.concurrent.CopyOnWriteArrayList<>();
		List<URI> items = new java.util.concurrent.CopyOnWriteArrayList<>();
		store.addListener(new io.github.linkedfactory.core.kvin.KvinListener() {
			@Override
			public void entityCreated(URI item) {
				items.add(item);
			}

			@Override
			public void valueAdded(URI item, URI property, URI context, long time, long seqNr, Object value) {
				values.add(new KvinTuple(context, item, property, time, (int) seqNr, value));
			}
		});
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 1.0));
		store.runArchival();
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 2, 2.0));

		assertEquals(List.of(1L, 2L), times(values));
		// the hot stores use the IDs of the archive, so a new hot store does not report the item again
		assertEquals(List.of(ITEM), items);
	}
}
