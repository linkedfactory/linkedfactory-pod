package io.github.linkedfactory.core.kvin.partitioned;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.iceberg.KvinIceberg;
import io.github.linkedfactory.core.kvin.iceberg.KvinIcebergOptions;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;

/**
 * Tests that KvinPartitioned merges the values of the hot stores and the archive, for both
 * types of hot stores, which use the IDs of the archive.
 */
@RunWith(Parameterized.class)
public class KvinPartitionedMergeTest {
	static final URI ITEM = URIs.createURI("http://example.org/machine");
	static final URI CHILD = URIs.createURI("http://example.org/machine/axis");
	static final URI PROPERTY = URIs.createURI("http://example.org/temperature");
	static final URI OTHER_PROPERTY = URIs.createURI("http://example.org/pressure");

	@Parameterized.Parameters(name = "{0}")
	public static List<Object[]> factories() {
		return List.of(new Object[]{"LevelDB", HotStore.LEVELDB}, new Object[]{"MemTable", HotStore.MEMTABLE});
	}

	final HotStore.Factory factory;
	File tempDir;
	KvinPartitioned store;

	public KvinPartitionedMergeTest(String name, HotStore.Factory factory) {
		this.factory = factory;
	}

	@Before
	public void setup() throws IOException {
		tempDir = Files.createTempDirectory("kvinPartitionedMerge").toFile();
		store = new KvinPartitioned(tempDir, null,
				KvinIcebergOptions.builder(new File(tempDir, "archive").toString()).build(), factory);
	}

	@After
	public void cleanup() throws IOException {
		store.close();
		FileUtils.deleteDirectory(tempDir);
	}

	@Test
	public void usesTheIdsOfTheArchive() throws IOException {
		assertSame(((KvinIceberg) store.archiveStore).getIdStore(), store.hotStore.sharedIdStore());
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 1.0));
		store.createNewHotDataStore();
		assertSame(store.sharedIds, store.hotStore.sharedIdStore());
		assertSame(store.sharedIds, store.hotStoreArchive.sharedIdStore());
	}

	/**
	 * Puts the values of each item, archives them, and puts the later values of each item.
	 */
	void splitBetweenArchiveAndHotStore(URI... items) {
		for (URI item : items) {
			store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, item, PROPERTY, 1, 1.0),
					new KvinTuple(Kvin.DEFAULT_CONTEXT, item, OTHER_PROPERTY, 1, 2.0));
		}
		store.runArchival();
		for (URI item : items) {
			store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, item, PROPERTY, 2, 3.0),
					new KvinTuple(Kvin.DEFAULT_CONTEXT, item, OTHER_PROPERTY, 2, 4.0));
		}
	}

	static List<String> series(List<KvinTuple> tuples) {
		return tuples.stream().map(t -> t.item.localPart() + " " + t.property.localPart() + " " + t.time).toList();
	}

	@Test
	public void mergesTheSeriesOfSeveralItems() {
		splitBetweenArchiveAndHotStore(ITEM, CHILD);

		// in the order of the IDs: ITEM and PROPERTY were written first
		assertEquals(List.of("machine temperature 2", "machine temperature 1", "machine pressure 2", "machine pressure 1",
						"axis temperature 2", "axis temperature 1", "axis pressure 2", "axis pressure 1"),
				series(store.fetch(List.of(CHILD, ITEM), List.of(), Kvin.DEFAULT_CONTEXT, KvinTuple.TIME_MAX_VALUE,
						0, 0, 0, null).toList()));
		// the limit applies to each series, also if its values are split between the stores
		assertEquals(List.of("machine temperature 2", "machine pressure 2", "axis temperature 2", "axis pressure 2"),
				series(store.fetch(List.of(CHILD, ITEM), List.of(), Kvin.DEFAULT_CONTEXT, KvinTuple.TIME_MAX_VALUE,
						0, 1, 0, null).toList()));
		// properties are also ordered by ID if they are given
		assertEquals(List.of("machine temperature 2", "machine pressure 2", "axis temperature 2", "axis pressure 2"),
				series(store.fetch(List.of(CHILD, ITEM), List.of(OTHER_PROPERTY, PROPERTY), Kvin.DEFAULT_CONTEXT,
						KvinTuple.TIME_MAX_VALUE, 0, 1, 0, null).toList()));
		// unknown items and properties have no values
		URI unknown = URIs.createURI("http://example.org/unknown");
		assertEquals(List.of("machine temperature 2"),
				series(store.fetch(List.of(unknown, ITEM), List.of(unknown, PROPERTY), Kvin.DEFAULT_CONTEXT,
						KvinTuple.TIME_MAX_VALUE, 0, 1, 0, null).toList()));
		assertEquals(List.of(), store.fetch(List.of(unknown), List.of(), Kvin.DEFAULT_CONTEXT,
				KvinTuple.TIME_MAX_VALUE, 0, 0, 0, null).toList());
	}

	@Test
	public void aggregatesTheMergedSeries() {
		splitBetweenArchiveAndHotStore(ITEM, CHILD);

		List<KvinTuple> sums = store.fetch(List.of(ITEM, CHILD), List.of(PROPERTY), Kvin.DEFAULT_CONTEXT, 10, 0, 0,
				10, "sum").toList();
		assertEquals(List.of(ITEM, CHILD), sums.stream().map(t -> t.item).toList());
		assertEquals(List.of(4.0, 4.0), sums.stream().map(t -> ((Number) t.value).doubleValue()).toList());
	}

	@Test
	public void returnsTheValueOfTheHotStoreForADuplicate() {
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 1.0));
		store.runArchival();
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 2.0));

		List<KvinTuple> tuples = store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList();
		assertEquals(List.of(2.0), tuples.stream().map(t -> t.value).toList());
	}
}
