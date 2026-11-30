package io.github.linkedfactory.core.kvin.tiered;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.iceberg.KvinIcebergOptions;
import net.enilink.commons.iterator.IExtendedIterator;
import net.enilink.commons.iterator.NiceIterator;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.LongStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests that an archival does not close a hot store while a fetch still reads its values.
 */
public class KvinTieredReadDuringArchivalTest {
	static final URI ITEM = URIs.createURI("http://example.org/item");
	static final URI PROPERTY = URIs.createURI("http://example.org/property");
	static final int VALUES = 100;

	// set before a store is created, as createArchiveStore runs in the super constructor
	static Kvin archive;

	File tempDir;
	KvinTiered store;
	ExecutorService executor;

	@Before
	public void setup() throws IOException {
		tempDir = Files.createTempDirectory("kvinTieredReadDuringArchival").toFile();
		executor = Executors.newCachedThreadPool();
	}

	@After
	public void cleanup() throws IOException {
		executor.shutdownNow();
		if (store != null) {
			store.close();
		}
		archive = null;
		FileUtils.deleteDirectory(tempDir);
	}

	KvinIcebergOptions archiveOptions() {
		return KvinIcebergOptions.builder(new File(tempDir, "archive").toString()).build();
	}

	static List<KvinTuple> values() {
		List<KvinTuple> tuples = new ArrayList<>();
		for (int time = 1; time <= VALUES; time++) {
			tuples.add(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, time, (double) time));
		}
		return tuples;
	}

	// the times of all values, newest first, as a fetch returns them
	static List<Long> allTimes() {
		return LongStream.rangeClosed(1, VALUES).map(time -> VALUES + 1 - time).boxed().toList();
	}

	static List<Long> readRest(KvinTuple first, IExtendedIterator<KvinTuple> tuples) {
		List<Long> times = new ArrayList<>(List.of(first.time));
		while (tuples.hasNext()) {
			times.add(tuples.next().time);
		}
		return times;
	}

	@Test
	public void archivalWaitsForAReaderOfTheHotStore() throws Exception {
		store = new KvinTiered(tempDir, null, archiveOptions(), HotStore.MEMTABLE);
		store.put(values());
		HotStore hotStore = store.hotStore;
		File hotStorePath = store.hotStorePath;

		IExtendedIterator<KvinTuple> tuples = store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0);
		KvinTuple first = tuples.next();
		Future<?> archival = executor.submit(store::runArchival);

		// the archival cannot replace the hot store while the fetch reads it
		assertThrows(TimeoutException.class, () -> archival.get(300, TimeUnit.MILLISECONDS));
		assertSame(hotStore, store.hotStore);
		assertTrue(hotStorePath.exists());

		assertEquals(allTimes(), readRest(first, tuples));
		archival.get(30, TimeUnit.SECONDS);
		assertFalse(hotStorePath.exists());
		assertEquals(allTimes(), store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList().stream()
				.map(t -> t.time).toList());
	}

	@Test
	public void archivalKeepsTheArchivedHotStoreOpenForAReader() throws Exception {
		CountDownLatch writing = new CountDownLatch(1), release = new CountDownLatch(1);
		archive = mock(Kvin.class);
		when(archive.fetch(anyList(), anyList(), any(), anyLong(), anyLong(), anyLong(), anyLong(), any()))
				.thenAnswer(invocation -> NiceIterator.emptyIterator());
		doAnswer(invocation -> {
			writing.countDown();
			assertTrue(release.await(30, TimeUnit.SECONDS));
			return null;
		}).when(archive).put(any(Iterable.class));
		store = new KvinTiered(tempDir, null, archiveOptions(), HotStore.MEMTABLE) {
			@Override
			protected Kvin createArchiveStore(KvinIcebergOptions archiveOptions) {
				return archive;
			}
		};
		store.put(values());
		File archivedPath = store.hotStorePath;

		// the archival has started a new hot store and writes the values of the previous one
		Future<?> archival = executor.submit(store::runArchival);
		assertTrue(writing.await(30, TimeUnit.SECONDS));
		IExtendedIterator<KvinTuple> tuples = store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0);
		KvinTuple first = tuples.next();
		release.countDown();

		// the archival cannot close the archived hot store while the fetch reads it
		assertThrows(TimeoutException.class, () -> archival.get(300, TimeUnit.MILLISECONDS));
		assertNotNull(store.hotStoreArchive);
		assertTrue(archivedPath.exists());

		assertEquals(allTimes(), readRest(first, tuples));
		archival.get(30, TimeUnit.SECONDS);
		assertNull(store.hotStoreArchive);
		assertFalse(archivedPath.exists());
	}
}
