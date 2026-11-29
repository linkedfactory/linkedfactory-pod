package io.github.linkedfactory.core.kvin.memtable;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.leveldb.LevelDbIdStore;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Tests KvinMemTable with an external ID store.
 */
public class KvinMemTableIdStoreTest {
	static final URI ITEM = URIs.createURI("http://example.org/machine");
	static final URI CHILD = URIs.createURI("http://example.org/machine/axis");
	static final URI PROPERTY = URIs.createURI("http://example.org/temperature");

	/**
	 * An ID store that records the calls that may create IDs.
	 */
	static class RecordingIdStore implements IdStore {
		final IdStore delegate;
		final List<Collection<URI>> creatingCalls = new ArrayList<>();
		final List<Set<Long>> uriLookups = new ArrayList<>();
		int singleUriLookups;
		int flushes;

		RecordingIdStore(IdStore delegate) {
			this.delegate = delegate;
		}

		@Override
		public long getId(URI uri, IdKind kind, boolean createIfNotExists) {
			return getIds(List.of(uri), kind, createIfNotExists).getOrDefault(uri, 0L);
		}

		@Override
		public Map<URI, Long> getIds(Collection<URI> uris, IdKind kind, boolean createIfNotExists) {
			if (createIfNotExists) {
				creatingCalls.add(List.copyOf(uris));
			}
			return delegate.getIds(uris, kind, createIfNotExists);
		}

		@Override
		public URI getUri(long id, IdKind kind) {
			singleUriLookups++;
			return delegate.getUri(id, kind);
		}

		@Override
		public Map<Long, URI> getUris(Collection<Long> ids, IdKind kind) {
			uriLookups.add(Set.copyOf(ids));
			return delegate.getUris(ids, kind);
		}

		@Override
		public void flush() {
			flushes++;
			delegate.flush();
		}
	}

	Path directory;
	LevelDbIdStore sharedIds;
	RecordingIdStore ids;

	@Before
	public void setup() throws IOException {
		directory = Files.createTempDirectory("memtable-ids");
		sharedIds = new LevelDbIdStore(directory.resolve("shared-ids").toFile());
		ids = new RecordingIdStore(sharedIds);
	}

	@After
	public void cleanup() throws IOException {
		sharedIds.close();
		FileUtils.deleteDirectory(directory.toFile());
	}

	KvinMemTable open(String name) throws IOException {
		return new KvinMemTable(directory.resolve(name), false, ids);
	}

	@Test
	public void storesTheIdsInTheIdStore() throws IOException {
		try (KvinMemTableCloser closer = new KvinMemTableCloser(open("store"))) {
			KvinMemTable store = closer.store;
			store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0));

			assertNotEquals(0, sharedIds.getId(ITEM, IdKind.ITEM, false));
			assertNotEquals(0, sharedIds.getId(PROPERTY, IdKind.PROPERTY, false));
			assertNotEquals(0, sharedIds.getId(Kvin.DEFAULT_CONTEXT, IdKind.CONTEXT, false));
			// the IDs are written before the put returns
			assertFalse(sharedIds.hasPendingIds());
			assertFalse(KvinMemTable.hasOwnIds(directory.resolve("store")));
		}
		// the store does not close the ID store
		assertNotEquals(0, sharedIds.getId(ITEM, IdKind.ITEM, false));
	}

	@Test
	public void createsOnlyTheIdsOfNewUris() throws IOException {
		try (KvinMemTableCloser closer = new KvinMemTableCloser(open("store"))) {
			KvinMemTable store = closer.store;
			store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0));
			assertEquals(List.of(List.of(Kvin.DEFAULT_CONTEXT), List.of(ITEM), List.of(PROPERTY)), ids.creatingCalls);

			ids.creatingCalls.clear();
			store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 2, 0, 2.0),
					new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, PROPERTY, 2, 0, 3.0));
			// the IDs of known URIs are only looked up
			assertEquals(List.of(List.of(CHILD)), ids.creatingCalls);
		}
	}

	@Test
	public void sharesTheIdsWithOtherStores() throws IOException {
		try (KvinMemTableCloser first = new KvinMemTableCloser(open("first"));
		     KvinMemTableCloser second = new KvinMemTableCloser(open("second"))) {
			first.store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0));
			second.store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, PROPERTY, 1, 0, 2.0),
					new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 2, 0, 3.0));

			assertEquals(first.store.toId(ITEM, IdKind.ITEM), second.store.toId(ITEM, IdKind.ITEM));
			assertEquals(first.store.toId(PROPERTY, IdKind.PROPERTY), second.store.toId(PROPERTY, IdKind.PROPERTY));
			// a store only has the values of its items
			assertEquals(List.of(), first.store.fetch(CHILD, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList());
			assertEquals(List.of(ITEM), first.store.descendants(ITEM, Kvin.DEFAULT_CONTEXT).toList());
			assertEquals(List.of(ITEM, CHILD), second.store.descendants(ITEM, Kvin.DEFAULT_CONTEXT).toList());
		}
	}

	@Test
	public void readsTheValuesAfterReopening() throws IOException {
		try (KvinMemTableCloser closer = new KvinMemTableCloser(open("store"))) {
			closer.store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0),
					new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, PROPERTY, 1, 0, 2.0));
		}
		try (KvinMemTableCloser closer = new KvinMemTableCloser(open("store"))) {
			KvinMemTable store = closer.store;
			assertEquals(1, store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList().size());
			assertEquals(List.of(PROPERTY), store.properties(CHILD, Kvin.DEFAULT_CONTEXT).toList());
			// the items of the table files are found by URI again
			assertEquals(List.of(ITEM, CHILD), store.descendants(ITEM, Kvin.DEFAULT_CONTEXT).toList());
			assertEquals(List.of(CHILD), store.descendants(CHILD, Kvin.DEFAULT_CONTEXT).toList());
		}
	}

	@Test
	public void resolvesThePropertiesOfAnItemWithOneLookup() throws IOException {
		URI other = URIs.createURI("http://example.org/pressure");
		URI third = URIs.createURI("http://example.org/speed");
		try (KvinMemTableCloser closer = new KvinMemTableCloser(open("store"))) {
			closer.store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0),
					new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, other, 1, 0, 2.0),
					new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, third, 1, 0, 3.0));
		}
		try (KvinMemTableCloser closer = new KvinMemTableCloser(open("store"))) {
			// opening the store resolves its items
			ids.uriLookups.clear();
			ids.singleUriLookups = 0;
			assertEquals(List.of(other, third, PROPERTY), closer.store.properties(ITEM, Kvin.DEFAULT_CONTEXT).toList());
			assertEquals(3, closer.store.fetch(ITEM, null, Kvin.DEFAULT_CONTEXT, 0).toList().size());
			assertEquals(0, ids.singleUriLookups);
			// the fetch finds the URIs in the cache of the store
			assertEquals(List.of(Set.of(1L, 2L, 3L)), ids.uriLookups);
		}
	}

	@Test
	public void opensADirectoryOnlyWithTheIdsItWasWrittenWith() throws IOException {
		try (KvinMemTableCloser closer = new KvinMemTableCloser(new KvinMemTable(directory.resolve("own")))) {
			closer.store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0));
		}
		try (KvinMemTableCloser closer = new KvinMemTableCloser(open("external"))) {
			closer.store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0));
		}

		assertTrue(KvinMemTable.hasOwnIds(directory.resolve("own")));
		assertThrows(IOException.class, () -> open("own"));
		assertThrows(IOException.class, () -> new KvinMemTable(directory.resolve("external")));
	}

	/**
	 * Closes a store at the end of a try block.
	 */
	record KvinMemTableCloser(KvinMemTable store) implements AutoCloseable {
		@Override
		public void close() {
			store.close();
		}
	}
}
