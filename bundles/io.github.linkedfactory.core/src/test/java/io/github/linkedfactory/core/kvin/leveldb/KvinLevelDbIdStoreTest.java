package io.github.linkedfactory.core.kvin.leveldb;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinException;
import io.github.linkedfactory.core.kvin.KvinListener;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.Record;
import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.util.Varint;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Tests KvinLevelDb with an external ID store.
 */
public class KvinLevelDbIdStoreTest {
	static final URI ITEM = URIs.createURI("http://example.org/machine");
	static final URI CHILD = URIs.createURI("http://example.org/machine/axis");
	static final URI PROPERTY = URIs.createURI("http://example.org/temperature");
	static final URI OTHER_PROPERTY = URIs.createURI("http://example.org/pressure");

	/**
	 * An ID store that records the calls that may create IDs.
	 */
	static class RecordingIdStore implements IdStore {
		final IdStore delegate;
		final List<Collection<URI>> creatingCalls = new ArrayList<>();
		final List<Set<Long>> uriLookups = new ArrayList<>();
		int singleUriLookups;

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
			delegate.flush();
		}
	}

	File directory;
	LevelDbIdStore sharedIds;
	RecordingIdStore ids;
	final List<KvinLevelDb> stores = new ArrayList<>();

	@Before
	public void setup() throws IOException {
		directory = Files.createTempDirectory("leveldb-ids").toFile();
		sharedIds = new LevelDbIdStore(new File(directory, "shared-ids"));
		ids = new RecordingIdStore(sharedIds);
	}

	@After
	public void cleanup() throws IOException {
		for (KvinLevelDb store : stores) {
			store.close();
		}
		sharedIds.close();
		FileUtils.deleteDirectory(directory);
	}

	KvinLevelDb open(String name) {
		KvinLevelDb store = new KvinLevelDb(new File(directory, name), ids);
		stores.add(store);
		return store;
	}

	void close(KvinLevelDb store) {
		stores.remove(store);
		store.close();
	}

	@Test
	public void storesTheIdsInTheIdStore() {
		KvinLevelDb store = open("store");
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0));

		assertNotEquals(0, sharedIds.getId(ITEM, IdKind.ITEM, false));
		assertNotEquals(0, sharedIds.getId(PROPERTY, IdKind.PROPERTY, false));
		assertNotEquals(0, sharedIds.getId(Kvin.DEFAULT_CONTEXT, IdKind.CONTEXT, false));
		// the IDs are written before the put returns
		assertFalse(sharedIds.hasPendingIds());
		assertFalse(KvinLevelDb.hasOwnIds(new File(directory, "store")));
		assertNull(store.getOwnIdStore());

		close(store);
		// the store does not close the ID store
		assertNotEquals(0, sharedIds.getId(ITEM, IdKind.ITEM, false));
	}

	@Test
	public void createsOnlyTheIdsOfNewUris() {
		KvinLevelDb store = open("store");
		List<KvinTuple> tuples = new ArrayList<>();
		for (int i = 0; i < 10; i++) {
			tuples.add(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, i, 0, (double) i));
		}
		store.put(tuples);
		// the IDs of a put are created together
		assertEquals(List.of(List.of(Kvin.DEFAULT_CONTEXT), List.of(ITEM), List.of(PROPERTY)), ids.creatingCalls);

		ids.creatingCalls.clear();
		store.put(List.of(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 20, 0, 2.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, PROPERTY, 20, 0, 3.0)));
		// the IDs of known URIs are only looked up
		assertEquals(List.of(List.of(CHILD)), ids.creatingCalls);
	}

	@Test
	public void reportsEachNewItemOnce() {
		KvinLevelDb first = open("first");
		KvinLevelDb second = open("second");
		List<URI> created = new CopyOnWriteArrayList<>();
		KvinListener listener = new KvinListener() {
			@Override
			public void entityCreated(URI item) {
				created.add(item);
			}

			@Override
			public void valueAdded(URI item, URI property, URI context, long time, long sequenceNr, Object value) {
			}
		};
		first.addListener(listener);
		second.addListener(listener);

		first.put(List.of(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0)));
		first.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, PROPERTY, 1, 0, 1.0));
		// the item already has an ID in the shared ID store
		second.put(List.of(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 2, 0, 2.0)));
		assertEquals(List.of(ITEM, CHILD), created);
	}

	@Test
	public void sharesTheIdsWithOtherStores() {
		KvinLevelDb first = open("first");
		KvinLevelDb second = open("second");
		first.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0));
		second.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, PROPERTY, 1, 0, 2.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 2, 0, 3.0));

		assertArrayEquals(first.toId(ITEM, PROPERTY, null, false), second.toId(ITEM, PROPERTY, null, false));
		assertEquals(sharedIds.getId(ITEM, IdKind.ITEM, false),
				Varint.readUnsigned(ByteBuffer.wrap(first.toId(ITEM, EntryType.SubjectToId, false))));
		// a store only has the values of its items
		assertEquals(List.of(), first.fetch(CHILD, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList());
		assertEquals(List.of(ITEM), first.descendants(ITEM, Kvin.DEFAULT_CONTEXT).toList());
		assertEquals(List.of(ITEM, CHILD), second.descendants(ITEM, Kvin.DEFAULT_CONTEXT).toList());
	}

	@Test
	public void readsTheValuesAfterReopening() {
		KvinLevelDb store = open("store");
		Record record = new Record(OTHER_PROPERTY, CHILD).append(new Record(PROPERTY, 4.0));
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, CHILD, PROPERTY, 1, 0, 2.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, OTHER_PROPERTY, 1, 0, record));
		close(store);

		store = open("store");
		assertEquals(1, store.fetch(ITEM, PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList().size());
		// records with properties and references use the IDs of the ID store
		Record fetched = (Record) store.fetch(ITEM, OTHER_PROPERTY, Kvin.DEFAULT_CONTEXT, 0).toList().get(0).value;
		assertEquals(CHILD, fetched.first(OTHER_PROPERTY).getValue());
		assertEquals(4.0, fetched.first(PROPERTY).getValue());
		assertEquals(List.of(PROPERTY), store.properties(CHILD, Kvin.DEFAULT_CONTEXT).toList());
		assertEquals(3, store.fetchAll().toList().size());
		// the items of the values database are found by URI again
		assertEquals(List.of(ITEM, CHILD), store.descendants(ITEM, Kvin.DEFAULT_CONTEXT).toList());
		assertEquals(List.of(CHILD), store.descendants(CHILD, Kvin.DEFAULT_CONTEXT).toList());
		assertEquals(List.of(ITEM), store.descendants(ITEM, Kvin.DEFAULT_CONTEXT, 1).toList());
		// items without values in the context are not listed
		assertTrue(store.delete(CHILD, Kvin.DEFAULT_CONTEXT));
		assertEquals(List.of(ITEM), store.descendants(ITEM, Kvin.DEFAULT_CONTEXT).toList());
	}

	@Test
	public void resolvesThePropertiesOfAnItemWithOneLookup() {
		KvinLevelDb store = open("store");
		URI third = URIs.createURI("http://example.org/speed");
		store.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, OTHER_PROPERTY, 1, 0, 2.0),
				new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, third, 1, 0, 3.0));
		close(store);

		ids = new RecordingIdStore(sharedIds);
		store = open("store");
		// opening the store resolves its items
		ids.uriLookups.clear();
		assertEquals(Set.of(PROPERTY, OTHER_PROPERTY, third), Set.copyOf(store.properties(ITEM, Kvin.DEFAULT_CONTEXT).toList()));
		assertEquals(3, store.fetch(ITEM, null, Kvin.DEFAULT_CONTEXT, 0).toList().size());
		assertEquals(0, ids.singleUriLookups);
		// one lookup for the listing and one for the fetch of all properties
		assertEquals(2, ids.uriLookups.size());
		assertEquals(3, ids.uriLookups.get(0).size());
	}

	@Test
	public void opensADirectoryOnlyWithTheIdsItWasWrittenWith() {
		KvinLevelDb own = new KvinLevelDb(new File(directory, "own"));
		own.put(new KvinTuple(Kvin.DEFAULT_CONTEXT, ITEM, PROPERTY, 1, 0, 1.0));
		own.close();
		close(open("external"));

		assertTrue(KvinLevelDb.hasOwnIds(new File(directory, "own")));
		assertThrows(KvinException.class, () -> open("own"));
		assertThrows(KvinException.class, () -> new KvinLevelDb(new File(directory, "external")));
		// both kinds of stores are opened again in the way they were written
		new KvinLevelDb(new File(directory, "own")).close();
		close(open("external"));
	}
}
