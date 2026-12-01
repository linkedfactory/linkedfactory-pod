package io.github.linkedfactory.core.kvin.iceberg;

import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.hadoop.HadoopTables;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class IcebergIdStoreTest {
	private Path directory;
	private IcebergIdStore store;

	@Before
	public void setUp() throws Exception {
		directory = Path.of("target", "iceberg-id-tests", UUID.randomUUID().toString()).toAbsolutePath();
		Files.createDirectories(directory);
		store = new IcebergIdStore(directory.toString());
	}

	@After
	public void tearDown() throws Exception {
		store.close();
		FileUtils.deleteDirectory(directory.toFile());
	}

	@Test
	public void bulkInterfaceResolvesCachedPendingAndPersistedMappingsForEveryKind() {
		URI first = URIs.createURI("urn:ids:first");
		URI second = URIs.createURI("urn:ids:second");
		URI missing = URIs.createURI("urn:ids:missing");
		IdStore ids = store;
		for (IdKind kind : IdKind.values()) {
			assertTrue(ids.getIds(List.of(), kind, true).isEmpty());
			assertTrue(ids.getUris(List.of(), kind).isEmpty());
			assertEquals(Map.of(first, 1L), ids.getIds(List.of(first, first), kind, true));
			store.flush();
			try (var reader = new IcebergIdStore(directory.toString())) {
				assertEquals(Map.of(first, 1L), reader.getIds(List.of(first, missing, first), kind, false));
				assertEquals(Map.of(1L, first), reader.getUris(List.of(1L, 1L), kind));
			}
			assertEquals(Map.of(first, 1L, second, 2L),
					ids.getIds(List.of(first, second, second), kind, true));
			assertEquals(Map.of(1L, first, 2L, second), ids.getUris(List.of(2L, 1L, 2L), kind));
			assertThrows(IllegalStateException.class, () -> ids.getUris(List.of(3L), kind));
			store.flush();
		}
	}

	@Test
	public void stagesAllKindsAndFlushesDurableMappingsWithoutARecordTable() {
		Map<IdKind, URI> uris = new EnumMap<>(IdKind.class);
		for (IdKind kind : IdKind.values()) {
			URI uri = URIs.createURI("urn:ids:" + kind);
			uris.put(kind, uri);
			assertEquals(0, store.getId(uri, kind, false));
			long id = store.getId(uri, kind, true);
			assertEquals(1, id);
			assertEquals(id, store.getId(uri, kind, false));
			assertEquals(uri, store.getUri(id, kind));
		}
		HadoopTables tables = new HadoopTables(new Configuration());
		for (String name : List.of("items", "contexts", "properties")) {
			assertNull(tables.load(directory.resolve("iceberg-ids").resolve(name).toString()).currentSnapshot());
		}
		store.flush();
		store.close();
		store = new IcebergIdStore(directory.toString());
		for (var entry : uris.entrySet()) {
			assertEquals(1, store.getId(entry.getValue(), entry.getKey(), false));
			assertEquals(entry.getValue(), store.getUri(1, entry.getKey()));
		}
		assertEquals(0, store.getId(uris.get(IdKind.PROPERTY), IdKind.CONTEXT, false));
		assertEquals(0, store.getId(uris.get(IdKind.CONTEXT), IdKind.PROPERTY, false));
		assertFalse(Files.exists(directory.resolve("iceberg")));
	}

	@Test
	public void independentInstancesCoordinateStagedAllocationsAndRefreshMisses() {
		URI first = URIs.createURI("urn:ids:first");
		URI second = URIs.createURI("urn:ids:second");
		try (var other = new IcebergIdStore(directory.toString())) {
			assertEquals(0, other.getId(first, IdKind.ITEM, false));
			long firstId = store.getId(first, IdKind.ITEM, true);
			long secondId = other.getId(second, IdKind.ITEM, true);
			assertNotEquals(firstId, secondId);
			assertEquals(firstId, other.getId(first, IdKind.ITEM, true));
			other.flush();
			assertEquals(secondId, store.getId(second, IdKind.ITEM, false));
			assertEquals(second, store.getUri(secondId, IdKind.ITEM));
			assertEquals(firstId, store.getId(first, IdKind.ITEM, true));
			store.flush();
		}
	}

	@Test
	public void concurrentAllocatorsNeverDuplicateIdsOrUriMappings() throws Exception {
		try (var other = new IcebergIdStore(directory.toString());
			 var executor = Executors.newFixedThreadPool(2)) {
			var first = executor.submit(() -> allocate(store, "first"));
			var second = executor.submit(() -> allocate(other, "second"));
			List<Long> ids = new ArrayList<>(first.get(30, TimeUnit.SECONDS));
			ids.addAll(second.get(30, TimeUnit.SECONDS));
			assertEquals(ids.size(), new HashSet<>(ids).size());
			assertEquals(store.getId(URIs.createURI("urn:ids:shared"), IdKind.PROPERTY, false),
					other.getId(URIs.createURI("urn:ids:shared"), IdKind.PROPERTY, false));
		}
	}

	private List<Long> allocate(IcebergIdStore ids, String prefix) {
		List<Long> result = new ArrayList<>();
		for (int i = 0; i < 4; i++) {
			result.add(ids.getId(URIs.createURI("urn:ids:" + prefix + ":" + i), IdKind.ITEM, true));
			ids.getId(URIs.createURI("urn:ids:shared"), IdKind.PROPERTY, true);
			ids.flush();
		}
		return result;
	}

	@Test
	public void automaticFlushBoundsPendingMappingsAndCloseFlushesTheRemainder() throws Exception {
		List<URI> uris = new ArrayList<>();
		for (int i = 0; i < 8193; i++) {
			uris.add(URIs.createURI("urn:ids:batch:" + i));
		}
		Map<URI, Long> mappings = store.resolveIds(uris, IdKind.ITEM, true);
		assertEquals(8193, mappings.size());
		var table = new HadoopTables(new Configuration()).load(directory.resolve("iceberg-ids/items").toString());
		assertEquals("8192", table.currentSnapshot().summary().get("total-records"));
		assertEquals(uris.getLast(), store.getUri(mappings.get(uris.getLast()), IdKind.ITEM));
		store.close();
		store = new IcebergIdStore(directory.toString());
		assertEquals(mappings, store.resolveIds(uris, IdKind.ITEM, false));
		table.refresh();
		try (var files = table.newScan().planFiles()) {
			assertEquals(2, java.util.stream.StreamSupport.stream(files.spliterator(), false).count());
		}
	}

	private org.apache.iceberg.Table table(String name) {
		return new HadoopTables(new Configuration()).load(directory.resolve("iceberg-ids").resolve(name).toString());
	}

	private static List<org.apache.iceberg.DataFile> dataFiles(org.apache.iceberg.Table table) throws Exception {
		table.refresh();
		List<org.apache.iceberg.DataFile> files = new ArrayList<>();
		try (var tasks = table.newScan().includeColumnStats().planFiles()) {
			tasks.forEach(task -> files.add(task.file().copy()));
		}
		return files;
	}

	private static List<Long> ids(org.apache.iceberg.Table table, org.apache.iceberg.DataFile file) throws Exception {
		List<Long> ids = new ArrayList<>();
		try (var rows = org.apache.iceberg.parquet.Parquet.read(table.io().newInputFile(file.location()))
				.project(table.schema())
				.createReaderFunc(schema -> org.apache.iceberg.data.parquet.GenericParquetReaders.buildReader(table.schema(), schema))
				.build()) {
			for (Object row : rows) {
				ids.add((Long) ((org.apache.iceberg.data.Record) row).get(0));
			}
		}
		return ids;
	}

	private List<URI> flushOneItemEach(String prefix, int count) {
		List<URI> uris = new ArrayList<>();
		for (int i = 0; i < count; i++) {
			URI uri = URIs.createURI("urn:ids:" + prefix + ":" + i);
			uris.add(uri);
			store.getId(uri, IdKind.ITEM, true);
			store.flush();
		}
		return uris;
	}

	private void assertResolves(List<URI> uris) {
		try (var reader = new IcebergIdStore(directory.toString())) {
			Map<URI, Long> ids = reader.getIds(uris, IdKind.ITEM, false);
			assertEquals(uris.size(), ids.size());
			for (URI uri : uris) {
				assertEquals(uri, reader.getUri(ids.get(uri), IdKind.ITEM));
			}
		}
	}

	@Test
	public void sizesTheBloomFilterForTheRowsOfARowGroup() {
		// 1000 values need about 2600 bytes for a false positive rate of 0.01%
		assertEquals(4096, IcebergIdStore.bloomFilterBytes(1000, 45));
		// a row group has about 19000 rows of 55 bytes
		assertEquals(65536, IcebergIdStore.bloomFilterBytes(100_000, 45));
		assertEquals(65536, IcebergIdStore.bloomFilterBytes(1_000_000, 45));
		// shorter URIs give more rows per row group
		assertEquals(262144, IcebergIdStore.bloomFilterBytes(1_000_000, 10));
		assertEquals(32, IcebergIdStore.bloomFilterBytes(1, 45));
		// at most about 95000 rows of the shortest URIs fit into a row group
		assertEquals(262144, IcebergIdStore.bloomFilterBytes(Long.MAX_VALUE, 0));
	}

	@Test
	public void writesSmallFilesWithBloomFiltersForTheUris() throws Exception {
		List<URI> uris = new ArrayList<>();
		for (int i = 0; i < 1000; i++) {
			uris.add(URIs.createURI("http://example.org/plant/line" + (i % 50) + "/machine" + i));
		}
		store.getIds(uris, IdKind.ITEM, true);
		store.flush();

		List<org.apache.iceberg.DataFile> files = dataFiles(table("items"));
		assertEquals(1, files.size());
		// a Bloom filter of the default size alone has 1 MB
		assertTrue("File size: " + files.get(0).fileSizeInBytes(), files.get(0).fileSizeInBytes() < 32 * 1024);
		try (var reader = org.apache.parquet.hadoop.ParquetFileReader.open(org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(
				new org.apache.hadoop.fs.Path(files.get(0).location()), new Configuration()))) {
			var block = reader.getFooter().getBlocks().get(0);
			var filter = reader.readBloomFilter(block.getColumns().get(1));
			assertNotNull(filter);
			for (URI uri : uris) {
				assertTrue(filter.findHash(filter.hash(org.apache.parquet.io.api.Binary.fromString(uri.toString()))));
			}
		}
		assertResolves(uris);
	}

	@Test
	public void keepsOnlyTheLatestMetadataFiles() throws Exception {
		flushOneItemEach("metadata", 30);
		store.awaitCompaction();

		var table = table("items");
		// the store deletes the old metadata files itself, without the threads of Iceberg
		assertEquals("false", table.properties().get(org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED));
		long metadataFiles;
		try (var paths = Files.list(directory.resolve("iceberg-ids/items/metadata"))) {
			metadataFiles = paths.filter(path -> path.toString().endsWith(".metadata.json")).count();
		}
		// the current version and at most write.metadata.previous-versions-max earlier versions
		assertTrue("Metadata files: " + metadataFiles, metadataFiles <= 11);
	}

	@Test
	public void setsTheMetadataPropertiesOfTablesOfEarlierVersions() throws Exception {
		store.close();
		var table = table("items");
		table.updateProperties().remove(org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED)
				.set(org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "3").commit();

		store = new IcebergIdStore(directory.toString());
		table.refresh();
		assertEquals("false", table.properties().get(org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED));
		// a property that is set keeps its value
		assertEquals("3", table.properties().get(org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX));

		// the store keeps the current and three earlier versions
		flushOneItemEach("versions", 10);
		store.awaitCompaction();
		try (var paths = Files.list(directory.resolve("iceberg-ids/items/metadata"))) {
			assertEquals(4, paths.filter(path -> path.toString().endsWith(".metadata.json")).count());
		}
	}

	@Test
	public void expiresSnapshotsOfTheIdTablesAfterOneMinuteByDefault() throws Exception {
		assertEquals(Long.toString(IcebergIdStore.ID_SNAPSHOT_MAX_AGE_MS),
				table("items").properties().get(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS));
		store.close();
		var table = table("items");
		table.updateProperties().remove(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS).commit();
		table("contexts").updateProperties().set(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS, "5000").commit();

		store = new IcebergIdStore(directory.toString());
		// tables of earlier versions get the default; a property that is set keeps its value
		assertEquals(Long.toString(IcebergIdStore.ID_SNAPSHOT_MAX_AGE_MS),
				table("items").properties().get(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS));
		assertEquals("5000", table("contexts").properties().get(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS));
	}

	@Test
	public void expiresOldSnapshotsWhenATableHasMany() throws Exception {
		store.close();
		// every replaced snapshot is old enough to expire
		table("items").updateProperties().set(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS, "0").commit();
		store = new IcebergIdStore(directory.toString());

		int flushes = IcebergIdStore.ID_SNAPSHOTS_BEFORE_EXPIRY + 50;
		List<URI> uris = flushOneItemEach("expiry", flushes);
		store.awaitCompaction();
		long snapshots = java.util.stream.StreamSupport.stream(table("items").snapshots().spliterator(), false).count();
		assertTrue("snapshots: " + snapshots, snapshots <= IcebergIdStore.ID_SNAPSHOTS_BEFORE_EXPIRY + 1);

		// the files of the remaining snapshots are kept
		store.close();
		store = new IcebergIdStore(directory.toString());
		assertEquals(uris.size(), store.getIds(uris, IdKind.ITEM, false).size());
	}

	@Test
	public void turnsOffTheDeletionOfOldMetadataFilesByIceberg() throws Exception {
		store.close();
		var table = table("items");
		table.updateProperties().set(org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true").commit();

		store = new IcebergIdStore(directory.toString());
		table.refresh();
		assertEquals("false", table.properties().get(org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED));
	}

	private IcebergIdStore openWithMirror() {
		return new IcebergIdStore(KvinIcebergOptions.builder(directory.toString())
				.idCacheDirectory(directory.resolve("id-cache")).build());
	}

	private void deleteDataFiles() throws Exception {
		try (var paths = Files.list(directory.resolve("iceberg-ids/data"))) {
			for (Path path : paths.toList()) {
				Files.delete(path);
			}
		}
	}

	@Test
	public void answersLookupsFromTheLocalCopy() throws Exception {
		store.close();
		store = openWithMirror();
		List<URI> uris = new ArrayList<>();
		for (int i = 0; i < 100; i++) {
			uris.add(URIs.createURI("urn:ids:mirror:" + i));
		}
		Map<URI, Long> created = store.getIds(uris, IdKind.ITEM, true);
		store.flush();
		store.close();

		// without the data files of the tables, only the local copy has the mappings
		deleteDataFiles();
		store = openWithMirror();
		assertEquals(created, store.getIds(uris, IdKind.ITEM, false));
		Map<Long, URI> reverse = new java.util.HashMap<>();
		created.forEach((uri, id) -> reverse.put(id, uri));
		assertEquals(reverse, store.getUris(reverse.keySet(), IdKind.ITEM));
	}

	@Test
	public void copiesTheMappingsThatLookupsRead() throws Exception {
		URI item = URIs.createURI("urn:ids:mirror:read");
		URI property = URIs.createURI("urn:ids:mirror:property");
		long itemId = store.getId(item, IdKind.ITEM, true);
		long propertyId = store.getId(property, IdKind.PROPERTY, true);
		store.flush();
		store.close();

		store = openWithMirror();
		assertEquals(itemId, store.getId(item, IdKind.ITEM, false));
		assertEquals(property, store.getUri(propertyId, IdKind.PROPERTY));
		store.close();

		deleteDataFiles();
		store = openWithMirror();
		assertEquals(itemId, store.getId(item, IdKind.ITEM, false));
		assertEquals(property, store.getUri(propertyId, IdKind.PROPERTY));
		// unknown URIs are not copied
		assertEquals(0, store.getId(URIs.createURI("urn:ids:mirror:unknown"), IdKind.ITEM, false));
	}

	@Test
	public void clearsTheLocalCopyOfReplacedTables() throws Exception {
		store.close();
		store = openWithMirror();
		URI first = URIs.createURI("urn:ids:mirror:first");
		assertEquals(1, store.getId(first, IdKind.ITEM, true));
		store.flush();
		store.close();

		// a new archive at the same location assigns the ID to another URI
		FileUtils.deleteDirectory(directory.resolve("iceberg-ids").toFile());
		store = openWithMirror();
		URI second = URIs.createURI("urn:ids:mirror:second");
		assertEquals(1, store.getId(second, IdKind.ITEM, true));
		store.flush();
		assertEquals(second, store.getUri(1, IdKind.ITEM));
		assertEquals(2, store.getId(first, IdKind.ITEM, true));
	}

	@Test
	public void readsTheTablesIfTheLocalCopyIsInUse() throws Exception {
		store.close();
		store = openWithMirror();
		URI uri = URIs.createURI("urn:ids:mirror:shared");
		long id = store.getId(uri, IdKind.ITEM, true);
		store.flush();
		// the copy is open in the first store
		try (var other = openWithMirror()) {
			assertEquals(id, other.getId(uri, IdKind.ITEM, false));
			assertEquals(uri, other.getUri(id, IdKind.ITEM));
		}
	}

	@Test
	public void newUrisAreNotLookedUpInTheTablesOfACompleteLocalCopy() throws Exception {
		store.close();
		store = openWithMirror();
		// own appends and the compactions between them keep the copy complete
		List<URI> uris = flushOneItemEach("complete", 20);
		store.awaitCompaction();

		long reads = store.dataFileReads();
		assertEquals(0, store.getId(URIs.createURI("urn:ids:complete:unknown"), IdKind.ITEM, false));
		URI created = URIs.createURI("urn:ids:complete:new");
		long id = store.getId(created, IdKind.ITEM, true);
		store.flush();
		assertEquals(id, store.getId(created, IdKind.ITEM, false));
		assertEquals(uris.size() + 1, store.getIds(new ArrayList<>(List.of(created)) {{
			addAll(uris);
		}}, IdKind.ITEM, false).size());
		assertEquals("lookups of a complete copy read no data files", reads, store.dataFileReads());

		// the copy stays complete when the store is opened again
		store.close();
		store = openWithMirror();
		assertEquals(0, store.getId(URIs.createURI("urn:ids:complete:unknown2"), IdKind.ITEM, false));
		assertEquals(0, store.dataFileReads());
	}

	@Test
	public void copiesTheAppendsOfOtherStoresIntoTheLocalCopy() throws Exception {
		store.close();
		store = openWithMirror();
		URI own = URIs.createURI("urn:ids:catchup:own");
		long ownId = store.getId(own, IdKind.ITEM, true);
		store.flush();
		store.close();

		// a store without the local copy appends two mappings
		store = new IcebergIdStore(directory.toString());
		URI first = URIs.createURI("urn:ids:catchup:first");
		URI second = URIs.createURI("urn:ids:catchup:second");
		long firstId = store.getId(first, IdKind.ITEM, true);
		store.flush();
		long secondId = store.getId(second, IdKind.ITEM, true);
		store.flush();
		store.close();

		store = openWithMirror();
		assertEquals(secondId, store.getId(second, IdKind.ITEM, false));
		// only the files of the two appends are read
		assertEquals(2, store.dataFileReads());
		assertEquals(firstId, store.getId(first, IdKind.ITEM, false));
		assertEquals(ownId, store.getId(own, IdKind.ITEM, false));
		assertEquals(0, store.getId(URIs.createURI("urn:ids:catchup:unknown"), IdKind.ITEM, false));
		assertEquals(2, store.dataFileReads());
	}

	@Test
	public void copiesAllMappingsIfTheLocalCopyIsNotComplete() throws Exception {
		List<URI> uris = flushOneItemEach("copy", 10);
		store.close();

		store = openWithMirror();
		assertEquals(0, store.getId(URIs.createURI("urn:ids:copy:unknown"), IdKind.ITEM, false));
		long reads = store.dataFileReads();
		assertTrue(reads > 0);
		store.close();

		// without the data files of the tables, the complete copy answers all lookups
		deleteDataFiles();
		store = openWithMirror();
		assertEquals(uris.size(), store.getIds(uris, IdKind.ITEM, false).size());
		assertEquals(0, store.getId(URIs.createURI("urn:ids:copy:unknown"), IdKind.ITEM, false));
		assertEquals(0, store.dataFileReads());
	}

	private long appends(String table) {
		var idTable = table(table);
		idTable.refresh();
		long appends = 0;
		for (var snapshot : idTable.snapshots()) {
			if (org.apache.iceberg.DataOperations.APPEND.equals(snapshot.operation())) {
				appends++;
			}
		}
		return appends;
	}

	@Test
	public void flushesThatWaitForARunningCommitShareTheNextOne() throws Exception {
		var inCommit = new java.util.concurrent.CountDownLatch(1);
		var release = new java.util.concurrent.CountDownLatch(1);
		store.beforeCommit = () -> {
			if (inCommit.getCount() > 0) {
				inCommit.countDown();
				try {
					release.await();
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}
		};
		var executor = Executors.newFixedThreadPool(5);
		try {
			URI first = URIs.createURI("urn:ids:group:first");
			var firstFlush = executor.submit(() -> {
				long id = store.getId(first, IdKind.ITEM, true);
				store.flush();
				return id;
			});
			assertTrue(inCommit.await(10, TimeUnit.SECONDS));

			// lookups and allocations go on while the commit runs
			assertEquals(1, store.getId(first, IdKind.ITEM, false));
			assertEquals(first, store.getUri(1, IdKind.ITEM));
			List<java.util.concurrent.Future<Long>> flushes = new ArrayList<>();
			for (int i = 0; i < 4; i++) {
				URI uri = URIs.createURI("urn:ids:group:" + i);
				flushes.add(executor.submit(() -> {
					long id = store.getId(uri, IdKind.ITEM, true);
					store.flush();
					return id;
				}));
			}
			long deadline = System.currentTimeMillis() + 10_000;
			while (store.pendingMappings() < 4) {
				assertTrue("the allocations wait for the commit", System.currentTimeMillis() < deadline);
				Thread.sleep(10);
			}
			assertEquals("the held commit has not committed yet", 0, appends("items"));
			assertTrue("the flushes wait for the running commit", flushes.stream().noneMatch(java.util.concurrent.Future::isDone));

			release.countDown();
			java.util.Set<Long> ids = new HashSet<>(List.of(firstFlush.get(10, TimeUnit.SECONDS)));
			for (var flush : flushes) {
				ids.add(flush.get(10, TimeUnit.SECONDS));
			}
			assertEquals(5, ids.size());
		} finally {
			// also after a failed assertion, so that the held commit ends
			release.countDown();
			executor.shutdown();
			assertTrue(executor.awaitTermination(30, TimeUnit.SECONDS));
		}
		// the four flushes that waited share one commit
		assertEquals(2, appends("items"));
		assertEquals(0, store.pendingMappings());
		store.close();
		store = new IcebergIdStore(directory.toString());
		assertEquals(5, store.getIds(List.of(URIs.createURI("urn:ids:group:first"), URIs.createURI("urn:ids:group:0"),
				URIs.createURI("urn:ids:group:1"), URIs.createURI("urn:ids:group:2"), URIs.createURI("urn:ids:group:3")),
				IdKind.ITEM, false).size());
	}

	@Test
	public void aFailedCommitKeepsTheMappingsForTheNextFlush() throws Exception {
		URI uri = URIs.createURI("urn:ids:failed");
		long id = store.getId(uri, IdKind.ITEM, true);
		store.beforeCommit = () -> {
			throw new IllegalStateException("commit fails");
		};
		assertThrows(IllegalStateException.class, store::flush);
		assertEquals(1, store.pendingMappings());
		assertEquals(id, store.getId(uri, IdKind.ITEM, false));

		store.beforeCommit = null;
		store.flush();
		assertEquals(0, store.pendingMappings());
		store.close();
		store = new IcebergIdStore(directory.toString());
		assertEquals(id, store.getId(uri, IdKind.ITEM, false));
	}

	@Test
	public void compactsTheFilesOfManyFlushesInTheBackground() throws Exception {
		List<URI> uris = flushOneItemEach("many", 40);
		store.awaitCompaction();

		List<org.apache.iceberg.DataFile> files = dataFiles(table("items"));
		// each tier keeps fewer files than kvin.compaction.min-files
		assertTrue("Files: " + files.size(), files.size() < 2 * IcebergIdStore.DEFAULT_COMPACTION_MIN_FILES);
		assertEquals(40, files.stream().mapToLong(org.apache.iceberg.DataFile::recordCount).sum());
		assertResolves(uris);
		// new IDs continue after the merged ones
		assertEquals(41, store.getId(URIs.createURI("urn:ids:next"), IdKind.ITEM, true));
	}

	@Test
	public void mergesTheFilesOfATierIntoOneSortedFile() throws Exception {
		table("items").updateProperties().set(IcebergIdStore.COMPACTION_MIN_FILES, "2").commit();
		store.close();
		store = new IcebergIdStore(directory.toString());
		List<URI> uris = flushOneItemEach("tier", 4);
		store.compact();

		var table = table("items");
		List<org.apache.iceberg.DataFile> files = dataFiles(table);
		assertEquals(1, files.size());
		assertEquals(List.of(1L, 2L, 3L, 4L), ids(table, files.get(0)));
		assertEquals(table.sortOrder().orderId(), (int) files.get(0).sortOrderId());
		assertResolves(uris);

		store.close();
		store = new IcebergIdStore(directory.toString());
		// the largest ID is the upper bound of the merged file
		assertEquals(5, store.getId(URIs.createURI("urn:ids:after-merge"), IdKind.ITEM, true));
	}

	@Test
	public void continuesAfterTheUpperBoundsOfTheManifestsWhenReopened() throws Exception {
		flushOneItemEach("bounds", 3);
		store.close();

		for (org.apache.iceberg.DataFile file : dataFiles(table("items"))) {
			assertNotNull(file.upperBounds().get(1));
		}
		store = new IcebergIdStore(directory.toString());
		assertEquals(4, store.getId(URIs.createURI("urn:ids:bounds:next"), IdKind.ITEM, true));
	}

	@Test
	public void readsTheIdsOfFilesWithoutColumnMetrics() throws Exception {
		assertEquals(1, store.getId(URIs.createURI("urn:ids:metrics:first"), IdKind.ITEM, true));
		store.flush();

		// another process appends a file without column metrics after the store calculated the next ID
		var table = table("items");
		String path = directory.resolve("iceberg-ids/data/" + UUID.randomUUID() + ".parquet").toString();
		var appender = org.apache.iceberg.parquet.Parquet.write(table.io().newOutputFile(path)).forTable(table)
				.metricsConfig(org.apache.iceberg.MetricsConfig.fromProperties(
						Map.of(org.apache.iceberg.TableProperties.DEFAULT_WRITE_METRICS_MODE, "none")))
				.createWriterFunc(message -> org.apache.iceberg.data.parquet.GenericParquetWriter.create(table.schema(), message))
				.<org.apache.iceberg.data.Record>build();
		var writer = new org.apache.iceberg.io.DataWriter<>(appender, org.apache.iceberg.FileFormat.PARQUET, path,
				table.spec(), null, null);
		try (writer) {
			for (long id : new long[]{9, 5}) {
				var row = org.apache.iceberg.data.GenericRecord.create(table.schema());
				row.set(0, id);
				row.set(1, "urn:ids:metrics:" + id);
				writer.write(row);
			}
		}
		assertNull(writer.toDataFile().upperBounds().get(1));
		table.newAppend().appendFile(writer.toDataFile()).commit();

		assertEquals(10, store.getId(URIs.createURI("urn:ids:metrics:next"), IdKind.ITEM, true));
	}

	@Test
	public void sortsFilesOfEarlierVersionsWhenMergingThem() throws Exception {
		var table = table("items");
		table.updateProperties().set(IcebergIdStore.COMPACTION_MIN_FILES, "2").commit();
		// two unsorted files without sort order, as written by earlier versions
		for (long[] ids : new long[][]{{3, 1}, {4, 2}}) {
			String path = directory.resolve("iceberg-ids/data/" + UUID.randomUUID() + ".parquet").toString();
			var appender = org.apache.iceberg.parquet.Parquet.write(table.io().newOutputFile(path)).forTable(table)
					.createWriterFunc(message -> org.apache.iceberg.data.parquet.GenericParquetWriter.create(table.schema(), message))
					.<org.apache.iceberg.data.Record>build();
			var writer = new org.apache.iceberg.io.DataWriter<>(appender, org.apache.iceberg.FileFormat.PARQUET, path,
					table.spec(), null, null);
			try (writer) {
				for (long id : ids) {
					var row = org.apache.iceberg.data.GenericRecord.create(table.schema());
					row.set(0, id);
					row.set(1, "urn:ids:earlier:" + id);
					writer.write(row);
				}
			}
			table.newAppend().appendFile(writer.toDataFile()).commit();
		}
		store.compact();

		List<org.apache.iceberg.DataFile> files = dataFiles(table);
		assertEquals(1, files.size());
		assertEquals(List.of(1L, 2L, 3L, 4L), ids(table, files.get(0)));
		assertResolves(List.of(URIs.createURI("urn:ids:earlier:1"), URIs.createURI("urn:ids:earlier:4")));
	}

	@Test
	public void expiringSnapshotsDeletesTheMergedFiles() throws Exception {
		var table = table("items");
		table.updateProperties().set(IcebergIdStore.COMPACTION_MIN_FILES, "2")
				.set(org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS, "1").commit();
		store.close();
		store = new IcebergIdStore(directory.toString());
		List<URI> uris = flushOneItemEach("expired", 2);
		store.compact();
		// the snapshots of the appends were replaced longer ago than the maximum age
		Thread.sleep(10);
		assertTrue(store.expireSnapshots() > 0);

		List<String> files;
		try (var paths = Files.list(directory.resolve("iceberg-ids/data"))) {
			files = paths.map(path -> path.getFileName().toString()).filter(name -> name.endsWith(".parquet")).toList();
		}
		// only the merged file remains
		assertEquals(1, files.size());
		assertTrue(dataFiles(table).get(0).location().endsWith(files.get(0)));
		assertResolves(uris);
	}
}
