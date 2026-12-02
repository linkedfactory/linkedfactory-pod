package io.github.linkedfactory.core.kvin.iceberg;

import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.records.KvinRecord;
import net.enilink.komma.core.URIs;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.util.StructLikeWrapper;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class IcebergPartitioningTest {
	private static final Comparator<Record> ORDER = Comparator
			.comparingLong((Record row) -> (Long) row.get(1))
			.thenComparingLong(row -> (Long) row.get(0)).thenComparingLong(row -> (Long) row.get(2))
			.thenComparing((a, b) -> Long.compare((Long) b.get(3), (Long) a.get(3)))
			.thenComparing((a, b) -> Integer.compare((Integer) b.get(4), (Integer) a.get(4)));

	@Rule
	public TemporaryFolder temporary = new TemporaryFolder();

	private Path root() {
		return temporary.getRoot().toPath();
	}

	private Table table() {
		return new HadoopTables(new Configuration()).load(root().resolve("iceberg").toString());
	}

	private List<DataFile> files(Expression filter) throws Exception {
		Map<String, DataFile> result = new LinkedHashMap<>();
		try (CloseableIterable<FileScanTask> tasks = table().newScan().filter(filter).planFiles()) {
			for (FileScanTask task : tasks) {
				result.putIfAbsent(task.file().location(), task.file().copy());
			}
		}
		return new ArrayList<>(result.values());
	}

	private List<DataFile> files() throws Exception {
		return files(Expressions.alwaysTrue());
	}

	private void assertValidFiles() throws Exception {
		Table table = table();
		for (DataFile file : files()) {
			PartitionSpec spec = table.specs().get(file.specId());
			PartitionKey key = new PartitionKey(spec, table.schema());
			StructLikeWrapper expected = StructLikeWrapper.forType(spec.partitionType()).set(file.partition());
			Record previous = null;
			long count = 0;
			try (CloseableIterable<Record> rows = Parquet.read(table.io().newInputFile(file.location()))
					.project(table.schema())
					.createReaderFunc(schema -> GenericParquetReaders.buildReader(table.schema(), schema)).build()) {
				for (Record row : rows) {
					key.partition(row);
					assertEquals("Every row must belong to its file's partition", expected,
							StructLikeWrapper.forType(spec.partitionType()).set(key));
					boolean first = previous == null || !row.get(0).equals(previous.get(0))
							|| !row.get(1).equals(previous.get(1)) || !row.get(2).equals(previous.get(2));
					assertEquals(first, row.get(5));
					if (previous != null) {
						assertTrue(ORDER.compare(previous, row) <= 0);
					}
					previous = row.copy();
					count++;
				}
			}
			assertEquals(file.recordCount(), count);
			assertTrue(count > 0);
		}
	}

	@Test
	public void mixedPartitionsPreserveReadsLimitsPropertiesAndReopening() throws Exception {
		Function<Schema, PartitionSpec> partitioning = schema -> PartitionSpec.builderFor(schema)
				.bucket("itemId", 32).identity("contextId").truncate("time", 10).build();
		try (var store = new IcebergRecordStore(root().toString(), null, partitioning)) {
			List<KvinRecord> input = new ArrayList<>();
			for (long item : List.of(1L, 2L)) {
				for (long context : List.of(0L, 4L)) {
					for (long property : List.of(2L, 3L)) {
						for (long time : List.of(-11L, -1L, 0L, 9L, 10L, 19L, 20L)) {
							input.add(new KvinRecord(context, item, property, time, 0, time));
						}
					}
				}
			}
			store.put(input);
			assertTrue(files().size() > 1);
			assertValidFiles();
			List<DataFile> selected = files(Expressions.and(Expressions.equal("contextId", 0L),
					Expressions.equal("time", -1L)));
			assertFalse(selected.isEmpty());
			assertTrue(selected.size() < files().size());
			assertTrue(selected.stream().allMatch(file -> (Long) file.partition().get(2, Long.class) == -10L));
			try (var rows = store.fetch(1, null, null, 2)) {
				assertEquals(List.of(20L, 19L, 20L, 19L), rows.toList().stream().map(KvinRecord::time).toList());
			}
			try (var rows = store.fetch(1, 2L, null, 10, -1, 0, 0, null)) {
				assertEquals(List.of(10L, 9L, 0L, -1L), rows.toList().stream().map(KvinRecord::time).toList());
			}
			try (var properties = store.properties(1, null)) {
				assertEquals(List.of(2L, 3L), properties.toList());
			}
			try (var rows = store.fetch(List.of(1L, 2L), List.of(2L), 4L, 20, -11, 0, 0, null)) {
				assertEquals(14, rows.toList().size());
			}
		}
		try (var store = new IcebergRecordStore(root().toString())) {
			store.put(new KvinRecord(0, 1, 2, 21, 0, 21L));
			try (var rows = store.fetch(1, 2L, null, 1)) {
				assertEquals(21, rows.next().time());
			}
			assertValidFiles();
		}
		try (var ignored = new IcebergRecordStore(root().toString(), null, partitioning)) {
			assertTrue(table().spec().isPartitioned());
		}
	}

	@Test
	public void contextDeleteDropsContextPartitionsWithoutRewriting() throws Exception {
		try (var store = new IcebergRecordStore(root().toString(), null,
				schema -> PartitionSpec.builderFor(schema).identity("contextId").build())) {
			List<KvinRecord> input = new ArrayList<>();
			for (long context : List.of(0L, 4L, 5L)) {
				for (long item : List.of(1L, 2L)) {
					for (long time = 0; time < 5; time++) {
						input.add(new KvinRecord(context, item, 2, time, 0, time));
					}
				}
			}
			store.put(input);
			store.put(new KvinRecord(4, 1, 3, 0, 0, 0L));
			List<String> kept = files(Expressions.notEqual("contextId", 4L)).stream().map(DataFile::location).toList();
			assertEquals(2, files(Expressions.equal("contextId", 4L)).size());

			assertEquals(11, store.delete(4L));

			// the remaining files are the original files of the other contexts
			assertEquals(kept.stream().sorted().toList(),
					files().stream().map(DataFile::location).sorted().toList());
			try (var rows = store.fetch(List.of(1L, 2L), List.of(), 4L, Long.MAX_VALUE, Long.MIN_VALUE, 0, 0, null)) {
				assertEquals(List.of(), rows.toList());
			}
			try (var properties = store.properties(1, 4L)) {
				assertEquals(List.of(), properties.toList());
			}
			try (var rows = store.fetch(List.of(1L, 2L), List.of(), 5L, Long.MAX_VALUE, Long.MIN_VALUE, 0, 0, null)) {
				assertEquals(10, rows.toList().size());
			}
			assertEquals(0, store.delete(4L));
			assertEquals(10, store.delete((Long) null));
			try (var rows = store.fetch(1, 2L, null, 0)) {
				assertFalse(rows.hasNext());
			}
			assertValidFiles();
		}
	}

	@Test
	public void contextDeleteRewritesFilesWithOtherContexts() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			store.put(new KvinRecord(0, 1, 2, 0, 0, 0L), new KvinRecord(4, 1, 2, 0, 0, 1L),
					new KvinRecord(4, 2, 2, 1, 0, 2L), new KvinRecord(5, 2, 2, 1, 0, 3L));
			store.put(new KvinRecord(4, 3, 2, 0, 0, 4L));
			assertEquals(2, files().size());

			assertEquals(3, store.delete(4L));

			// the file with only context 4 is dropped, the mixed file is rewritten
			assertEquals(1, files().size());
			assertEquals(2, files().getFirst().recordCount());
			assertValidFiles();
			try (var rows = store.fetch(List.of(1L, 2L, 3L), List.of(), 4L, Long.MAX_VALUE, Long.MIN_VALUE, 0, 0, null)) {
				assertEquals(List.of(), rows.toList());
			}
			try (var rows = store.fetch(1, 2L, null, 0)) {
				assertEquals(List.of(0L), rows.toList().stream().map(r -> r.value()).toList());
			}
			try (var rows = store.fetch(2, 2L, 5L, 0)) {
				assertEquals(List.of(3L), rows.toList().stream().map(r -> r.value()).toList());
			}

			// the context can be written again
			store.put(new KvinRecord(4, 1, 2, 7, 0, 7L));
			try (var rows = store.fetch(1, 2L, 4L, 0)) {
				assertEquals(List.of(7L), rows.toList().stream().map(r -> r.value()).toList());
			}
		}
	}

	@Test
	public void compactionThresholdAndDeleteRewritesArePartitionLocal() throws Exception {
		try (var store = new IcebergRecordStore(root().toString(), null,
				schema -> PartitionSpec.builderFor(schema).identity("propertyId").build())) {
			table().updateProperties().set("kvin.compaction.min-files", "3").commit();
			store.put(new KvinRecord(0, 1, 2, 0, 0, 0), new KvinRecord(0, 1, 3, 0, 0, 0));
			store.awaitCompaction();
			assertEquals(2, files().size());
			DataFile untouched = files(Expressions.equal("propertyId", 3L)).getFirst();
			store.put(new KvinRecord(0, 1, 2, 1, 0, 1));
			store.awaitCompaction();
			assertEquals("Threshold is not applied across partitions", 3, files().size());
			List<DataFile> oldFiles = files();
			store.put(new KvinRecord(0, 1, 2, 2, 0, 2));
			store.awaitCompaction();
			assertEquals(2, files().size());
			assertEquals(untouched.location(), files(Expressions.equal("propertyId", 3L)).getFirst().location());
			for (DataFile file : oldFiles) {
				assertTrue(Files.exists(Path.of(file.location())));
			}
			assertValidFiles();
			assertEquals(1, store.delete(1, 2L, null, 1, 1));
			try (var rows = store.fetch(1, 2L, null, 0)) {
				assertEquals(List.of(2L, 0L), rows.toList().stream().map(KvinRecord::time).toList());
			}
			assertValidFiles();
			try (var properties = store.properties(1, null)) {
				assertEquals(List.of(2L, 3L), properties.toList());
			}
			assertEquals(1, store.delete(1, 3L, null, Long.MAX_VALUE, Long.MIN_VALUE));
			try (var properties = store.properties(1, null)) {
				assertEquals(List.of(2L), properties.toList());
			}
		}
	}

	@Test
	public void explicitEvolutionKeepsOldSpecsReadableAndRepartitionsDeleteOutputs() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			store.put(new KvinRecord(0, 1, 2, 0, 0, 0), new KvinRecord(0, 1, 2, 1, 0, 1),
					new KvinRecord(0, 1, 2, 11, 0, 11));
			table().updateSpec().addField("time_range", Expressions.truncate("time", 10)).commit();
			store.put(new KvinRecord(0, 1, 2, 21, 0, 21));
			assertEquals(2, files().size());
			assertEquals(1, store.delete(1, 2L, null, 0, 0));
			assertEquals(3, files().size());
			assertTrue(files().stream().allMatch(file -> file.specId() == table().spec().specId()));
			assertValidFiles();
			try (var rows = store.fetch(1, 2L, null, 0)) {
				assertEquals(List.of(21L, 11L, 1L), rows.toList().stream().map(KvinRecord::time).toList());
			}
		}
		try (var ignored = new IcebergRecordStore(root().toString(), null,
				schema -> PartitionSpec.builderFor(schema).truncate("time", 10, "time_range").build())) {
			assertTrue(table().spec().isPartitioned());
		}
	}

	@Test
	public void compactsMultiplePartitionsInOneCommitWithoutLosingDuplicates() throws Exception {
		try (var store = new IcebergRecordStore(root().toString(), null,
				schema -> PartitionSpec.builderFor(schema).identity("propertyId").build())) {
			table().updateProperties().set("kvin.compaction.min-files", "3").commit();
			for (int time = 0; time < 3; time++) {
				List<KvinRecord> batch = new ArrayList<>();
				for (long property : List.of(2L, 3L)) {
					batch.add(new KvinRecord(0, 1, property, time, 0, time));
					if (time == 0) {
						batch.add(new KvinRecord(0, 1, property, time, 0, time));
					}
				}
				store.put(batch);
				store.awaitCompaction();
			}
			assertEquals(2, files().size());
			assertTrue(files().stream().allMatch(file -> file.recordCount() == 4));
			assertValidFiles();
			try (var rows = store.fetch(1, null, null, 0)) {
				assertEquals(List.of(2L, 1L, 0L, 2L, 1L, 0L),
						rows.toList().stream().map(KvinRecord::time).toList());
			}
		}
	}

	@Test
	public void uncertainDeleteCommitRetainsPotentiallyCommittedPartitionFiles() throws Exception {
		try (var store = new IcebergRecordStore(root().toString(), null,
				schema -> PartitionSpec.builderFor(schema).identity("contextId").build())) {
			store.put(new KvinRecord(0, 1, 2, 1, 0, 1), new KvinRecord(0, 1, 2, 2, 0, 2));
			var field = IcebergRecordStore.class.getDeclaredField("table");
			field.setAccessible(true);
			Table storeTable = spy((Table) field.get(store));
			field.set(store, storeTable);
			RewriteFiles rewrite = spy(storeTable.newRewrite());
			doReturn(rewrite).when(storeTable).newRewrite();
			doAnswer(call -> {
				call.callRealMethod();
				throw new CommitStateUnknownException(new RuntimeException("Simulated lost commit response"));
			}).when(rewrite).commit();
			assertThrows(CommitStateUnknownException.class, () -> store.delete(1, 2L, null, 1, 1));
			assertValidFiles();
			try (var rows = store.fetch(1, 2L, null, 0)) {
				assertEquals(List.of(2L), rows.toList().stream().map(KvinRecord::time).toList());
			}
		}
	}

	@Test
	public void partitionWritersHandleBatchBoundaries() throws Exception {
		try (var store = new IcebergRecordStore(root().toString(), null,
				schema -> PartitionSpec.builderFor(schema).identity("contextId").build())) {
			table().updateProperties().set(IcebergRecordStore.WRITE_BATCH_RECORDS, "8192").commit();
			List<KvinRecord> input = new ArrayList<>();
			// two batches, each split into both partitions
			for (int time = 0; time < 8200; time++) {
				input.add(new KvinRecord(time % 2, 1, 2, time, 0, time));
			}
			store.put(input);
			assertEquals(4, files().size());
			assertValidFiles();
			for (long context : List.of(0L, 1L)) {
				try (var rows = store.fetch(1, 2L, context, 0)) {
					assertEquals(4100, rows.toList().size());
				}
			}
		}
	}

	@Test
	public void compactionPreservesHistoricalSpecs() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			for (int time = 0; time < 3; time++) {
				store.put(new KvinRecord(0, 1, 2, time, 0, time));
				store.awaitCompaction();
			}
			int originalSpec = table().spec().specId();
			Table evolved = table();
			evolved.updateSpec().addField("contextId").commit();
			evolved.updateProperties().set("kvin.compaction.min-files", "3").commit();
			store.put(new KvinRecord(0, 1, 2, 3, 0, 3));
			store.awaitCompaction();
			assertEquals(2, files().size());
			assertEquals(1, files().stream().filter(file -> file.specId() == originalSpec).count());
			store.put(new KvinRecord(0, 1, 2, 4, 0, 4));
			store.awaitCompaction();
			assertEquals("Different spec IDs must not reach the threshold together", 3, files().size());
			store.put(new KvinRecord(0, 1, 2, 5, 0, 5));
			store.awaitCompaction();
			assertEquals(2, files().size());
			assertValidFiles();
			try (var rows = store.fetch(1, 2L, null, 0)) {
				assertEquals(List.of(5L, 4L, 3L, 2L, 1L, 0L), rows.toList().stream().map(KvinRecord::time).toList());
			}
		}
	}

	@Test
	public void defaultsAndExplicitConfigurationAreValidated() throws Exception {
		try (var ignored = new IcebergRecordStore(root().toString())) {
			assertTrue(table().spec().isUnpartitioned());
		}
		assertThrows(IllegalArgumentException.class, () -> new IcebergRecordStore(root().toString(), null,
				schema -> PartitionSpec.builderFor(schema).bucket("itemId", 4).build()));
		assertThrows(IllegalArgumentException.class, () -> new IcebergRecordStore(root().toString(), null,
				schema -> PartitionSpec.builderFor(schema).identity("first").build()));
		assertThrows(NullPointerException.class, () -> new IcebergRecordStore(root().toString(), null, schema -> null));
		try (var ignored = new IcebergRecordStore(root().toString(), null, schema -> PartitionSpec.unpartitioned())) {
			assertTrue(table().spec().isUnpartitioned());
		}
	}

	@Test
	public void facadeOwnsPartitionedStoresAndPreservesUriMappings() throws Exception {
		var item = URIs.createURI("urn:partition:item");
		var property = URIs.createURI("urn:partition:property");
		try (var store = new KvinIceberg(root().toString(), null,
				schema -> PartitionSpec.builderFor(schema).bucket("itemId", 8).truncate("time", 10).build())) {
			store.put(new KvinTuple(null, item, property, 1, 1), new KvinTuple(null, item, property, 11, 11));
			assertEquals(2, files().size());
			assertValidFiles();
		}
		try (var store = new KvinIceberg(root().toString())) {
			try (var rows = store.fetch(item, property, null, 0)) {
				assertEquals(List.of(11L, 1L), rows.toList().stream().map(tuple -> tuple.time).toList());
			}
		}
	}

	private static List<KvinRecord> sortedRecords() {
		List<KvinRecord> records = new ArrayList<>();
		for (long context : List.of(0L, 4L)) {
			for (long item : List.of(1L, 2L, 3L)) {
				for (long property : List.of(2L, 3L)) {
					for (long time = 29; time >= 0; time -= 4) {
						records.add(new KvinRecord(context, item, property, time, 0, (int) time));
					}
				}
			}
		}
		return records;
	}

	private static List<Long> times(IcebergRecordStore store, long item, long property, long context) {
		try (var rows = store.fetch(item, property, context, 0)) {
			return rows.toList().stream().map(KvinRecord::time).toList();
		}
	}

	@Test
	public void storesBytesAsValuesThatAreAlreadyEncoded() throws Exception {
		var uri = net.enilink.komma.core.URIs.createURI("http://example.org/value");
		byte[] encoded = io.github.linkedfactory.core.kvin.records.Records.encodeRecord(uri);
		try (var store = new IcebergRecordStore(root().toString())) {
			store.appendSorted(List.of(new KvinRecord(0, 1, 2, 2, 0, encoded),
					new KvinRecord(0, 1, 2, 1, 0, java.nio.ByteBuffer.wrap(encoded))));
			try (var rows = store.fetch(1, 2L, 0L, 0)) {
				assertEquals(List.of(uri, uri), rows.toList().stream().map(KvinRecord::value).toList());
			}
		}
	}

	@Test
	public void appendSortedKeepsNoValueOfThePreviousRecord() throws Exception {
		// each value has another type than the one before, and nanoseconds alternate
		List<Object> values = List.of(1, "text", 2L, true, 3.5f,
				net.enilink.komma.core.URIs.createURI("http://example.org/value"), 4.5, 5, "other");
		List<KvinRecord> input = new ArrayList<>();
		for (int i = 0; i < values.size(); i++) {
			input.add(new KvinRecord(0, 1, 2, values.size() - i, i % 2 == 0 ? 0 : 500, 0, values.get(i)));
		}
		try (var store = new IcebergRecordStore(root().toString())) {
			store.appendSorted(input);
			List<KvinRecord> stored;
			try (var rows = store.fetch(1, 2L, 0L, 0)) {
				stored = rows.toList();
			}
			assertEquals(values.size(), stored.size());
			for (int i = 0; i < values.size(); i++) {
				KvinRecord expected = input.get(i), actual = stored.get(i);
				assertEquals(expected.time(), actual.time());
				assertEquals(expected.nanos(), actual.nanos());
				assertEquals(expected.value(), actual.value());
			}
		}
	}

	@Test
	public void appendSortedWritesOneSortedFilePerPartition() throws Exception {
		Function<Schema, PartitionSpec> partitioning = schema -> PartitionSpec.builderFor(schema)
				.bucket("itemId", 4).truncate("time", 10).build();
		try (var store = new IcebergRecordStore(root().toString(), null, partitioning)) {
			List<KvinRecord> input = sortedRecords();
			store.appendSorted(input);
			store.awaitCompaction();

			assertValidFiles();
			Table table = table();
			PartitionKey key = new PartitionKey(table.spec(), table.schema());
			java.util.Set<StructLikeWrapper> partitions = new java.util.HashSet<>();
			for (KvinRecord record : input) {
				org.apache.iceberg.data.GenericRecord row = org.apache.iceberg.data.GenericRecord.create(table.schema());
				row.set(0, record.itemId());
				row.set(3, record.time());
				key.partition(row);
				partitions.add(StructLikeWrapper.forType(table.spec().partitionType()).copyFor(key));
			}
			assertEquals(partitions.size(), files().size());
			assertEquals(List.of(29L, 25L, 21L, 17L, 13L, 9L, 5L, 1L), times(store, 2, 3, 4));
		}
	}

	@Test
	public void appendSortedStartsNewFilesAtTheTargetSize() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			table().updateProperties()
					.set("write.target-file-size-bytes", "1")
					.set("kvin.compaction.min-files", "1000")
					.commit();
			List<KvinRecord> input = sortedRecords().subList(0, 12);
			store.appendSorted(input);

			// every row exceeds the target size
			assertEquals(input.size(), files().size());
			assertValidFiles();
			assertEquals(List.of(29L, 25L, 21L, 17L, 13L, 9L, 5L, 1L), times(store, 1, 2, 0));
			assertEquals(List.of(29L, 25L, 21L, 17L), times(store, 1, 3, 0));
		}
	}

	@Test
	public void appendSortedChecksTheLengthOfLargerFilesLessOftenButKeepsTheTargetSize() throws Exception {
		long targetSize = 64 * 1024;
		try (var store = new IcebergRecordStore(root().toString())) {
			table().updateProperties()
					.set("write.target-file-size-bytes", Long.toString(targetSize))
					.set("kvin.compaction.min-files", "1000")
					.commit();
			List<KvinRecord> input = new ArrayList<>();
			java.util.Random random = new java.util.Random(1);
			for (long item = 1; item <= 20; item++) {
				for (long time = 20_000; time > 0; time--) {
					input.add(new KvinRecord(0, item, 1, time, 0, random.nextDouble()));
				}
			}
			store.appendSorted(input);

			List<DataFile> files = files();
			assertTrue("the rows are split into several files: " + files.size(), files.size() > 2);
			for (DataFile file : files) {
				assertTrue("file of " + file.fileSizeInBytes() + " bytes", file.fileSizeInBytes() < 2 * targetSize);
			}
			assertValidFiles();
			assertEquals(20_000, times(store, 7, 1, 0).size());
		}
	}

	@Test
	public void appendSortedWritesThePartsInParallelAndCommitsThemTogether() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			table().updateProperties().set("kvin.compaction.min-files", "1000").commit();
			List<KvinRecord> input = sortedRecords();
			int third = input.size() / 3;
			store.appendSorted(List.of(input.subList(0, third), input.subList(third, 2 * third),
					input.subList(2 * third, input.size())));

			Table table = table();
			assertEquals("one commit", 1, java.util.stream.StreamSupport.stream(table.snapshots().spliterator(), false).count());
			assertValidFiles();
			assertEquals(List.of(29L, 25L, 21L, 17L, 13L, 9L, 5L, 1L), times(store, 1, 2, 0));
			assertEquals(List.of(29L, 25L, 21L, 17L, 13L, 9L, 5L, 1L), times(store, 3, 3, 4));
			long rows = 0;
			for (DataFile file : files()) {
				rows += file.recordCount();
			}
			assertEquals(input.size(), rows);
		}
	}

	/**
	 * Returns sorted records of the items in [firstItem, lastItem], each with values at the
	 * times count to 1.
	 */
	private static List<KvinRecord> itemRecords(long firstItem, long lastItem, int count) {
		List<KvinRecord> records = new ArrayList<>();
		for (long item = firstItem; item <= lastItem; item++) {
			for (long property = 1; property <= 2; property++) {
				for (long time = count; time > 0; time--) {
					records.add(new KvinRecord(0, item, property, time, 0, (double) (item * 1000 + time)));
				}
			}
		}
		return records;
	}

	private static int timePages(DataFile file) throws Exception {
		try (var reader = org.apache.parquet.hadoop.ParquetFileReader.open(
				new org.apache.parquet.io.LocalInputFile(Path.of(file.location())))) {
			int pages = 0;
			for (var block : reader.getFooter().getBlocks()) {
				for (var column : block.getColumns()) {
					if (column.getPath().toDotString().equals("time")) {
						var offsets = reader.readOffsetIndex(column);
						assertTrue("the offset index is kept", offsets != null);
						pages += offsets.getPageCount();
					}
				}
			}
			return pages;
		}
	}

	@Test
	public void appendSortedConcatenatesTheFilesOfThePartsWithTheirPageIndexes() throws Exception {
		List<List<KvinRecord>> parts = List.of(itemRecords(1, 3, 5000), itemRecords(4, 6, 5000), itemRecords(7, 9, 5000));
		int separatePages = 0;
		try (var store = new IcebergRecordStore(root().resolve("separate").toString())) {
			for (List<KvinRecord> part : parts) {
				store.appendSorted(part);
			}
		}
		Table separate = new HadoopTables(new Configuration()).load(root().resolve("separate/iceberg").toString());
		try (var tasks = separate.newScan().planFiles()) {
			for (var task : tasks) {
				separatePages += timePages(task.file());
			}
		}

		try (var store = new IcebergRecordStore(root().toString())) {
			store.appendSorted(parts);
			List<DataFile> files = files();
			assertEquals("the files of the parts are concatenated", 1, files.size());
			DataFile file = files.getFirst();
			assertEquals(90_000, file.recordCount());
			assertEquals("the pages of the parts are kept", separatePages, timePages(file));
			assertValidFiles();
			// the bounds of the statistics cover all parts
			try (var tasks = table().newScan().includeColumnStats().planFiles()) {
				file = tasks.iterator().next().file();
			}
			assertEquals(1L, (long) org.apache.iceberg.types.Conversions.<Long>fromByteBuffer(
					org.apache.iceberg.types.Types.LongType.get(), file.lowerBounds().get(1)));
			assertEquals(9L, (long) org.apache.iceberg.types.Conversions.<Long>fromByteBuffer(
					org.apache.iceberg.types.Types.LongType.get(), file.upperBounds().get(1)));

			for (long item : List.of(1L, 5L, 9L)) {
				List<KvinRecord> series;
				try (var rows = store.fetch(item, 2L, 0L, 0)) {
					series = rows.toList();
				}
				assertEquals(5000, series.size());
				assertEquals(item * 1000 + 5000.0, series.getFirst().value());
				try (var rows = store.fetch(List.of(item), List.of(2L), 0L, 2000, 1001, 0, 0, null)) {
					assertEquals(1000, rows.toList().size());
				}
				// the first value of each series is marked in the concatenated file
				try (var properties = store.properties(item, 0L)) {
					assertEquals(List.of(1L, 2L), properties.toList());
				}
			}
		}
	}

	@Test
	public void appendSortedKeepsTheFilesOfPartsThatAreNotInOrder() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			store.appendSorted(List.of(itemRecords(4, 6, 100), itemRecords(1, 3, 100)));
			assertEquals(2, files().size());
			assertValidFiles();
			try (var rows = store.fetch(2, 1L, 0L, 0)) {
				assertEquals(100, rows.toList().size());
			}
		}
	}

	@Test
	public void appendSortedConcatenatesFilesOnlyUpToTheTargetSize() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			// every row is larger than the target size, so no file is concatenated with another
			table().updateProperties().set("write.target-file-size-bytes", "1").commit();
			store.appendSorted(List.of(itemRecords(1, 1, 10), itemRecords(2, 2, 10)));
			List<DataFile> files = files();
			assertEquals(40, files.size());
			assertTrue(files.stream().allMatch(file -> file.recordCount() == 1));
		}
	}

	@Test
	public void compactionMergesRangesOfItemsInParallelIntoOneFile() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			// several row groups per file, whose first items are the candidates for splits
			table().updateProperties().set("kvin.compaction.min-files", "1000")
					.set("write.parquet.row-group-size-bytes", "16384").commit();
			// four appends with values of all items at other times, so that the files overlap
			List<KvinRecord> all = new ArrayList<>();
			for (int append = 0; append < 4; append++) {
				List<KvinRecord> records = new ArrayList<>();
				for (long item = 1; item <= 40; item++) {
					for (long property = 1; property <= 2; property++) {
						for (long time = 300; time > 0; time--) {
							long t = append * 1000 + time;
							records.add(new KvinRecord(0, item, property, t, 0, (double) (item * 100_000 + t)));
						}
					}
				}
				store.appendSorted(records);
				all.addAll(records);
			}
			List<DataFile> inputs = files();
			assertEquals(4, inputs.size());
			// the merge is split at items into ranges
			store.compactionSplitRecords = 0;
			List<long[]> splits = store.splitKeys(inputs, 3);
			assertEquals(2, splits.size());
			assertTrue(splits.get(0)[1] > 1 && splits.get(0)[1] < splits.get(1)[1] && splits.get(1)[1] <= 40);

			table().updateProperties().set("kvin.compaction.min-files", "4").commit();
			store.compact();
			List<DataFile> files = files();
			assertEquals("the ranges are concatenated into one file", 1, files.size());
			assertEquals(all.size(), files.getFirst().recordCount());
			assertValidFiles();
			for (long item : List.of(1L, splits.get(0)[1] - 1, splits.get(0)[1], 40L)) {
				List<KvinRecord> series;
				try (var rows = store.fetch(item, 2L, 0L, 0)) {
					series = rows.toList();
				}
				assertEquals(1200, series.size());
				assertEquals(3300L, series.getFirst().time());
				assertEquals(item * 100_000 + 3300.0, series.getFirst().value());
				assertEquals(1L, series.getLast().time());
				// each series is marked once as the first of the file
				try (var properties = store.properties(item, 0L)) {
					assertEquals(List.of(1L, 2L), properties.toList());
				}
			}
		}
	}

	@Test
	public void appendSortedCommitsNoPartIfOnePartFails() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			List<KvinRecord> input = sortedRecords();
			List<KvinRecord> unsorted = new ArrayList<>(input.subList(10, 20));
			java.util.Collections.reverse(unsorted);
			assertThrows(IllegalArgumentException.class,
					() -> store.appendSorted(List.of(input.subList(0, 10), unsorted, input.subList(20, input.size()))));

			assertTrue(files().isEmpty());
			try (var data = Files.walk(root().resolve("iceberg"))) {
				assertEquals("the files of all parts are removed", 0,
						data.filter(path -> path.toString().endsWith(".parquet")).count());
			}
		}
	}

	@Test
	public void appendSortedRejectsUnsortedRecords() throws Exception {
		try (var store = new IcebergRecordStore(root().toString())) {
			List<KvinRecord> input = new ArrayList<>(sortedRecords());
			// an older value before a newer one of the same series
			java.util.Collections.swap(input, 0, 1);
			assertThrows(IllegalArgumentException.class, () -> store.appendSorted(input));

			assertNull(table().currentSnapshot());
			Path data = root().resolve("iceberg/data");
			if (Files.exists(data)) {
				try (var paths = Files.walk(data)) {
					assertEquals(List.of(), paths.filter(p -> p.toString().endsWith(".parquet")).toList());
				}
			}

			store.appendSorted(sortedRecords());
			assertEquals(8, times(store, 1, 2, 0).size());
		}
	}
}
