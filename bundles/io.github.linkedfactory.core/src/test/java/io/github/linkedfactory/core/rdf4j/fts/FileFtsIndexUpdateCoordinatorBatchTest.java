package io.github.linkedfactory.core.rdf4j.fts;

import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** Tests how the WAL worker groups waiting records for strategies that support batches. */
public class FileFtsIndexUpdateCoordinatorBatchTest {
	private static final String STORE_IDENTITY = "batch-store";

	private final ValueFactory vf = SimpleValueFactory.getInstance();
	@Rule
	public TemporaryFolder temporaryFolder = new TemporaryFolder();
	private Path outbox;

	@Before
	public void setUp() throws IOException {
		outbox = temporaryFolder.newFolder("outbox").toPath();
	}

	@Test
	public void waitingRecordsAreDeliveredInOneOrderedBatch() throws Exception {
		BatchStrategy strategy = new BatchStrategy(true);
		List<String> removedMarkers = new CopyOnWriteArrayList<>();
		List<Integer> deliveriesAtRemoval = new CopyOnWriteArrayList<>();
		try (FileFtsIndexUpdateCoordinator coordinator = coordinator(strategy, id -> {
			removedMarkers.add(id);
			deliveriesAtRemoval.add(strategy.deliveries.size());
		})) {
			coordinator.recover(Set.of());
			commitWhileFirstDeliveryIsBlocked(coordinator, strategy, 6);
			awaitEmpty(coordinator);
		}
		assertEquals(List.of(List.of(1L), List.of(2L, 3L, 4L, 5L, 6L)), strategy.deliveries);
		assertEquals(List.of("tx1", "tx2", "tx3", "tx4", "tx5", "tx6"), removedMarkers);
		assertEquals("Markers must be removed only after their batch was applied",
				List.of(1, 2, 2, 2, 2, 2), deliveriesAtRemoval);
	}

	@Test
	public void batchSizeIsLimited() throws Exception {
		BatchStrategy strategy = new BatchStrategy(true);
		try (FileFtsIndexUpdateCoordinator coordinator = coordinator(strategy, id -> {
		})) {
			coordinator.recover(Set.of());
			commitWhileFirstDeliveryIsBlocked(coordinator, strategy, 300);
			awaitEmpty(coordinator);
		}
		assertEquals(List.of(1, 256, 43), strategy.deliveries.stream().map(List::size).toList());
		assertEquals(LongStream.rangeClosed(1, 300).boxed().toList(), strategy.sequences());
	}

	@Test
	public void strategiesWithoutBatchSupportReceiveSingleRecords() throws Exception {
		BatchStrategy strategy = new BatchStrategy(false);
		try (FileFtsIndexUpdateCoordinator coordinator = coordinator(strategy, id -> {
		})) {
			coordinator.recover(Set.of());
			commitWhileFirstDeliveryIsBlocked(coordinator, strategy, 4);
			awaitEmpty(coordinator);
		}
		assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L), List.of(4L)), strategy.deliveries);
	}

	@Test
	public void batchEndsAtMissingSequence() throws Exception {
		BatchStrategy strategy = new BatchStrategy(true);
		try (FileFtsIndexUpdateCoordinator coordinator = coordinator(strategy, id -> {
		})) {
			coordinator.recover(Set.of());
			commit(coordinator, 1);
			assertTrue(strategy.firstEntered.await(10, TimeUnit.SECONDS));
			commit(coordinator, 2);
			commit(coordinator, 3);
			try (var lock = coordinator.acquireCommitLock()) {
				coordinator.prepare("tx4", lock.nextSequence(), List.of());
				coordinator.rollback("tx4");
			}
			commit(coordinator, 5);
			commit(coordinator, 6);
			strategy.releaseFirst.countDown();
			awaitEmpty(coordinator);
		}
		assertEquals(List.of(List.of(1L), List.of(2L, 3L), List.of(5L, 6L)), strategy.deliveries);
	}

	@Test
	public void rejectedRecordDoesNotHoldBackEarlierRecordsOfItsBatch() throws Exception {
		BatchStrategy strategy = new BatchStrategy(true);
		strategy.rejectedSequence = 4;
		try (FileFtsIndexUpdateCoordinator coordinator = coordinator(strategy, id -> {
		})) {
			coordinator.recover(Set.of());
			commitWhileFirstDeliveryIsBlocked(coordinator, strategy, 6);
			awaitRecordCount(coordinator, 3);
			assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L)), strategy.deliveries);

			strategy.rejectedSequence = -1;
			awaitEmpty(coordinator);
			assertNull(coordinator.status().lastFailure());
		}
		assertEquals(LongStream.rangeClosed(1, 6).boxed().toList(), strategy.sequences());
	}

	@Test
	public void recordCountNeverIncreasesWhileRecordsAreDelivered() throws Exception {
		int count = 2_000;
		BatchStrategy strategy = new BatchStrategy(true);
		try (FileFtsIndexUpdateCoordinator coordinator = coordinator(strategy, id -> {
		})) {
			coordinator.recover(Set.of());
			commitWhileFirstDeliveryIsBlocked(coordinator, strategy, count);
			int previous = count;
			long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
			while (previous > 0 && System.nanoTime() < deadline) {
				int current = coordinator.status().recordCount();
				assertTrue("Record count rose from " + previous + " to " + current, current <= previous);
				previous = current;
			}
			assertEquals(0, previous);
			assertEquals(0, coordinator.status().recordCount());
		}
		assertEquals(LongStream.rangeClosed(1, count).boxed().toList(), strategy.sequences());
	}

	@Test
	public void luceneCommitsOncePerBatchAndKeepsOperationOrder() throws Exception {
		Path indexDir = temporaryFolder.newFolder("index").toPath();
		try (LuceneFtsIndex index = new LuceneFtsIndex(indexDir)) {
			LuceneFtsSearchService strategy = new LuceneFtsSearchService(index);
			long before = commitGeneration(indexDir);
			strategy.applyBatch(orderedUpdates());
			assertEquals(1, commitGeneration(indexDir) - before);
			assertOrderedResult(index);
		}
	}

	@Test
	public void luceneIndexIsCorrectWhenPartOfAnAppliedBatchIsReplayed() throws Exception {
		Path indexDir = temporaryFolder.newFolder("index").toPath();
		AtomicInteger completions = new AtomicInteger();
		List<FtsIndexUpdate> updates = orderedUpdates();
		try (LuceneFtsIndex index = new LuceneFtsIndex(indexDir);
				FileFtsIndexUpdateCoordinator coordinator = new FileFtsIndexUpdateCoordinator(outbox,
						STORE_IDENTITY, new LuceneFtsSearchService(index), id -> {
						}, Duration.ofSeconds(10), (source, target, options) -> {
							// Lucene already contains the whole batch when this rename fails.
							if (target.toString().endsWith(".done") && completions.incrementAndGet() == 3) {
								throw new IOException("Simulated failure while completing a batch");
							}
							return Files.move(source, target, options);
						})) {
			// The worker starts with recover(), so all records form one batch.
			for (FtsIndexUpdate update : updates) {
				try (var lock = coordinator.acquireCommitLock()) {
					coordinator.prepare(update.transactionId(), lock.nextSequence(), update.operations());
					coordinator.activate(update.transactionId());
				}
			}
			coordinator.recover(Set.copyOf(updates.stream().map(FtsIndexUpdate::transactionId).toList()));
			awaitEmpty(coordinator);
			assertEquals(1, coordinator.status().deliveryFailureCount());
			assertOrderedResult(index);
		}
	}

	private List<FtsIndexUpdate> orderedUpdates() {
		Statement stale = statement("urn:stale", "stale");
		Statement readded = statement("urn:readded", "readded");
		Statement removed = statement("urn:removed", "removed");
		Statement kept = statement("urn:kept", "kept");
		List<FtsIndexOperation> operations = List.of(
				new FtsIndexOperation.Statements(Set.of(stale, readded), Set.of()),
				new FtsIndexOperation.Clear(),
				new FtsIndexOperation.Statements(Set.of(removed, kept), Set.of()),
				new FtsIndexOperation.Statements(Set.of(readded), Set.of(removed)));
		List<FtsIndexUpdate> updates = new ArrayList<>();
		for (FtsIndexOperation operation : operations) {
			int number = updates.size() + 1;
			updates.add(new FtsIndexUpdate("tx" + number, number, List.of(operation)));
		}
		return updates;
	}

	private static void assertOrderedResult(LuceneFtsIndex index) throws Exception {
		assertEquals(List.of(), search(index, "stale"));
		assertEquals(List.of(), search(index, "removed"));
		assertEquals(List.of("urn:readded"), search(index, "readded"));
		assertEquals(List.of("urn:kept"), search(index, "kept"));
	}

	private static List<String> search(LuceneFtsIndex index, String keywords) throws Exception {
		return index.search(new FtsSearchRequest(keywords, null, 10, null, false, null), 10).stream()
				.map(FtsSearchHit::getIri).toList();
	}

	private Statement statement(String subject, String text) {
		return vf.createStatement(vf.createIRI(subject), vf.createIRI("urn:p"), vf.createLiteral(text),
				vf.createIRI("urn:context"));
	}

	private static long commitGeneration(Path indexDir) throws IOException {
		try (Directory directory = FSDirectory.open(indexDir)) {
			return SegmentInfos.getLastCommitGeneration(directory);
		}
	}

	private FileFtsIndexUpdateCoordinator coordinator(FtsIndexUpdateStrategy strategy,
			FtsIndexUpdateCoordinator.JournalCleaner cleaner) throws IOException {
		return new FileFtsIndexUpdateCoordinator(outbox, STORE_IDENTITY, strategy, cleaner);
	}

	private static void commitWhileFirstDeliveryIsBlocked(FileFtsIndexUpdateCoordinator coordinator,
			BatchStrategy strategy, int count) throws Exception {
		commit(coordinator, 1);
		assertTrue(strategy.firstEntered.await(10, TimeUnit.SECONDS));
		for (int number = 2; number <= count; number++) {
			commit(coordinator, number);
		}
		strategy.releaseFirst.countDown();
	}

	private static void commit(FileFtsIndexUpdateCoordinator coordinator, int number) throws Exception {
		try (var lock = coordinator.acquireCommitLock()) {
			coordinator.prepare("tx" + number, lock.nextSequence(), List.of(new FtsIndexOperation.Clear()));
			coordinator.activate("tx" + number);
		}
	}

	private static void awaitEmpty(FileFtsIndexUpdateCoordinator coordinator) throws Exception {
		awaitRecordCount(coordinator, 0);
	}

	private static void awaitRecordCount(FileFtsIndexUpdateCoordinator coordinator, int count) throws Exception {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
		while (coordinator.status().recordCount() != count && System.nanoTime() < deadline) {
			Thread.sleep(10);
		}
		assertEquals(count, coordinator.status().recordCount());
	}

	/** Records successful deliveries and blocks the first one until released. */
	private static final class BatchStrategy implements FtsIndexUpdateStrategy {
		private final boolean batches;
		private final List<List<Long>> deliveries = new CopyOnWriteArrayList<>();
		private final CountDownLatch firstEntered = new CountDownLatch(1);
		private final CountDownLatch releaseFirst = new CountDownLatch(1);
		private volatile long rejectedSequence = -1;

		private BatchStrategy(boolean batches) {
			this.batches = batches;
		}

		@Override
		public boolean supportsBatches() {
			return batches;
		}

		@Override
		public void apply(FtsIndexUpdate update) throws FtsIndexUpdateException {
			applyBatch(List.of(update));
		}

		@Override
		public void applyBatch(List<FtsIndexUpdate> updates) throws FtsIndexUpdateException {
			firstEntered.countDown();
			try {
				releaseFirst.await();
			} catch (InterruptedException e) {
				throw new FtsIndexUpdateException("Interrupted", e);
			}
			List<Long> sequences = updates.stream().map(FtsIndexUpdate::sequence).toList();
			if (sequences.contains(rejectedSequence)) {
				throw new FtsIndexUpdateException("Rejected record " + rejectedSequence);
			}
			deliveries.add(sequences);
		}

		private List<Long> sequences() {
			return deliveries.stream().flatMap(List::stream).toList();
		}
	}
}
