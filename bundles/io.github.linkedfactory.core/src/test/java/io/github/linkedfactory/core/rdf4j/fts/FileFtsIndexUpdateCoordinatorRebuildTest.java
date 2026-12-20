package io.github.linkedfactory.core.rdf4j.fts;

import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The worker rebuilds the index in the background, before it delivers the records of the outbox. */
public class FileFtsIndexUpdateCoordinatorRebuildTest {
	@Rule
	public TemporaryFolder folder = new TemporaryFolder();
	private Path outbox;
	private Path indexDir;

	@Before
	public void setUp() throws Exception {
		outbox = folder.newFolder("outbox").toPath();
		indexDir = folder.newFolder("index").toPath();
	}

	@Test
	public void transactionsCommittedDuringTheRebuildAreAppliedAfterIt() throws Exception {
		CountDownLatch scanning = new CountDownLatch(1);
		CountDownLatch resume = new CountDownLatch(1);
		// The scan still sees "removed", and already sees "added".
		Store store = new Store(statement("removed"), statement("added"), statement("kept")) {
			@Override
			void beforeStatement(int index) throws Exception {
				if (index == 0) {
					scanning.countDown();
					assertTrue(resume.await(10, TimeUnit.SECONDS));
				}
			}
		};
		try (LuceneFtsIndex index = new LuceneFtsIndex(indexDir);
				FileFtsIndexUpdateCoordinator coordinator = coordinator(index)) {
			coordinator.recover(store);
			assertTrue(scanning.await(10, TimeUnit.SECONDS));
			// Commits return although the rebuild is still running.
			commit(coordinator, "tx1", Set.of(statement("added")), Set.of());
			commit(coordinator, "tx2", Set.of(), Set.of(statement("removed")));
			assertEquals(2, coordinator.status().pendingRecordCount());
			assertFalse(index.isComplete());

			resume.countDown();
			awaitDelivery(coordinator, index);
			assertEquals(List.of("urn:added", "urn:kept"), search(index));
			assertEquals(1, store.scans.get());
		}
	}

	@Test
	public void failedRebuildIsRepeatedBeforeAnyRecordIsDelivered() throws Exception {
		Store store = new Store(statement("first"), statement("second")) {
			@Override
			void beforeStatement(int index) throws Exception {
				if (index == 1 && scans.get() == 1) {
					throw new IllegalStateException("Simulated failure of the RDF store");
				}
			}
		};
		try (LuceneFtsIndex index = new LuceneFtsIndex(indexDir);
				FileFtsIndexUpdateCoordinator coordinator = coordinator(index)) {
			coordinator.recover(store);
			commit(coordinator, "tx1", Set.of(statement("third")), Set.of());
			long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
			while (coordinator.status().deliveryFailureCount() == 0 && System.nanoTime() < deadline) {
				Thread.sleep(5);
			}
			assertNotNull(coordinator.status().lastFailure());
			assertFalse(index.isComplete());

			awaitDelivery(coordinator, index);
			assertEquals(List.of("urn:first", "urn:second", "urn:third"), search(index));
			assertEquals(2, store.scans.get());
			assertNull(coordinator.status().lastFailure());
		}
	}

	@Test
	public void closingStopsTheRebuildAndTheNextStartRepeatsIt() throws Exception {
		CountDownLatch scanning = new CountDownLatch(1);
		Store endless = new Store(statement("first"), statement("second")) {
			@Override
			boolean hasStatement(int index) {
				return true;
			}

			@Override
			void beforeStatement(int index) {
				if (index == 2) {
					scanning.countDown();
				}
			}
		};
		try (LuceneFtsIndex index = new LuceneFtsIndex(indexDir)) {
			FileFtsIndexUpdateCoordinator coordinator = coordinator(index);
			coordinator.recover(endless);
			assertTrue(scanning.await(10, TimeUnit.SECONDS));
			commit(coordinator, "tx1", Set.of(statement("third")), Set.of());
			coordinator.close();
			coordinator.awaitTermination();
			assertEquals(0, coordinator.status().deliveryFailureCount());
			assertEquals(1, coordinator.status().pendingRecordCount());
		}

		Store store = new Store(statement("second"), statement("third"));
		store.committed = Set.of("tx1");
		try (LuceneFtsIndex index = new LuceneFtsIndex(indexDir);
				FileFtsIndexUpdateCoordinator coordinator = coordinator(index)) {
			assertFalse(index.isComplete());
			coordinator.recover(store);
			awaitDelivery(coordinator, index);
			assertEquals(List.of("urn:second", "urn:third"), search(index));
		}
	}

	private FileFtsIndexUpdateCoordinator coordinator(LuceneFtsIndex index) throws Exception {
		return new FileFtsIndexUpdateCoordinator(outbox, "rebuild-test", new LuceneFtsSearchService(index), id -> {
		});
	}

	private static void commit(FileFtsIndexUpdateCoordinator coordinator, String id, Set<Statement> added,
			Set<Statement> removed) throws Exception {
		try (var lock = coordinator.acquireCommitLock()) {
			coordinator.prepare(id, lock.nextSequence(), List.of(new FtsIndexOperation.Statements(added, removed)));
			coordinator.activate(id);
		}
	}

	private static void awaitDelivery(FileFtsIndexUpdateCoordinator coordinator, LuceneFtsIndex index)
			throws Exception {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
		while ((!index.isComplete() || coordinator.status().recordCount() > 0) && System.nanoTime() < deadline) {
			Thread.sleep(5);
		}
		assertTrue(index.isComplete());
		assertEquals(0, coordinator.status().recordCount());
	}

	private static List<String> search(LuceneFtsIndex index) throws Exception {
		return index.search(new FtsSearchRequest("fox", null, 0, null, false, null), 10).stream()
				.map(FtsSearchHit::getIri).sorted().toList();
	}

	private static Statement statement(String name) {
		var vf = SimpleValueFactory.getInstance();
		return vf.createStatement(vf.createIRI("urn:" + name), vf.createIRI("urn:p"), vf.createLiteral("fox"));
	}

	private static class Store implements FtsIndexUpdateCoordinator.CommittedTransactions {
		final AtomicInteger scans = new AtomicInteger();
		private final Statement[] statements;
		private Set<String> committed = Set.of();

		Store(Statement... statements) {
			this.statements = statements;
		}

		void beforeStatement(int index) throws Exception {
		}

		boolean hasStatement(int index) {
			return index < statements.length;
		}

		@Override
		public Set<String> read() {
			return committed;
		}

		@Override
		public boolean canReplayStore() {
			return true;
		}

		@Override
		public void replayStore(FtsIndexUpdateCoordinator.StoreReplayConsumer consumer) throws Exception {
			scans.incrementAndGet();
			consumer.accept(() -> new Iterator<>() {
				private int next = -1;

				@Override
				public boolean hasNext() {
					return next < 0 || hasStatement(next);
				}

				@Override
				public FtsIndexOperation next() {
					if (!hasNext()) {
						throw new NoSuchElementException();
					}
					int index = next++;
					if (index < 0) {
						return new FtsIndexOperation.Clear();
					}
					try {
						beforeStatement(index);
					} catch (RuntimeException e) {
						throw e;
					} catch (Exception e) {
						throw new IllegalStateException(e);
					}
					return new FtsIndexOperation.Statements(Set.of(statements[index % statements.length]), Set.of());
				}
			});
		}
	}
}
