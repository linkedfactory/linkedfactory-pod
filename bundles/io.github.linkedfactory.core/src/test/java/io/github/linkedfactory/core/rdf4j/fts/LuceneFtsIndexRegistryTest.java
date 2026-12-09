package io.github.linkedfactory.core.rdf4j.fts;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;

public class LuceneFtsIndexRegistryTest {
	private Path indexDir;

	@Before
	public void setUp() throws IOException {
		indexDir = Files.createTempDirectory("lucene-fts-registry-");
	}

	@After
	public void tearDown() throws IOException {
		LuceneFtsIndexRegistry.release(indexDir.toString());
		deleteRecursively(indexDir);
	}

	@Test
	public void getOrCreateReturnsTheSameInstanceForTheSameDirectory() throws IOException {
		LuceneFtsIndex first = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		LuceneFtsIndex second = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		assertSame(first, second);
		LuceneFtsIndexRegistry.release(indexDir.toString());
		LuceneFtsIndexRegistry.release(indexDir.toString());
	}

	@Test
	public void releaseDoesNotCloseTheSharedIndexWhileReferencesRemain() throws IOException {
		LuceneFtsIndex first = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());

		LuceneFtsIndexRegistry.release(indexDir.toString());

		first.commit();

		LuceneFtsIndexRegistry.release(indexDir.toString());
	}

	@Test
	public void releasingTheLastReferenceClosesTheIndexAndAllowsAFreshOneAfterward() throws IOException {
		LuceneFtsIndex first = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());

		LuceneFtsIndexRegistry.release(indexDir.toString());

		assertThrows(Exception.class, first::commit);

		LuceneFtsIndex second = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		assertNotSame(first, second);
		LuceneFtsIndexRegistry.release(indexDir.toString());
	}

	@Test
	public void concurrentReleaseAndReacquisitionNeverRacesTheLuceneWriteLock() throws Exception {
		// Each round starts with exactly one live reference, then releases it (triggering a
		// close) and reacquires it on the same key at the same instant, on purpose: a
		// reacquisition that opens a new IndexWriter before the old one has released its
		// Lucene write lock must fail fast with a lock-obtain error instead of being masked.
		LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		int rounds = 100;
		ExecutorService pool = Executors.newFixedThreadPool(2);
		try {
			for (int round = 0; round < rounds; round++) {
				CyclicBarrier barrier = new CyclicBarrier(2);
				Future<?> releaseFuture = pool.submit(() -> {
					barrier.await();
					LuceneFtsIndexRegistry.release(indexDir.toString());
					return null;
				});
				Future<?> reacquireFuture = pool.submit(() -> {
					barrier.await();
					LuceneFtsIndex reacquired = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
					reacquired.commit();
					return null;
				});
				releaseFuture.get(10, TimeUnit.SECONDS);
				reacquireFuture.get(10, TimeUnit.SECONDS);
			}
		} finally {
			pool.shutdown();
		}
		LuceneFtsIndexRegistry.release(indexDir.toString());
	}

	@Test
	public void closeFailureKeepsTheEntryOutOfCirculationInsteadOfRacingTheWriteLock() throws Exception {
		LuceneFtsIndex index = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());

		// Force close() to fail partway through by pulling the underlying directory out from
		// under it, without going through the registry: this simulates close() failing after
		// only some of searcherManager/writer/directory have released their resources, which
		// leaves whether the Lucene write lock was released genuinely unknown.
		java.lang.reflect.Field directoryField = LuceneFtsIndex.class.getDeclaredField("directory");
		directoryField.setAccessible(true);
		((org.apache.lucene.store.Directory) directoryField.get(index)).close();

		assertThrows(Exception.class, () -> LuceneFtsIndexRegistry.release(indexDir.toString()));

		// A later acquisition must fail fast instead of hanging forever or silently opening a
		// second writer on a directory whose lock may still be held by the failed close().
		assertThrows(IOException.class, () -> LuceneFtsIndexRegistry.getOrCreate(indexDir.toString()));
	}

	@Test
	public void releasingMoreTimesThanAcquiredIsASafeNoOpAndDoesNotDoubleCloseTheIndex() throws Exception {
		LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		LuceneFtsIndexRegistry.release(indexDir.toString());
		// Extra, unmatched releases must not re-trigger close() on an index that is already
		// closing/closed: a double close() would surface here as an unexpected exception.
		LuceneFtsIndexRegistry.release(indexDir.toString());
		LuceneFtsIndexRegistry.release(indexDir.toString());

		LuceneFtsIndex fresh = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		fresh.commit();
		LuceneFtsIndexRegistry.release(indexDir.toString());
	}

	@Test
	public void referenceCountingHoldsAcrossInterleavedAcquireAndReleaseFromMultipleOwners() throws Exception {
		LuceneFtsIndex first = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		LuceneFtsIndex second = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		LuceneFtsIndexRegistry.release(indexDir.toString());
		LuceneFtsIndex third = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		assertSame(first, second);
		assertSame(first, third);

		first.commit();
		LuceneFtsIndexRegistry.release(indexDir.toString());
		first.commit();

		LuceneFtsIndexRegistry.release(indexDir.toString());
		assertThrows(Exception.class, first::commit);

		LuceneFtsIndex fresh = LuceneFtsIndexRegistry.getOrCreate(indexDir.toString());
		assertNotSame(first, fresh);
		LuceneFtsIndexRegistry.release(indexDir.toString());
	}

	@Test
	public void differentSymbolicLinksToTheSamePhysicalDirectoryShareOneRegistryEntry() throws IOException {
		Path real = indexDir.resolve("real");
		Files.createDirectories(real);
		Path link = indexDir.resolve("link");
		try {
			Files.createSymbolicLink(link, real);
		} catch (UnsupportedOperationException | IOException e) {
			Assume.assumeNoException("Symbolic links are not supported in this environment", e);
		}

		LuceneFtsIndex viaReal = LuceneFtsIndexRegistry.getOrCreate(real.toString());
		LuceneFtsIndex viaLink = LuceneFtsIndexRegistry.getOrCreate(link.toString());
		assertSame(viaReal, viaLink);

		LuceneFtsIndexRegistry.release(real.toString());
		LuceneFtsIndexRegistry.release(link.toString());
	}

	private static void deleteRecursively(Path dir) throws IOException {
		if (!Files.exists(dir)) {
			return;
		}
		try (var stream = Files.walk(dir)) {
			stream.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
				try {
					Files.deleteIfExists(p);
				} catch (IOException ignored) {
				}
			});
		}
	}
}
