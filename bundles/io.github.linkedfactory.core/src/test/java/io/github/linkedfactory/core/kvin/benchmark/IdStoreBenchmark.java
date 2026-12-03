package io.github.linkedfactory.core.kvin.benchmark;

import io.github.linkedfactory.core.kvin.iceberg.IcebergIdStore;
import io.github.linkedfactory.core.kvin.iceberg.KvinIcebergOptions;
import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import io.github.linkedfactory.core.kvin.leveldb.LevelDbIdStore;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Compares the URI-ID stores: creating IDs, lookups of cached IDs, and lookups after the store
 * was opened again, when nothing is cached.
 * <p>
 * Each trial starts with a store of {@link #IDS} item URIs. The cold benchmarks open the store
 * again before each invocation and look up {@link #COLD_LOOKUPS} random URIs or IDs; JMH
 * reports the time of one lookup.
 * <p>
 * The create-heavy benchmarks resemble puts that bring new items: each flush resolves
 * {@link #KNOWN_PER_FLUSH} distinct known URIs, which are cached, and creates
 * {@link CreateHeavy#newPerFlush} new IDs, so that a store that commits each flush pays for many
 * small commits.
 */
@Fork(value = 1, jvmArgs = {"-Xmx2g", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"})
@Warmup(iterations = 2)
@Measurement(iterations = 5)
public class IdStoreBenchmark {
	static final int IDS = 100_000;
	static final int BATCH = 1000;
	static final int COLD_LOOKUPS = 100;
	static final int KNOWN_PER_FLUSH = 100;
	static final int CONCURRENT_THREADS = 4;

	public enum StoreType {
		leveldb {
			@Override
			IdStore open(Path dir) throws IOException {
				return new LevelDbIdStore(dir.resolve("ids").toFile());
			}
		},
		iceberg {
			@Override
			IdStore open(Path dir) {
				return new IcebergIdStore(dir.toString());
			}
		},
		/**
		 * Iceberg with the local copy of the mappings, as used by KvinTiered.
		 */
		icebergCopy {
			@Override
			IdStore open(Path dir) {
				return new IcebergIdStore(KvinIcebergOptions.builder(dir.toString())
						.idCacheDirectory(dir.resolve("id-cache")).build());
			}
		};

		abstract IdStore open(Path dir) throws IOException;
	}

	static URI uri(int nr) {
		return URIs.createURI("http://example.org/plant/line" + (nr % 50) + "/machine" + nr);
	}

	/**
	 * Looks up all {@link #IDS} known URIs, so that the store caches their IDs.
	 */
	static void fillCaches(IdStore ids) {
		for (int i = 0; i < IDS; i += BATCH) {
			List<URI> uris = new ArrayList<>();
			for (int nr = i; nr < i + BATCH; nr++) {
				uris.add(uri(nr));
			}
			ids.getIds(uris, IdKind.ITEM, false);
		}
	}

	static void close(IdStore store) throws Exception {
		((AutoCloseable) store).close();
	}

	/**
	 * A store with {@link #IDS} mappings, created once per trial.
	 */
	@State(Scope.Benchmark)
	public static class Prepared {
		@Param
		public StoreType store;

		Path dir;

		@Setup(Level.Trial)
		public void create() throws Exception {
			dir = Files.createTempDirectory("ids-" + store).toAbsolutePath();
			IdStore ids = store.open(dir);
			for (int i = 0; i < IDS; i += BATCH) {
				List<URI> uris = new ArrayList<>();
				for (int nr = i; nr < i + BATCH; nr++) {
					uris.add(uri(nr));
				}
				ids.getIds(uris, IdKind.ITEM, true);
				ids.flush();
			}
			close(ids);
		}

		@TearDown(Level.Trial)
		public void delete() throws IOException {
			FileUtils.deleteDirectory(dir.toFile());
		}
	}

	/**
	 * The prepared store, opened once per trial.
	 */
	@State(Scope.Benchmark)
	public static class Open {
		IdStore ids;
		final Random random = new Random(1);
		int created;

		@Setup(Level.Trial)
		public void open(Prepared prepared) throws Exception {
			ids = prepared.store.open(prepared.dir);
			fillCaches(ids);
		}

		@TearDown(Level.Trial)
		public void close() throws Exception {
			IdStoreBenchmark.close(ids);
		}
	}

	/**
	 * The prepared store, opened again before each invocation, so that nothing is cached.
	 */
	@State(Scope.Benchmark)
	public static class Cold {
		IdStore ids;
		final Random random = new Random(1);
		final List<URI> uris = new ArrayList<>();
		final List<Long> idList = new ArrayList<>();

		@Setup(Level.Invocation)
		public void open(Prepared prepared) throws Exception {
			ids = prepared.store.open(prepared.dir);
			uris.clear();
			idList.clear();
			for (int i = 0; i < COLD_LOOKUPS; i++) {
				uris.add(uri(random.nextInt(IDS)));
				idList.add(1L + random.nextInt(IDS));
			}
		}

		@TearDown(Level.Invocation)
		public void close() throws Exception {
			IdStoreBenchmark.close(ids);
		}
	}

	/**
	 * The prepared store, opened once per trial with filled caches, to which the create-heavy
	 * benchmarks add new URIs in small batches. The store grows during the trial.
	 */
	@State(Scope.Benchmark)
	public static class CreateHeavy {
		/**
		 * The number of new URIs per flush.
		 */
		@Param({"1", "10", "100"})
		public int newPerFlush;

		IdStore ids;
		final AtomicInteger created = new AtomicInteger();
		final AtomicInteger threads = new AtomicInteger();

		@Setup(Level.Trial)
		public void open(Prepared prepared) throws Exception {
			ids = prepared.store.open(prepared.dir);
			fillCaches(ids);
		}

		@TearDown(Level.Trial)
		public void close() throws Exception {
			IdStoreBenchmark.close(ids);
		}

		/**
		 * Resolves known URIs and new URIs with one call, and flushes the new IDs.
		 */
		Map<URI, Long> createAndFlush(Random random) {
			Set<URI> known = new LinkedHashSet<>();
			while (known.size() < KNOWN_PER_FLUSH) {
				known.add(uri(random.nextInt(IDS)));
			}
			List<URI> uris = new ArrayList<>(KNOWN_PER_FLUSH + newPerFlush);
			uris.addAll(known);
			for (int i = 0; i < newPerFlush; i++) {
				uris.add(URIs.createURI("http://example.org/plant/new/machine" + created.getAndIncrement()));
			}
			Map<URI, Long> result = ids.getIds(uris, IdKind.ITEM, true);
			ids.flush();
			return result;
		}
	}

	/**
	 * The random numbers of one benchmark thread, with a seed per thread, so that each run
	 * picks the same known URIs.
	 */
	@State(Scope.Thread)
	public static class ThreadRandom {
		Random random;

		@Setup(Level.Trial)
		public void seed(CreateHeavy state) {
			random = new Random(state.threads.incrementAndGet());
		}
	}

	public static void main(String[] args) throws RunnerException, CommandLineOptionException {
		CommandLineOptions cmdOptions = new CommandLineOptions(args);
		OptionsBuilder builder = new OptionsBuilder();
		builder.parent(cmdOptions);
		if (cmdOptions.getIncludes().isEmpty()) {
			builder.include(IdStoreBenchmark.class.getSimpleName());
		}
		new Runner(builder.build()).run();
	}

	/**
	 * Creates the IDs of {@link #BATCH} new URIs and flushes them. The store grows during the
	 * benchmark.
	 */
	@Benchmark
	@BenchmarkMode(Mode.AverageTime)
	@OutputTimeUnit(TimeUnit.MILLISECONDS)
	public Map<URI, Long> create(Open open) {
		List<URI> uris = new ArrayList<>(BATCH);
		for (int i = 0; i < BATCH; i++) {
			uris.add(URIs.createURI("http://example.org/new/" + open.created++));
		}
		Map<URI, Long> result = open.ids.getIds(uris, IdKind.ITEM, true);
		open.ids.flush();
		return result;
	}

	/**
	 * Looks up the ID of a URI that is cached.
	 */
	@Benchmark
	@BenchmarkMode(Mode.AverageTime)
	@OutputTimeUnit(TimeUnit.MICROSECONDS)
	public long lookupCached(Open open) {
		return open.ids.getId(uri(open.random.nextInt(IDS)), IdKind.ITEM, false);
	}

	/**
	 * Looks up the IDs of URIs one by one after opening the store.
	 */
	@Benchmark
	@BenchmarkMode(Mode.SingleShotTime)
	@OutputTimeUnit(TimeUnit.MICROSECONDS)
	@OperationsPerInvocation(COLD_LOOKUPS)
	@Warmup(iterations = 2, batchSize = 1)
	@Measurement(iterations = 5, batchSize = 1)
	public long lookupCold(Cold cold) {
		long sum = 0;
		for (URI uri : cold.uris) {
			sum += cold.ids.getId(uri, IdKind.ITEM, false);
		}
		return sum;
	}

	/**
	 * Looks up the IDs of all URIs with one call after opening the store.
	 */
	@Benchmark
	@BenchmarkMode(Mode.SingleShotTime)
	@OutputTimeUnit(TimeUnit.MICROSECONDS)
	@OperationsPerInvocation(COLD_LOOKUPS)
	public Map<URI, Long> lookupColdBatch(Cold cold) {
		return cold.ids.getIds(cold.uris, IdKind.ITEM, false);
	}

	/**
	 * Looks up the URIs of IDs one by one after opening the store.
	 */
	@Benchmark
	@BenchmarkMode(Mode.SingleShotTime)
	@OutputTimeUnit(TimeUnit.MICROSECONDS)
	@OperationsPerInvocation(COLD_LOOKUPS)
	public int uriCold(Cold cold) {
		int found = 0;
		for (long id : cold.idList) {
			if (cold.ids.getUri(id, IdKind.ITEM) != null) {
				found++;
			}
		}
		return found;
	}

	/**
	 * Resolves {@link #KNOWN_PER_FLUSH} distinct cached URIs, creates
	 * {@link CreateHeavy#newPerFlush} new IDs, and flushes them. JMH reports the time of one
	 * flush.
	 */
	@Benchmark
	@BenchmarkMode(Mode.AverageTime)
	@OutputTimeUnit(TimeUnit.MILLISECONDS)
	public Map<URI, Long> createHeavy(CreateHeavy state, ThreadRandom random) {
		return state.createAndFlush(random.random);
	}

	/**
	 * Like {@link #createHeavy}, with {@link #CONCURRENT_THREADS} threads that flush the same
	 * store at the same time.
	 */
	@Benchmark
	@BenchmarkMode(Mode.AverageTime)
	@OutputTimeUnit(TimeUnit.MILLISECONDS)
	@Threads(CONCURRENT_THREADS)
	public Map<URI, Long> createHeavyConcurrent(CreateHeavy state, ThreadRandom random) {
		return state.createAndFlush(random.random);
	}
}
