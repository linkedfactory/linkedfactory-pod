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
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Compares the URI-ID stores: creating IDs, lookups of cached IDs, and lookups after the store
 * was opened again, when nothing is cached.
 * <p>
 * Each trial starts with a store of {@link #IDS} item URIs. The cold benchmarks open the store
 * again before each invocation and look up {@link #COLD_LOOKUPS} random URIs or IDs; JMH
 * reports the time of one lookup.
 */
@Fork(value = 1, jvmArgs = {"-Xmx2g", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"})
@Warmup(iterations = 2)
@Measurement(iterations = 5)
public class IdStoreBenchmark {
	static final int IDS = 100_000;
	static final int BATCH = 1000;
	static final int COLD_LOOKUPS = 100;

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
		 * Iceberg with the local copy of the mappings, as used by KvinPartitioned.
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
			// fill the caches
			for (int i = 0; i < IDS; i += BATCH) {
				List<URI> uris = new ArrayList<>();
				for (int nr = i; nr < i + BATCH; nr++) {
					uris.add(uri(nr));
				}
				ids.getIds(uris, IdKind.ITEM, false);
			}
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
}
