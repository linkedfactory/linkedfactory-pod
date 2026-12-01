package io.github.linkedfactory.core.kvin.benchmark;

import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.benchmark.KvinThemeBenchmark.Theme;
import io.github.linkedfactory.core.kvin.iceberg.KvinIcebergOptions;
import io.github.linkedfactory.core.kvin.tiered.HotStore;
import io.github.linkedfactory.core.kvin.tiered.KvinTiered;
import net.enilink.commons.iterator.IExtendedIterator;
import org.apache.commons.io.FileUtils;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.ThreadParams;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.CommandLineOptionException;
import org.openjdk.jmh.runner.options.CommandLineOptions;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Sustained write throughput of a {@link KvinTiered} store with a memtable hot store, while
 * full hot stores are archived to Iceberg in the background.
 * <p>
 * Each trial opens one store and writes into it for all iterations. Each writer thread is a
 * data source that writes the endless data of a {@link Theme} in its own namespace, so the
 * times of each source increase across iterations like those of a live source. The themes
 * differ in their write pattern: {@code process} writes 53 values per put, one of them a new
 * item, {@code machine} writes 3000 values of a new item per put, and {@code sensors} writes one
 * minute of 50 sensors per put and creates no new items after its first put. A put with a new
 * item flushes the URI-IDs to the Iceberg ID tables of the archive, and every eighth flush
 * starts a compaction of these tables.
 * <p>
 * The hot store is archived when it reaches {@link #maxHotStoreSize} bytes; 0 never archives.
 * Writes wait when the next hot store is also full before the archival ends, so a slow archival
 * lowers the throughput. The primary score is puts per second, and the secondary score
 * {@code tuples} is values per second. Use {@code -bm sample} for the distribution of the put
 * times, which shows the waits. The batches are generated before each put and are not measured.
 * After the trial, values of the first and the last put of each source are read back.
 * <p>
 * Run {@link #main(String[])} with regular JMH arguments to select parameters, for example
 * {@code -p theme=process -p maxHotStoreSize=33554432 -t 4}.
 */
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgs = {"-Xmx4g", "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"})
@Warmup(iterations = 2, time = 10, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 10, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Threads(1)
public class KvinSustainedIngestionBenchmark {
	static final Pattern HOT_STORE = Pattern.compile("hot-(\\d+)");
	// the number of values of a put that are read back after the trial
	static final int CHECKED_VALUES = 50;

	@Param
	public Theme theme;

	@Param({"0", "67108864"})
	public long maxHotStoreSize;

	Path storeDir;
	KvinTiered kvin;
	final List<Source> sources = new CopyOnWriteArrayList<>();

	public static void main(String[] args) throws RunnerException, CommandLineOptionException {
		CommandLineOptions cmdOptions = new CommandLineOptions(args);
		OptionsBuilder builder = new OptionsBuilder();
		builder.parent(cmdOptions);
		if (cmdOptions.getIncludes().isEmpty()) {
			builder.include(KvinSustainedIngestionBenchmark.class.getSimpleName());
		}
		new Runner(builder.build()).run();
	}

	/**
	 * A data source that writes in one thread.
	 */
	@State(Scope.Thread)
	@AuxCounters(AuxCounters.Type.OPERATIONS)
	public static class Source {
		// counted by JMH as values per second
		public long tuples;
		KvinThemeData data;
		List<KvinTuple> batch;
		volatile List<KvinTuple> first, last;

		@Setup(Level.Trial)
		public void setup(KvinSustainedIngestionBenchmark benchmark, ThreadParams threadParams) {
			init(benchmark, threadParams.getThreadIndex());
		}

		void init(KvinSustainedIngestionBenchmark benchmark, int index) {
			data = benchmark.theme.data(benchmark.theme.namespace + "source" + index + "/");
			benchmark.sources.add(this);
		}

		@Setup(Level.Invocation)
		public void nextBatch() {
			batch = data.nextBatch();
			if (first == null) {
				first = batch;
			}
			last = batch;
		}
	}

	@Setup(Level.Trial)
	public void setup() throws IOException {
		storeDir = Files.createTempDirectory("kvin-ingestion-" + theme + "-");
		kvin = new KvinTiered(storeDir.toFile(), null,
				KvinIcebergOptions.builder(storeDir.resolve("archive").toAbsolutePath().toString()).build(),
				HotStore.MEMTABLE, maxHotStoreSize);
	}

	@TearDown(Level.Iteration)
	public void reportArchivals() {
		System.out.println("Archivals started: " + archivalsStarted());
	}

	@TearDown(Level.Trial)
	public void tearDown() throws IOException {
		try {
			for (Source source : sources) {
				checkStored(source.first);
				checkStored(source.last);
			}
		} finally {
			try {
				kvin.close();
			} finally {
				FileUtils.deleteDirectory(storeDir.toFile());
			}
		}
	}

	@Benchmark
	public void put(Source source) {
		kvin.put(source.batch);
		source.tuples += source.batch.size();
	}

	/**
	 * The number of archivals that started: each one starts a new hot store with the next
	 * number.
	 */
	long archivalsStarted() {
		try (Stream<Path> files = Files.list(storeDir)) {
			long newest = files.map(f -> HOT_STORE.matcher(f.getFileName().toString()))
					.filter(Matcher::matches)
					.mapToLong(m -> Long.parseLong(m.group(1)))
					.max().orElse(1);
			return newest - 1;
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	/**
	 * Fails if values of the given put, spread over the put, cannot be read from the store.
	 */
	void checkStored(List<KvinTuple> batch) {
		if (batch == null) {
			return;
		}
		int step = Math.max(1, batch.size() / CHECKED_VALUES);
		for (int i = 0; i < batch.size(); i += step) {
			KvinTuple expected = batch.get(i);
			List<KvinTuple> found = new ArrayList<>();
			try (IExtendedIterator<KvinTuple> tuples = kvin.fetch(expected.item, expected.property,
					expected.context, expected.time, expected.time, 0, 0, null)) {
				tuples.forEachRemaining(found::add);
			}
			if (!found.contains(expected)) {
				throw new IllegalStateException("Value " + expected + " is missing, found " + found);
			}
		}
	}
}
