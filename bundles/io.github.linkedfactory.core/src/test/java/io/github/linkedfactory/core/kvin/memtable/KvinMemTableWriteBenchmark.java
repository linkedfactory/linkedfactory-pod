package io.github.linkedfactory.core.kvin.memtable;

import io.github.linkedfactory.core.kvin.KvinTuple;
import net.enilink.komma.core.URI;
import net.enilink.komma.core.URIs;
import org.apache.commons.io.FileUtils;
import org.openjdk.jmh.annotations.*;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Write throughput of {@link KvinMemTable} in values per second: puts of single values from one
 * and from four threads, puts of {@link #BATCH_SIZE} values of different items, and puts of
 * {@link #BATCH_SIZE} values of one item. The IDs of all items exist before the measurement, so
 * that creating IDs is not measured.
 */
@State(Scope.Benchmark)
@Warmup(iterations = 2, time = 3)
@Measurement(iterations = 3, time = 5)
@BenchmarkMode(Mode.Throughput)
@Fork(value = 1, jvmArgs = {"-Xms2G", "-Xmx2G"})
@OutputTimeUnit(TimeUnit.SECONDS)
public class KvinMemTableWriteBenchmark {
	static final int ITEMS = 1000;
	static final int BATCH_SIZE = 10_000;

	@Param({"false", "true"})
	boolean syncWrites;

	Path tempDir;
	KvinMemTable store;
	URI context = URIs.createURI("ctx:benchmark");
	URI property = URIs.createURI("http://example.org/value");
	URI[] items = new URI[ITEMS];
	AtomicLong nextTime = new AtomicLong();
	int nextItem;

	/**
	 * Runs the benchmarks with the usual JMH arguments; without a benchmark pattern, all
	 * benchmarks of this class.
	 */
	public static void main(String[] args) throws RunnerException, CommandLineOptionException {
		CommandLineOptions cmdOptions = new CommandLineOptions(args);
		OptionsBuilder builder = new OptionsBuilder();
		builder.parent(cmdOptions);
		if (cmdOptions.getIncludes().isEmpty()) {
			builder.include(KvinMemTableWriteBenchmark.class.getSimpleName());
		}
		new Runner(builder.build()).run();
	}

	@Setup(Level.Iteration)
	public void setup() throws IOException {
		tempDir = Files.createTempDirectory("memtable-write-benchmark");
		store = new KvinMemTable(tempDir, syncWrites);
		List<KvinTuple> tuples = new ArrayList<>();
		for (int i = 0; i < ITEMS; i++) {
			items[i] = URIs.createURI("http://example.org/machine/" + i + "/sensor");
			tuples.add(new KvinTuple(context, items[i], property, 0, 0, 0.0));
		}
		store.put(tuples);
		nextTime.set(1);
	}

	@TearDown(Level.Iteration)
	public void tearDown() throws IOException {
		store.close();
		FileUtils.deleteDirectory(tempDir.toFile());
	}

	private KvinTuple nextTuple() {
		long time = nextTime.getAndIncrement();
		return new KvinTuple(context, items[(int) (time % ITEMS)], property, time, 0, (double) time);
	}

	@Benchmark
	@Threads(1)
	public void putSingle() {
		store.put(nextTuple());
	}

	@Benchmark
	@Threads(4)
	public void putSingle4Threads() {
		store.put(nextTuple());
	}

	@Benchmark
	@Threads(1)
	@OperationsPerInvocation(BATCH_SIZE)
	public void putBatch() {
		List<KvinTuple> tuples = new ArrayList<>(BATCH_SIZE);
		for (int i = 0; i < BATCH_SIZE; i++) {
			tuples.add(nextTuple());
		}
		store.put(tuples);
	}

	@Benchmark
	@Threads(1)
	@OperationsPerInvocation(BATCH_SIZE)
	public void putSeriesBatch() {
		URI item = items[nextItem++ % ITEMS];
		List<KvinTuple> tuples = new ArrayList<>(BATCH_SIZE);
		for (int i = 0; i < BATCH_SIZE; i++) {
			long time = nextTime.getAndIncrement();
			tuples.add(new KvinTuple(context, item, property, time, 0, (double) time));
		}
		store.put(tuples);
	}
}
