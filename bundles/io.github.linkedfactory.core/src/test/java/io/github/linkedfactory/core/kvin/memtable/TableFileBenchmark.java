package io.github.linkedfactory.core.kvin.memtable;

import io.github.linkedfactory.core.kvin.records.KvinRecord;
import org.apache.commons.io.FileUtils;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Reads of one series of a {@link TableFile} that already holds <code>size</code> values:
 * the latest value after each write, and a window of 100 values in the middle of the series.
 */
@State(Scope.Benchmark)
@Warmup(iterations = 2, time = 2)
@Measurement(iterations = 3, time = 3)
@BenchmarkMode(Mode.AverageTime)
@Fork(value = 1, jvmArgs = {"-Xms1G", "-Xmx1G"})
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class TableFileBenchmark {
	@Param({"10000", "100000"})
	int size;

	Path tempDir;
	TableFile tableFile;
	long nextTime;
	Random random = new Random(42);

	public static void main(String[] args) throws RunnerException {
		Options opt = new OptionsBuilder()
				.include(TableFileBenchmark.class.getSimpleName())
				.build();
		new Runner(opt).run();
	}

	@Setup(Level.Iteration)
	public void setup() throws IOException {
		tempDir = Files.createTempDirectory("tablefile-benchmark");
		tableFile = new TableFile(tempDir.resolve("table.data"));
		for (nextTime = 0; nextTime < size; nextTime++) {
			tableFile.put(record(nextTime));
		}
		// sorts the initial values
		tableFile.fetch(1L, 1L, 1L, 1).toList();
	}

	@TearDown(Level.Iteration)
	public void tearDown() throws IOException {
		tableFile.close();
		FileUtils.deleteDirectory(tempDir.toFile());
	}

	private static KvinRecord record(long time) {
		return new KvinRecord(1L, 1L, 1L, time, 0, new byte[]{1, 2, 3, 4, 5, 6, 7, 8});
	}

	@Benchmark
	public void writeThenReadLatest(Blackhole blackhole) throws IOException {
		tableFile.put(record(nextTime++));
		blackhole.consume(tableFile.fetch(1L, 1L, 1L, 1).toList());
	}

	@Benchmark
	public void writeOutOfOrderThenReadLatest(Blackhole blackhole) throws IOException {
		tableFile.put(record(random.nextInt(size)));
		blackhole.consume(tableFile.fetch(1L, 1L, 1L, 1).toList());
	}

	@Benchmark
	public void readWindow(Blackhole blackhole) {
		long end = size / 2 + random.nextInt(size / 4);
		blackhole.consume(tableFile.fetch(1L, 1L, 1L, end, end - 99, Long.MAX_VALUE, 0, null).toList());
	}
}
