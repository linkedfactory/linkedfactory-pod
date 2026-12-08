package io.github.linkedfactory.core.kvin.memtable;

import io.github.linkedfactory.core.kvin.records.KvinRecord;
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
import java.util.concurrent.TimeUnit;

/**
 * Appends of single records to a {@link TableFileSet}, without ID lookups and encoding of
 * values: records of {@link #SERIES} series in turn, and records of one series.
 */
@State(Scope.Benchmark)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 3)
@BenchmarkMode(Mode.Throughput)
@Fork(value = 1, jvmArgs = {"-Xms2G", "-Xmx2G"})
@OutputTimeUnit(TimeUnit.SECONDS)
public class TableFileSetWriteBenchmark {
	static final int SERIES = 1000;

	Path tempDir;
	TableFileSet tableFiles;
	long time;
	byte[] value = new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9};

	/**
	 * Runs the benchmarks with the usual JMH arguments; without a benchmark pattern, all
	 * benchmarks of this class.
	 */
	public static void main(String[] args) throws RunnerException, CommandLineOptionException {
		CommandLineOptions cmdOptions = new CommandLineOptions(args);
		OptionsBuilder builder = new OptionsBuilder();
		builder.parent(cmdOptions);
		if (cmdOptions.getIncludes().isEmpty()) {
			builder.include(TableFileSetWriteBenchmark.class.getSimpleName());
		}
		new Runner(builder.build()).run();
	}

	@Setup(Level.Iteration)
	public void setup() throws IOException {
		tempDir = Files.createTempDirectory("tablefileset-write-benchmark");
		tableFiles = new TableFileSet(tempDir);
		time = 0;
	}

	@TearDown(Level.Iteration)
	public void tearDown() throws IOException {
		tableFiles.close();
		FileUtils.deleteDirectory(tempDir.toFile());
	}

	@Benchmark
	public void putSeriesInTurn() throws IOException {
		long t = time++;
		tableFiles.put(new KvinRecord(1L, t % SERIES, 1L, t, 0, value));
	}

	@Benchmark
	public void putOneSeries() throws IOException {
		long t = time++;
		tableFiles.put(new KvinRecord(1L, 1L, 1L, t, 0, value));
	}
}
