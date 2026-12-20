package io.github.linkedfactory.core.rdf4j.fts.benchmark;

import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsIndex;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsSearchService;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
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
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Measures the latency of adding one more entry to a subject that already holds
 * {@code existingEntries} entries. The index has one document per subject and model and reads, decodes and
 * rewrites a subject's whole document on every update, so this latency grows with the
 * subject's existing entry count; {@link FtsBackendLifecycleBenchmark} and
 * {@link FtsSailBenchmark} only exercise distinct subjects and do not show that growth.
 */
@State(Scope.Benchmark)
@Threads(1)
@Fork(1)
@Warmup(iterations = 1)
@Measurement(iterations = 5)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class FtsSubjectGrowthBenchmark {
	private static final SimpleValueFactory VF = SimpleValueFactory.getInstance();
	private static final IRI SUBJECT = VF.createIRI("urn:fts-benchmark:growing-subject");
	private static final int SEED_BATCH_SIZE = 500;

	@Param({ "100", "1000", "10000" })
	public int existingEntries;

	private Path workDir;
	private LuceneFtsIndex index;
	private LuceneFtsSearchService service;
	private int nextProperty;

	@Setup(Level.Invocation)
	public void prepareSubjectWithExistingEntries() throws Exception {
		workDir = Files.createTempDirectory("fts-subject-growth-jmh-");
		index = new LuceneFtsIndex(workDir.resolve("index"));
		service = new LuceneFtsSearchService(index);
		nextProperty = 0;
		for (int seeded = 0; seeded < existingEntries; seeded += SEED_BATCH_SIZE) {
			service.begin();
			service.addRemoveStatements(entryBatch(Math.min(SEED_BATCH_SIZE, existingEntries - seeded)), Set.of());
			service.commit();
		}
	}

	// commit() is deliberately not called here: its fsync cost is roughly constant regardless
	// of document size and dominates single-digit-millisecond updates, masking the per-subject
	// read-decode-rewrite cost this benchmark exists to show.
	@Benchmark
	public void addOneMoreEntryToTheSubject() throws Exception {
		service.addRemoveStatements(entryBatch(1), Set.of());
	}

	@TearDown(Level.Invocation)
	public void clean() throws Exception {
		try {
			index.close();
		} finally {
			try (var paths = Files.walk(workDir)) {
				for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
					Files.deleteIfExists(path);
				}
			}
		}
	}

	private Set<Statement> entryBatch(int count) {
		Set<Statement> batch = new LinkedHashSet<>(count);
		for (int i = 0; i < count; i++) {
			IRI predicate = VF.createIRI("urn:fts-benchmark:property:" + (nextProperty % 16));
			batch.add(VF.createStatement(SUBJECT, predicate, VF.createLiteral("value-" + nextProperty)));
			nextProperty++;
		}
		return batch;
	}

	public static void main(String[] args) throws RunnerException {
		Options opt = new OptionsBuilder()
				.include(FtsSubjectGrowthBenchmark.class.getSimpleName())
				.build();
		new Runner(opt).run();
	}
}
