package io.github.linkedfactory.core.kvin.benchmark;

import io.github.linkedfactory.core.kvin.benchmark.KvinThemeBenchmark.Theme;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertTrue;

/**
 * Runs the benchmark without JMH, with hot stores small enough to be archived several times.
 */
public class KvinSustainedIngestionBenchmarkTest {
	@Test
	public void writesWhileArchivingAndReadsBackTheValues() throws Exception {
		for (Theme theme : Theme.values()) {
			KvinSustainedIngestionBenchmark benchmark = new KvinSustainedIngestionBenchmark();
			benchmark.theme = theme;
			benchmark.maxHotStoreSize = 32 * 1024;
			benchmark.setup();
			try {
				List<KvinSustainedIngestionBenchmark.Source> sources = List.of(
						new KvinSustainedIngestionBenchmark.Source(), new KvinSustainedIngestionBenchmark.Source());
				for (int i = 0; i < sources.size(); i++) {
					sources.get(i).init(benchmark, i);
				}
				long deadline = System.currentTimeMillis() + 60_000;
				int puts = 0;
				// at least two archivals, so that writes go on while values are archived
				while (benchmark.archivalsStarted() < 2 || puts < 10) {
					assertTrue(theme + ": too few archivals", System.currentTimeMillis() < deadline);
					for (KvinSustainedIngestionBenchmark.Source source : sources) {
						source.nextBatch();
						benchmark.put(source);
					}
					puts++;
				}
			} finally {
				// reads back values of the first and the last put of each source
				benchmark.tearDown();
			}
		}
	}
}
