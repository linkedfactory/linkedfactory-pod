package io.github.linkedfactory.core.kvin.benchmark;

import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.KvinTuple;
import io.github.linkedfactory.core.kvin.benchmark.KvinThemeBenchmark.StoreType;
import io.github.linkedfactory.core.kvin.benchmark.KvinThemeBenchmark.Theme;
import net.enilink.commons.iterator.IExtendedIterator;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Checks that the partitioned store types of {@link KvinThemeBenchmark} return the same values
 * as LevelDB, whether the values are in the hot store, the archive, or both.
 */
public class KvinThemeBenchmarkTest {
	record Results(List<String> query, List<String> fetch) {
	}

	@Test
	public void partitionedStoresReturnTheValuesOfLevelDb() throws Exception {
		for (Theme theme : Theme.values()) {
			Results expected = results(StoreType.leveldb, theme);
			assertFalse(expected.fetch().isEmpty());
			for (StoreType store : List.of(StoreType.partitioned, StoreType.partitionedArchived,
					StoreType.partitionedMixed)) {
				Results actual = results(store, theme);
				assertEquals(store + " " + theme + " query", expected.query(), actual.query());
				assertEquals(store + " " + theme + " fetch", expected.fetch(), actual.fetch());
			}
		}
	}

	static Results results(StoreType store, Theme theme) throws Exception {
		KvinThemeBenchmark benchmark = new KvinThemeBenchmark();
		benchmark.store = store;
		benchmark.theme = theme;
		benchmark.setup();
		try {
			List<String> query = new ArrayList<>();
			try (TupleQueryResult result = benchmark.query.evaluate()) {
				result.forEach(bindings -> query.add(bindings.toString()));
			}
			// the query of the process theme has no order
			query.sort(null);
			List<KvinTuple> fetched = new ArrayList<>();
			try (IExtendedIterator<KvinTuple> tuples = benchmark.kvin.fetch(theme.sampleItem, null,
					Kvin.DEFAULT_CONTEXT, 0)) {
				tuples.forEachRemaining(fetched::add);
			}
			// the stores order the properties differently, but each series newest first
			fetched.sort(Comparator.comparing(tuple -> tuple.property.toString()));
			return new Results(query, fetched.stream().map(KvinTuple::toString).toList());
		} finally {
			benchmark.tearDown();
		}
	}
}
