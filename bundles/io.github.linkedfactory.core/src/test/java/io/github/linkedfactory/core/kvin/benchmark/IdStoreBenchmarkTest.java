package io.github.linkedfactory.core.kvin.benchmark;

import io.github.linkedfactory.core.kvin.benchmark.IdStoreBenchmark.CreateHeavy;
import io.github.linkedfactory.core.kvin.benchmark.IdStoreBenchmark.Prepared;
import io.github.linkedfactory.core.kvin.benchmark.IdStoreBenchmark.StoreType;
import io.github.linkedfactory.core.kvin.benchmark.IdStoreBenchmark.ThreadRandom;
import io.github.linkedfactory.core.kvin.ids.IdKind;
import io.github.linkedfactory.core.kvin.ids.IdStore;
import net.enilink.komma.core.URI;
import org.junit.Test;

import java.util.HashSet;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * Checks that one flush of the create-heavy benchmarks of {@link IdStoreBenchmark} resolves
 * distinct known URIs, creates the new IDs, and persists them, for each store type.
 */
public class IdStoreBenchmarkTest {
	@Test
	public void createAndFlushResolvesKnownAndCreatesNewIds() throws Exception {
		for (StoreType storeType : StoreType.values()) {
			Prepared prepared = new Prepared();
			prepared.store = storeType;
			prepared.create();
			try {
				CreateHeavy state = new CreateHeavy();
				state.newPerFlush = 10;
				state.open(prepared);
				ThreadRandom random = new ThreadRandom();
				random.seed(state);
				Map<URI, Long> result;
				try {
					result = state.createAndFlush(random.random);
				} finally {
					state.close();
				}

				String message = storeType.toString();
				assertEquals(message, IdStoreBenchmark.KNOWN_PER_FLUSH + state.newPerFlush, result.size());
				assertEquals(message, result.size(), new HashSet<>(result.values()).size());
				int created = 0;
				for (Map.Entry<URI, Long> entry : result.entrySet()) {
					assertNotNull(message + " " + entry.getKey(), entry.getValue());
					if (entry.getValue() > IdStoreBenchmark.IDS) {
						created++;
					}
				}
				assertEquals(message, state.newPerFlush, created);

				IdStore reopened = storeType.open(prepared.dir);
				try {
					for (Map.Entry<URI, Long> entry : result.entrySet()) {
						assertEquals(message + " " + entry.getKey(), (long) entry.getValue(),
								reopened.getId(entry.getKey(), IdKind.ITEM, false));
					}
				} finally {
					IdStoreBenchmark.close(reopened);
				}
			} finally {
				prepared.delete();
			}
		}
	}
}
