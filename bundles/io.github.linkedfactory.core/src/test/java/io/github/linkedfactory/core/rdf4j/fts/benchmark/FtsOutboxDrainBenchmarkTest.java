package io.github.linkedfactory.core.rdf4j.fts.benchmark;

import org.junit.Assume;
import org.junit.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Checks that {@link FtsOutboxDrainBenchmark}'s setup, burst-then-drain method, and teardown run
 * cleanly at a small scale for each backend, so a broken benchmark is caught by {@code mvn test}
 * without needing a full JMH run.
 */
public class FtsOutboxDrainBenchmarkTest {
	@Test
	public void luceneBurstDrainsBackToZeroAtSmallScale() throws Exception {
		runSmallScale("lucene");
	}

	@Test
	public void elasticBurstDrainsBackToZeroAtSmallScale() throws Exception {
		Assume.assumeTrue("No reachable Elasticsearch endpoint for this opt-in benchmark smoke test",
				elasticsearchIsReachable());
		runSmallScale("elastic");
	}

	private void runSmallScale(String backend) throws Exception {
		FtsOutboxDrainBenchmark benchmark = new FtsOutboxDrainBenchmark();
		benchmark.backend = backend;
		benchmark.setup();
		try {
			benchmark.burstThenDrain(5);
		} finally {
			benchmark.tearDown();
		}
	}

	private static boolean elasticsearchIsReachable() {
		String endpoint = System.getenv().getOrDefault("FTS_BENCHMARK_ENDPOINT", "http://localhost:9200")
				.replaceAll("/+$", "");
		try {
			HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
			HttpRequest request = HttpRequest.newBuilder(URI.create(endpoint)).timeout(Duration.ofSeconds(2)).build();
			HttpResponse<Void> response = client.send(request, HttpResponse.BodyHandlers.discarding());
			return response.statusCode() < 500;
		} catch (Exception e) {
			return false;
		}
	}
}
