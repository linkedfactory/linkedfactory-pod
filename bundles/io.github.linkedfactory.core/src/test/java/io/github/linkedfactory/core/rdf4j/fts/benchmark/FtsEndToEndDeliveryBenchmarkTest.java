package io.github.linkedfactory.core.rdf4j.fts.benchmark;

import org.junit.Assume;
import org.junit.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Checks that {@link FtsEndToEndDeliveryBenchmark}'s setup, both benchmark methods, and teardown
 * run cleanly at a small scale for each variant, so a broken benchmark is caught by {@code mvn
 * test} without needing a full JMH run. {@code elastic-async} is skipped unless the same
 * endpoint the benchmark itself would use (the {@code FTS_BENCHMARK_ENDPOINT} env var, default
 * {@code http://localhost:9200}) actually responds -- same spirit as
 * {@code ElasticKeywordSearchBackendIntegrationTest}'s opt-in gate, but checked by reachability
 * rather than by a separate env var, since the benchmark always defaults to localhost:9200
 * regardless of whether one is set.
 */
public class FtsEndToEndDeliveryBenchmarkTest {
	@Test
	public void luceneSyncRunsBothBenchmarkMethodsCleanly() throws Exception {
		runSmallScale("lucene-sync");
	}

	@Test
	public void luceneAsyncRunsBothBenchmarkMethodsCleanly() throws Exception {
		runSmallScale("lucene-async");
	}

	@Test
	public void elasticAsyncRunsBothBenchmarkMethodsCleanly() throws Exception {
		Assume.assumeTrue("No reachable Elasticsearch endpoint for this opt-in benchmark smoke test",
				elasticsearchIsReachable());
		runSmallScale("elastic-async");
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

	private void runSmallScale(String variant) throws Exception {
		FtsEndToEndDeliveryBenchmark benchmark = new FtsEndToEndDeliveryBenchmark();
		benchmark.variant = variant;
		benchmark.setup();
		try {
			for (int i = 0; i < 3; i++) {
				benchmark.indexingThroughput();
			}
			for (int i = 0; i < 2; i++) {
				benchmark.commitToVisibilityLatency();
			}
		} finally {
			benchmark.tearDown();
		}
	}
}
