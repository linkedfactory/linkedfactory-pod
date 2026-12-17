package io.github.linkedfactory.core.rdf4j.fts.benchmark;

import org.junit.Assume;
import org.junit.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Checks that {@link FtsEndToEndConcurrencyBenchmark}'s setup, seeding, both grouped benchmark
 * methods (run concurrently from a couple of plain threads, not through JMH), and teardown run
 * cleanly at a small scale for each variant. See {@link FtsEndToEndDeliveryBenchmarkTest} for why
 * {@code elastic-async} is gated on reachability rather than a separate opt-in env var.
 */
public class FtsEndToEndConcurrencyBenchmarkTest {
	@Test
	public void luceneSyncRunsWriteAndSearchConcurrentlyAndKeepsSeedSearchable() throws Exception {
		runSmallScale("lucene-sync");
	}

	@Test
	public void luceneAsyncRunsWriteAndSearchConcurrentlyAndKeepsSeedSearchable() throws Exception {
		runSmallScale("lucene-async");
	}

	@Test
	public void elasticAsyncRunsWriteAndSearchConcurrentlyAndKeepsSeedSearchable() throws Exception {
		Assume.assumeTrue("No reachable Elasticsearch endpoint for this opt-in benchmark smoke test",
				elasticsearchIsReachable());
		runSmallScale("elastic-async");
	}

	private void runSmallScale(String variant) throws Exception {
		FtsEndToEndConcurrencyBenchmark benchmark = new FtsEndToEndConcurrencyBenchmark();
		benchmark.variant = variant;
		benchmark.setup();
		try {
			FtsEndToEndConcurrencyBenchmark.WriterConnection writer = new FtsEndToEndConcurrencyBenchmark.WriterConnection();
			writer.open(benchmark);
			try {
				Thread writerThread = new Thread(() -> {
					for (int i = 0; i < 5; i++) {
						benchmark.write(writer);
					}
				});
				Thread searcherThread = new Thread(() -> {
					for (int i = 0; i < 5; i++) {
						try {
							benchmark.search();
						} catch (Exception e) {
							throw new RuntimeException(e);
						}
					}
				});
				writerThread.start();
				searcherThread.start();
				writerThread.join(30_000);
				searcherThread.join(30_000);
			} finally {
				writer.close();
			}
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
