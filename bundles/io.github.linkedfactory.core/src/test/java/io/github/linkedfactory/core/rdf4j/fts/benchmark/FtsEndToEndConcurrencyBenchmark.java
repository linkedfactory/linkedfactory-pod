package io.github.linkedfactory.core.rdf4j.fts.benchmark;

import io.github.linkedfactory.core.rdf4j.fts.DirectFtsIndexUpdateCoordinatorFactory;
import io.github.linkedfactory.core.rdf4j.fts.FtsFederatedServiceConfig;
import io.github.linkedfactory.core.rdf4j.fts.FtsSail;
import io.github.linkedfactory.core.rdf4j.fts.FtsSearchBackend;
import io.github.linkedfactory.core.rdf4j.fts.FtsSearchRequest;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsIndex;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsSearchBackend;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsSearchService;
import io.github.linkedfactory.core.rdf4j.fts.elastic.ElasticKeywordSearchBackend;
import io.github.linkedfactory.core.rdf4j.fts.elastic.HttpFtsSearchService;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Comparator;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Measures write throughput and search throughput *together*, against one real end-to-end
 * pipeline, answering "search latency under concurrent writes" / "concurrent indexing and
 * search" -- which {@link FtsEndToEndDeliveryBenchmark} (single writer, no concurrent readers)
 * does not cover. The {@code write} group commits new statements; the {@code search} group
 * repeatedly searches content seeded before measurement starts, so its results are stable and
 * not entangled with whether any individual concurrent write has become visible yet (that
 * specific question is what {@code commitToVisibilityLatency} already answers).
 */
@State(Scope.Benchmark)
@Fork(1)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
public class FtsEndToEndConcurrencyBenchmark {
	private static final ValueFactory VF = SimpleValueFactory.getInstance();
	private static final IRI PREDICATE = VF.createIRI("urn:fts-e2e-concurrency:title");
	private static final IRI GRAPH = VF.createIRI("urn:fts-e2e-concurrency:graph");
	private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
	private static final int SEED_COUNT = 200;
	private static final String SEED_MARKER = "concurrency-seed-marker";

	@Param({ "lucene-sync", "lucene-async", "elastic-async" })
	public String variant;

	Path workDir;
	SailRepository repository;
	FtsSearchBackend searchBackend;
	LuceneFtsIndex luceneIndex;
	HttpFtsSearchService httpService;
	String endpoint;
	String indexName;
	final AtomicLong writeCounter = new AtomicLong();

	@Setup(Level.Trial)
	public void setup() throws Exception {
		workDir = Files.createTempDirectory("fts-e2e-concurrency-");
		FtsSail sail;
		if (variant.equals("lucene-sync")) {
			luceneIndex = new LuceneFtsIndex(workDir.resolve("index"));
			LuceneFtsSearchService service = new LuceneFtsSearchService(luceneIndex);
			searchBackend = new LuceneFtsSearchBackend(luceneIndex);
			sail = new FtsSail(service, null, null, FtsFederatedServiceConfig.defaults(), Set.of(),
					new DirectFtsIndexUpdateCoordinatorFactory());
		} else if (variant.equals("lucene-async")) {
			luceneIndex = new LuceneFtsIndex(workDir.resolve("index"));
			LuceneFtsSearchService service = new LuceneFtsSearchService(luceneIndex);
			searchBackend = new LuceneFtsSearchBackend(luceneIndex);
			sail = new FtsSail(service, workDir.resolve("coordinator-outbox"),
					"fts-e2e-concurrency-" + UUID.randomUUID(), FtsFederatedServiceConfig.defaults(), Set.of());
		} else if (variant.equals("elastic-async")) {
			endpoint = System.getenv().getOrDefault("FTS_BENCHMARK_ENDPOINT", "http://localhost:9200")
					.replaceAll("/+$", "");
			indexName = "linkedfactory-fts-e2e-concurrency-jmh-" + UUID.randomUUID();
			request("PUT", "/" + indexName, """
					{
					  "mappings":{
					    "properties":{
					      "subject":{"type":"keyword"},
					      "predicate":{"type":"keyword"},
					      "value":{"type":"text"},
					      "sortValue":{"type":"keyword"}
					    }
					  }
					}
					""");
			httpService = new HttpFtsSearchService(endpoint, "/" + indexName + "/_bulk", true,
					workDir.resolve("http-service-outbox").toString());
			searchBackend = new ElasticKeywordSearchBackend(endpoint, "/" + indexName + "/_search", true, 100);
			sail = new FtsSail(httpService, workDir.resolve("coordinator-outbox"),
					"fts-e2e-concurrency-" + UUID.randomUUID(), FtsFederatedServiceConfig.defaults(), Set.of());
		} else {
			throw new IllegalArgumentException("Unsupported variant: " + variant);
		}
		sail.setBaseSail(new MemoryStore());
		repository = new SailRepository(sail);
		repository.init();

		try (SailRepositoryConnection seedConnection = repository.getConnection()) {
			for (int i = 0; i < SEED_COUNT; i++) {
				seedConnection.begin();
				seedConnection.add(VF.createIRI("urn:fts-e2e-concurrency:seed:" + i), PREDICATE,
						VF.createLiteral("the quick brown fox " + SEED_MARKER), GRAPH);
				seedConnection.commit();
			}
		}
		awaitSeedVisible();
	}

	private void awaitSeedVisible() throws Exception {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
		while (System.nanoTime() < deadline) {
			if (searchBackend.search(new FtsSearchRequest(SEED_MARKER, null, SEED_COUNT + 1, null, false, null))
					.size() == SEED_COUNT) {
				return;
			}
			Thread.sleep(10);
		}
		throw new IllegalStateException("Seed content for variant " + variant + " did not become fully searchable");
	}

	@TearDown(Level.Trial)
	public void tearDown() throws Exception {
		try {
			int seedHits = searchBackend
					.search(new FtsSearchRequest(SEED_MARKER, null, SEED_COUNT + 1, null, false, null)).size();
			if (seedHits != SEED_COUNT) {
				throw new IllegalStateException("Expected " + SEED_COUNT + " seed hits for variant " + variant
						+ " after the concurrent read/write trial, found " + seedHits);
			}
		} finally {
			try {
				if (repository != null) {
					repository.shutDown();
				}
			} finally {
				try {
					if (searchBackend != null) {
						searchBackend.close();
					}
				} finally {
					try {
						if (luceneIndex != null) {
							luceneIndex.close();
						}
					} finally {
						try {
							if (indexName != null) {
								request("DELETE", "/" + indexName, "");
							}
						} finally {
							try (var paths = Files.walk(workDir)) {
								for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
									Files.deleteIfExists(path);
								}
							}
						}
					}
				}
			}
		}
	}

	@State(Scope.Thread)
	public static class WriterConnection {
		SailRepositoryConnection connection;

		@Setup(Level.Trial)
		public void open(FtsEndToEndConcurrencyBenchmark benchmark) {
			connection = benchmark.repository.getConnection();
		}

		@TearDown(Level.Trial)
		public void close() {
			connection.close();
		}
	}

	@Benchmark
	@Group("mixed")
	@GroupThreads(2)
	public void write(WriterConnection writer) {
		// Must share no word with SEED_MARKER ("concurrency", "seed", "marker"): both
		// LuceneFtsIndex's SimpleQueryParser and Elasticsearch's query_string default to OR
		// across terms, so a shared word would inflate search()'s seed-hit count with these
		// concurrently-written documents instead of only counting the seeded ones.
		long n = writeCounter.incrementAndGet();
		writer.connection.begin();
		writer.connection.add(VF.createIRI("urn:fts-e2e-concurrency:write:" + n), PREDICATE,
				VF.createLiteral("the quick brown fox concurrent-write-entry-" + n), GRAPH);
		writer.connection.commit();
	}

	@Benchmark
	@Group("mixed")
	@GroupThreads(2)
	public void search() throws Exception {
		int hits = searchBackend.search(new FtsSearchRequest(SEED_MARKER, null, SEED_COUNT + 1, null, false, null))
				.size();
		if (hits == 0) {
			throw new IllegalStateException("Expected seeded content to remain searchable during concurrent writes");
		}
	}

	private String request(String method, String path, String body) throws IOException, InterruptedException {
		HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(endpoint + path))
				.timeout(Duration.ofSeconds(60));
		if (!body.isEmpty()) {
			builder.header("Content-Type", "application/json");
		}
		builder.method(method, body.isEmpty() ? HttpRequest.BodyPublishers.noBody()
				: HttpRequest.BodyPublishers.ofString(body));
		HttpResponse<String> response = HTTP.send(builder.build(), HttpResponse.BodyHandlers.ofString());
		if (response.statusCode() >= 300) {
			throw new IOException("Elasticsearch HTTP " + response.statusCode() + " " + path + ": " + response.body());
		}
		return response.body();
	}

	public static void main(String[] args) throws RunnerException {
		Options opt = new OptionsBuilder()
				.include(FtsEndToEndConcurrencyBenchmark.class.getSimpleName())
				.build();
		new Runner(opt).run();
	}
}
