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

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Comparator;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Measures the complete FTS pipeline -- RDF commit through {@link FtsSail}/coordinator delivery
 * to search visibility -- which neither {@link FtsSailBenchmark} (common layer only, fake
 * backend) nor {@link FtsBackendLifecycleBenchmark} (real backend only, no RDF/Sail/coordinator)
 * exercises together. {@code variant} is one combined parameter rather than independent
 * backend/deliveryMode axes because {@code fts:deliveryMode=sync} is Lucene-only: a cross
 * product would have an invalid cell.
 */
@State(Scope.Benchmark)
@Threads(1)
@Fork(1)
@Warmup(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class FtsEndToEndDeliveryBenchmark {
	private static final ValueFactory VF = SimpleValueFactory.getInstance();
	private static final IRI PREDICATE = VF.createIRI("urn:fts-e2e:title");
	private static final IRI GRAPH = VF.createIRI("urn:fts-e2e:graph");
	private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
	private static final Duration VISIBILITY_TIMEOUT = Duration.ofSeconds(10);

	@Param({ "lucene-sync", "lucene-async", "elastic-async" })
	public String variant;

	private Path workDir;
	private SailRepository repository;
	private SailRepositoryConnection connection;
	private FtsSearchBackend searchBackend;
	private LuceneFtsIndex luceneIndex;
	private HttpFtsSearchService httpService;
	private String endpoint;
	private String indexName;
	private final AtomicLong counter = new AtomicLong();

	@Setup(Level.Trial)
	public void setup() throws Exception {
		workDir = Files.createTempDirectory("fts-e2e-delivery-");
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
					"fts-e2e-delivery-" + UUID.randomUUID(), FtsFederatedServiceConfig.defaults(), Set.of());
		} else if (variant.equals("elastic-async")) {
			endpoint = System.getenv().getOrDefault("FTS_BENCHMARK_ENDPOINT", "http://localhost:9200")
					.replaceAll("/+$", "");
			indexName = "linkedfactory-fts-e2e-jmh-" + UUID.randomUUID();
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
					"fts-e2e-delivery-" + UUID.randomUUID(), FtsFederatedServiceConfig.defaults(), Set.of());
		} else {
			throw new IllegalArgumentException("Unsupported variant: " + variant);
		}
		sail.setBaseSail(new MemoryStore());
		repository = new SailRepository(sail);
		repository.init();
		connection = repository.getConnection();
	}

	@TearDown(Level.Trial)
	public void tearDown() throws Exception {
		try {
			if (connection != null) {
				connection.close();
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

	@Benchmark
	@BenchmarkMode(Mode.Throughput)
	public void indexingThroughput() {
		long n = counter.incrementAndGet();
		connection.begin();
		connection.add(VF.createIRI("urn:fts-e2e:throughput:" + n), PREDICATE,
				VF.createLiteral("the quick brown fox throughput-entry-" + n), GRAPH);
		connection.commit();
	}

	@Benchmark
	@BenchmarkMode(Mode.SampleTime)
	public void commitToVisibilityLatency() throws Exception {
		// The marker must be a fresh random token, not a fixed word + counter: both
		// LuceneFtsIndex's SimpleQueryParser and Elasticsearch's query_string default to OR
		// across terms, so a *repeated* shared word (even just across this method's own prior
		// invocations) would make every call match all earlier visibility documents too, instead
		// of waiting for only this commit to become visible. For the same reason, the wait below
		// looks for the expected IRI among the hits rather than requiring exactly one hit.
		long n = counter.incrementAndGet();
		String marker = UUID.randomUUID().toString();
		String expectedIri = "urn:fts-e2e:visibility:" + n;
		connection.begin();
		connection.add(VF.createIRI(expectedIri), PREDICATE, VF.createLiteral("the quick brown fox " + marker), GRAPH);
		connection.commit();

		FtsSearchRequest request = new FtsSearchRequest(marker, null, 5, null, false, null);
		long deadline = System.nanoTime() + VISIBILITY_TIMEOUT.toNanos();
		List<io.github.linkedfactory.core.rdf4j.fts.FtsSearchHit> hits;
		while (true) {
			hits = searchBackend.search(request);
			if (hits.stream().anyMatch(hit -> expectedIri.equals(hit.getIri()))) {
				return;
			}
			if (System.nanoTime() >= deadline) {
				throw new IllegalStateException(
						"Commit for " + expectedIri + " did not become searchable within " + VISIBILITY_TIMEOUT
								+ "; last search result for marker " + marker + ": " + hits);
			}
			Thread.sleep(1);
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
				.include(FtsEndToEndDeliveryBenchmark.class.getSimpleName())
				.build();
		new Runner(opt).run();
	}
}
