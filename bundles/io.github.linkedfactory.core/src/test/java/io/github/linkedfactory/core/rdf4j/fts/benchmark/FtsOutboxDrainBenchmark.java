package io.github.linkedfactory.core.rdf4j.fts.benchmark;

import io.github.linkedfactory.core.rdf4j.fts.FtsFederatedServiceConfig;
import io.github.linkedfactory.core.rdf4j.fts.FtsOutboxStatus;
import io.github.linkedfactory.core.rdf4j.fts.FtsSail;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsIndex;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsSearchService;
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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Measures WAL backlog growth and drain rate under a bursty single-writer load: commits
 * {@link #BURST_SIZE} small statements as fast as one thread can, then polls
 * {@link FtsSail#getOutboxStatus()} until the backlog drains to zero. Synchronous delivery keeps
 * no backlog at all (there is nothing to poll), so this is async-only; the doc page states that
 * explicitly rather than this benchmark reporting a trivial zero for it. The WAL/outbox
 * mechanism ({@link io.github.linkedfactory.core.rdf4j.fts.FileFtsIndexUpdateCoordinator}) is
 * shared, backend-agnostic common-layer code,
 * so both backends exercise the same polling logic.
 */
@State(Scope.Benchmark)
@Threads(1)
@Fork(1)
@Warmup(iterations = 1)
@Measurement(iterations = 3)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class FtsOutboxDrainBenchmark {
	// Elasticsearch delivery applies one record at a time (see FileFtsIndexUpdateCoordinator#drain;
	// only Lucene batches waiting records), so its burst drains far slower than it is written;
	// kept small enough that a run still finishes in a reasonable time on a real backend.
	private static final int BURST_SIZE = 500;
	private static final ValueFactory VF = SimpleValueFactory.getInstance();
	private static final IRI PREDICATE = VF.createIRI("urn:fts-e2e-drain:title");
	private static final IRI GRAPH = VF.createIRI("urn:fts-e2e-drain:graph");
	private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

	@Param({ "lucene", "elastic" })
	public String backend;

	private Path workDir;
	private SailRepository repository;
	private SailRepositoryConnection connection;
	private LuceneFtsIndex luceneIndex;
	private HttpFtsSearchService httpService;
	private String endpoint;
	private String indexName;
	private FtsSail sail;

	@Setup(Level.Invocation)
	public void setup() throws Exception {
		workDir = Files.createTempDirectory("fts-outbox-drain-");
		if (backend.equals("lucene")) {
			luceneIndex = new LuceneFtsIndex(workDir.resolve("index"));
			LuceneFtsSearchService service = new LuceneFtsSearchService(luceneIndex);
			sail = new FtsSail(service, workDir.resolve("coordinator-outbox"),
					"fts-outbox-drain-" + UUID.randomUUID(), FtsFederatedServiceConfig.defaults(), Set.of());
		} else if (backend.equals("elastic")) {
			endpoint = System.getenv().getOrDefault("FTS_BENCHMARK_ENDPOINT", "http://localhost:9200")
					.replaceAll("/+$", "");
			indexName = "linkedfactory-fts-drain-jmh-" + UUID.randomUUID();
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
			sail = new FtsSail(httpService, workDir.resolve("coordinator-outbox"),
					"fts-outbox-drain-" + UUID.randomUUID(), FtsFederatedServiceConfig.defaults(), Set.of());
		} else {
			throw new IllegalArgumentException("Unsupported backend: " + backend);
		}
		sail.setBaseSail(new MemoryStore());
		repository = new SailRepository(sail);
		repository.init();
		connection = repository.getConnection();
	}

	@TearDown(Level.Invocation)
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

	@Benchmark
	public void burstThenDrain() throws Exception {
		burstThenDrain(BURST_SIZE);
	}

	/** Package-private so {@code FtsOutboxDrainBenchmarkTest} can exercise this at a small scale. */
	void burstThenDrain(int burstSize) throws Exception {
		long burstStart = System.nanoTime();
		for (int i = 0; i < burstSize; i++) {
			connection.begin();
			connection.add(VF.createIRI("urn:fts-e2e-drain:item:" + i), PREDICATE,
					VF.createLiteral("the quick brown fox drain-item-" + i), GRAPH);
			connection.commit();
		}
		long burstEnd = System.nanoTime();

		int peakBacklog = 0;
		long drainDeadline = burstEnd + TimeUnit.SECONDS.toNanos(180);
		FtsOutboxStatus status;
		do {
			status = sail.getOutboxStatus();
			peakBacklog = Math.max(peakBacklog, status.recordCount());
			if (status.recordCount() == 0) {
				break;
			}
			if (System.nanoTime() >= drainDeadline) {
				throw new IllegalStateException(
						"Outbox for backend " + backend + " did not drain within 60s; last status: " + status);
			}
			Thread.sleep(5);
		} while (true);
		long drainEnd = System.nanoTime();

		double burstMillis = (burstEnd - burstStart) / 1_000_000.0;
		double drainMillis = (drainEnd - burstEnd) / 1_000_000.0;
		System.out.printf(
				"[FtsOutboxDrainBenchmark] backend=%s burst=%d records in %.1f ms (%.0f records/s), "
						+ "peakBacklog=%d, drained in %.1f ms (%.0f records/s), deliveryFailureCount=%d%n",
				backend, burstSize, burstMillis, burstSize / (burstMillis / 1000.0), peakBacklog,
				drainMillis, peakBacklog / Math.max(drainMillis / 1000.0, 0.001), status.deliveryFailureCount());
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
				.include(FtsOutboxDrainBenchmark.class.getSimpleName())
				.build();
		new Runner(opt).run();
	}
}
