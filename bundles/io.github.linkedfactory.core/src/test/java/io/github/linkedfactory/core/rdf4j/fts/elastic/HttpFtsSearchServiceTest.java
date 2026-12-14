package io.github.linkedfactory.core.rdf4j.fts.elastic;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.linkedfactory.core.rdf4j.fts.FtsIndexOperation;
import io.github.linkedfactory.core.rdf4j.fts.FtsIndexUpdate;
import io.github.linkedfactory.core.rdf4j.fts.FtsIndexUpdateException;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

public class HttpFtsSearchServiceTest {
	private static final String DELETE_SUCCESS_RESPONSE =
			"{\"timed_out\":false,\"total\":1,\"deleted\":1,\"version_conflicts\":0,\"failures\":[]}";
	private static final String SHARDS = "\"_shards\":{\"total\":1,\"successful\":1,\"failed\":0}";

	private final ObjectMapper mapper = new ObjectMapper();
	private final SimpleValueFactory vf = SimpleValueFactory.getInstance();
	private HttpServer server;
	private AtomicReference<String> body;
	private List<String> bodies;
	private AtomicInteger requests;
	private volatile int responseCode = 200;
	private volatile String responseBody;
	private volatile BulkResponseFactory bulkResponseFactory;
	private volatile String deleteResponse = DELETE_SUCCESS_RESPONSE;
	private volatile String refreshResponse = "{" + SHARDS + "}";
	private volatile String countResponse = "{\"count\":0," + SHARDS + "}";
	private AtomicReference<String> deleteBody;
	private AtomicReference<String> deleteQuery;
	private List<String> paths;
	private ExecutorService serverExecutor;
	private Path testDirectory;
	private volatile CountDownLatch requestEntered;
	private volatile CountDownLatch releaseRequest;
	private AtomicInteger activeRequests;
	private AtomicInteger maxActiveRequests;
	private volatile List<String> countReplies = List.of();
	private AtomicInteger countRequests = new AtomicInteger();
	private volatile CountDownLatch requestFinished;
	private volatile CountDownLatch twoRequestsEntered;
	private volatile String deleteSubmission = "{\"task\":\"node:1\"}";
	private volatile int deleteStatus = 200;
	private volatile String deleteOpaqueId;
	private volatile boolean taskDiscoveryMatchesSubmission;
	private volatile String taskReply;
	private volatile int taskStatus = 200;
	private volatile int taskListingStatus = 200;
	private volatile List<Integer> taskStatuses = List.of();
	private volatile String taskRetryAfter;
	private List<Long> taskRequestTimes = Collections.synchronizedList(new ArrayList<>());
	private volatile String taskListing = "{\"tasks\":[]}";
	private AtomicInteger taskRequests = new AtomicInteger();
	private AtomicReference<String> opaqueId = new AtomicReference<>();
	private volatile boolean captureBodies = true;
	private AtomicLong receivedLines = new AtomicLong();
	private AtomicInteger maxBodyBytes = new AtomicInteger();
	private volatile long taskDelayMillis;

	@Before
	public void setUp() throws IOException {
		Path target = Path.of("target");
		Files.createDirectories(target);
		testDirectory = Files.createTempDirectory(target, "fts-http-test-");
		body = new AtomicReference<>();
		bodies = Collections.synchronizedList(new ArrayList<>());
		paths = Collections.synchronizedList(new ArrayList<>());
		deleteBody = new AtomicReference<>();
		deleteQuery = new AtomicReference<>();
		activeRequests = new AtomicInteger();
		maxActiveRequests = new AtomicInteger();
		requests = new AtomicInteger(0);
		server = HttpServer.create(new InetSocketAddress(0), 0);
		server.createContext("/_bulk", this::handleRequest);
		server.createContext("/_delete_by_query", this::handleRequest);
		server.createContext("/_refresh", this::handleRequest);
		server.createContext("/_count", this::handleRequest);
		server.createContext("/_tasks", this::handleTaskRequest);
		server.createContext("/test-index/", this::handleRequest);
		serverExecutor = Executors.newFixedThreadPool(4);
		server.setExecutor(serverExecutor);
		server.start();
	}

	@After
	public void tearDown() throws IOException {
		if (releaseRequest != null) {
			releaseRequest.countDown();
		}
		if (server != null) {
			server.stop(0);
		}
		serverExecutor.shutdownNow();
		try (var files = Files.walk(testDirectory)) {
			for (Path path : files.sorted(java.util.Comparator.reverseOrder()).toList()) {
				Files.deleteIfExists(path);
			}
		}
	}

	@Test
	public void commitSendsBatchedPayload() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		Statement added = vf.createStatement(
				vf.createIRI("urn:sensor1"),
				vf.createIRI("urn:label"),
				vf.createLiteral("Battery Sensor"));
		Statement removed = vf.createStatement(
				vf.createIRI("urn:sensor1"),
				vf.createIRI("urn:label"),
				vf.createLiteral("Battery Sensor"));

		service.begin();
		service.addRemoveStatements(Set.of(added), Set.of(removed));
		service.commit();
		service.shutdown();

		assertEquals(1, requests.get());
		String[] lines = body.get().strip().split("\\n");
		assertEquals(3, lines.length);

		JsonNode indexAction = mapper.readTree(lines[0]);
		JsonNode indexPayload = mapper.readTree(lines[1]);
		JsonNode deleteAction = mapper.readTree(lines[2]);

		String docId = indexAction.path("index").path("_id").asText();
		assertFalse(docId.isBlank());
		assertEquals(docId, deleteAction.path("delete").path("_id").asText());
		assertEquals("urn:sensor1", indexPayload.path("subject").asText());
		assertEquals("urn:label", indexPayload.path("predicate").asText());
		assertEquals("Battery Sensor", indexPayload.path("value").asText());
	}

	@Test
	public void elasticStrategyAppliesCommonLogicalUpdate() throws Exception {
		Path scratchDirectory = newOutbox();
		ElasticHttpFtsIndexUpdateStrategy strategy =
				new ElasticHttpFtsIndexUpdateStrategy(endpoint(), "/_bulk", true,
						scratchDirectory.toString(), HttpFtsSearchService.DEFAULT_REQUEST_TIMEOUT_MILLIS);
		Statement statement = vf.createStatement(vf.createIRI("urn:s"), vf.createIRI("urn:p"),
				vf.createLiteral("value"), vf.createIRI("urn:context"));

		strategy.apply(new FtsIndexUpdate("transaction-1", 1,
				List.of(new FtsIndexOperation.Statements(Set.of(statement), Set.of()))));
		strategy.close();

		assertEquals(1, requests.get());
		assertTrue(body.get().contains("urn:s"));
		assertEquals(0, pendingCount(scratchDirectory));
		try (var files = Files.list(scratchDirectory)) {
			assertFalse(files.anyMatch(path -> path.toString().endsWith(".progress")
					|| path.toString().endsWith(".uncertain")));
		}
	}

	@Test
	public void applyingCommittedUpdateDoesNotTouchPreparedWalRecord() throws Exception {
		Path outboxDir = newOutbox();
		Path prepared = outboxDir.resolve("transaction-1.prepared");
		Files.writeString(prepared, "existing WAL record");
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		Statement statement = vf.createStatement(vf.createIRI("urn:s"), vf.createIRI("urn:p"),
				vf.createLiteral("value"));
		try {
			service.apply(new FtsIndexUpdate("transaction-1", 1,
					List.of(new FtsIndexOperation.Statements(Set.of(statement), Set.of()))));
			assertEquals("existing WAL record", Files.readString(prepared));
			assertEquals(1, requests.get());
			assertEquals(0, pendingCount(outboxDir));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void applyRetainsProgressWhenLaterOperationHasUncertainOutcome() throws Exception {
		Path outboxDir = newOutbox();
		deleteStatus = 503;
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		Statement statement = vf.createStatement(vf.createIRI("urn:s"), vf.createIRI("urn:p"),
				vf.createLiteral("before-clear"));
		try {
			try {
				service.apply(new FtsIndexUpdate("uncertain-apply", 1, List.of(
						new FtsIndexOperation.Statements(Set.of(statement), Set.of()),
						new FtsIndexOperation.ClearContexts(List.of(vf.createIRI("urn:ctx"))))));
				fail("Expected uncertain delete request to block apply");
			} catch (FtsIndexUpdateException expected) {
				assertTrue(expected.getCause().getMessage().contains("FTS outbox blocked"));
			}
			assertEquals(1, pendingCount(outboxDir));
			assertTrue(Files.exists(progressMarker(outboxDir)));
			assertTrue(Files.exists(marker(outboxDir)));
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void applySerializesWithCommitOnSharedOutbox() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		requestEntered = new CountDownLatch(1);
		twoRequestsEntered = new CountDownLatch(2);
		releaseRequest = new CountDownLatch(1);
		ExecutorService commits = Executors.newFixedThreadPool(2);
		Statement applied = vf.createStatement(vf.createIRI("urn:s"), vf.createIRI("urn:p"),
				vf.createLiteral("apply-first"));
		try {
			Future<?> apply = commits.submit(() -> {
				try {
					service.apply(new FtsIndexUpdate("apply-first", 1,
							List.of(new FtsIndexOperation.Statements(Set.of(applied), Set.of()))));
				} catch (Exception error) {
					throw new RuntimeException(error);
				}
			});
			assertTrue(requestEntered.await(5, TimeUnit.SECONDS));
			Future<?> commit = commits.submit(() -> commitStatement(service, "commit-second"));
			assertFalse(twoRequestsEntered.await(250, TimeUnit.MILLISECONDS));
			assertFalse(commit.isDone());
			releaseRequest.countDown();
			apply.get(5, TimeUnit.SECONDS);
			commit.get(5, TimeUnit.SECONDS);
			assertEquals(2, requests.get());
			assertEquals(1, maxActiveRequests.get());
			assertTrue(bodies.get(0).contains("apply-first"));
			assertTrue(bodies.get(1).contains("commit-second"));
			assertEquals(0, pendingCount(outboxDir));
			try (var files = Files.list(outboxDir)) {
				assertFalse(files.anyMatch(path -> path.toString().endsWith(".progress")
						|| path.toString().endsWith(".uncertain")));
			}
		} finally {
			releaseRequest.countDown();
			commits.shutdownNow();
			service.shutdown();
		}
	}

	@Test
	public void applySerializesWithRecoveryOnSharedOutbox() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		requestEntered = new CountDownLatch(1);
		releaseRequest = new CountDownLatch(1);
		ExecutorService operations = Executors.newFixedThreadPool(2);
		Statement applied = vf.createStatement(vf.createIRI("urn:s"), vf.createIRI("urn:p"),
				vf.createLiteral("apply-before-recovery"));
		try {
			Future<?> apply = operations.submit(() -> {
				try {
					service.apply(new FtsIndexUpdate("apply-before-recovery", 1,
							List.of(new FtsIndexOperation.Statements(Set.of(applied), Set.of()))));
				} catch (Exception error) {
					throw new RuntimeException(error);
				}
			});
			assertTrue(requestEntered.await(5, TimeUnit.SECONDS));
			CountDownLatch recoveryStarted = new CountDownLatch(1);
			Future<?> recovery = operations.submit(() -> {
				recoveryStarted.countDown();
				service.recoverCommittedTransactions(Set.of());
				return null;
			});
			assertTrue(recoveryStarted.await(5, TimeUnit.SECONDS));
			Thread.sleep(100);
			assertFalse(recovery.isDone());
			releaseRequest.countDown();
			apply.get(5, TimeUnit.SECONDS);
			recovery.get(5, TimeUnit.SECONDS);
			assertEquals(1, requests.get());
			assertEquals(0, pendingCount(outboxDir));
		} finally {
			releaseRequest.countDown();
			operations.shutdownNow();
			service.shutdown();
		}
	}

	@Test
	public void preparedPayloadIsNotSentUntilCommittedTransactionRecovery() throws Exception {
		Path outboxDir = newOutbox();
		String transactionId = "transaction-1";
		HttpFtsSearchService interruptedService =
				new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		interruptedService.begin();
		interruptedService.addRemoveStatements(Set.of(vf.createStatement(
				vf.createIRI("urn:s"),
				vf.createIRI("urn:p"),
				vf.createLiteral("x"))), Set.of());
		interruptedService.prepareCommit(transactionId);

		assertTrue(Files.exists(outboxDir.resolve(transactionId + ".prepared")));
		assertEquals(0, pendingCount(outboxDir));
		assertEquals(0, requests.get());

		HttpFtsSearchService recoveredService =
				new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		recoveredService.recoverCommittedTransactions(Set.of(transactionId));
		interruptedService.shutdown();
		recoveredService.shutdown();

		assertEquals(1, requests.get());
		assertEquals(0, pendingCount(outboxDir));
		assertFalse(Files.exists(outboxDir.resolve(transactionId + ".prepared")));
	}

	@Test
	public void uncertainRdfCommitPreservesPreparedPayloadForMarkerBasedRecovery() throws Exception {
		Path outboxDir = newOutbox();
		String transactionId = "uncertain-transaction";
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		service.begin();
		addStatement(service, "recover-me");
		service.prepareCommit(transactionId);

		service.preservePreparedTransaction(transactionId);
		service.rollback();

		assertTrue(Files.exists(outboxDir.resolve(transactionId + ".prepared")));
		HttpFtsSearchService recovered =
				new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		recovered.recoverCommittedTransactions(Set.of(transactionId));
		recovered.shutdown();
		service.shutdown();

		assertEquals(1, requests.get());
		assertFalse(Files.exists(outboxDir.resolve(transactionId + ".prepared")));
	}

	@Test
	public void commitActivatesPreparedPayload() throws Exception {
		Path outboxDir = newOutbox();
		String transactionId = "transaction-commit";
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		service.begin();
		service.addRemoveStatements(Set.of(vf.createStatement(
				vf.createIRI("urn:s"),
				vf.createIRI("urn:p"),
				vf.createLiteral("x"))), Set.of());
		service.prepareCommit(transactionId);
		service.commit(transactionId);
		service.shutdown();

		assertEquals(1, requests.get());
		assertEquals(0, pendingCount(outboxDir));
		assertFalse(Files.exists(outboxDir.resolve(transactionId + ".prepared")));
	}

	@Test
	public void rollbackRemovesPreparedPayload() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		service.begin();
		service.addRemoveStatements(Set.of(vf.createStatement(
				vf.createIRI("urn:s"),
				vf.createIRI("urn:p"),
				vf.createLiteral("x"))), Set.of());
		service.prepareCommit("transaction-rollback");
		assertTrue(Files.exists(outboxDir.resolve("transaction-rollback.prepared")));

		service.rollback();
		service.shutdown();

		assertEquals(0, requests.get());
		try (var files = Files.list(outboxDir)) {
			assertFalse(files.findAny().isPresent());
		}
	}

	@Test
	public void recoveryDiscardsPreparedPayloadsWithoutCommittedRdfMarkers() throws Exception {
		Path outboxDir = newOutbox();
		Path prepared = outboxDir.resolve("rolled-back-transaction.prepared");
		Files.writeString(prepared, "{\"op\":\"clear\"}\n");
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		service.recoverCommittedTransactions(Set.of());
		service.shutdown();

		assertFalse(Files.exists(prepared));
		assertEquals(0, requests.get());
	}

	@Test
	public void commitCoalescesStatementBatchesForSameDocument() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		Statement first = vf.createStatement(
				vf.createIRI("urn:sensor1"),
				vf.createIRI("urn:label"),
				vf.createLiteral("Battery Sensor"));

		service.begin();
		service.addRemoveStatements(Set.of(first), Set.of());
		service.addRemoveStatements(Set.of(first), Set.of());
		service.commit();
		service.shutdown();

		assertEquals(1, requests.get());
		String[] lines = body.get().strip().split("\\n");
		assertEquals(2, lines.length);
		assertEquals(
				mapper.readTree(lines[0]).path("index").path("_id").asText(),
				mapper.readTree(lines[0]).path("index").path("_id").asText());
	}

	@Test
	public void rollbackSkipsRequest() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		service.begin();
		service.addRemoveStatements(Set.of(vf.createStatement(
				vf.createIRI("urn:s"),
				vf.createIRI("urn:p"),
				vf.createLiteral("x"))), Set.of());
		service.rollback();
		service.commit();
		service.shutdown();

		assertEquals(0, requests.get());
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void shutdownDiscardsUncommittedPayload() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		service.begin();
		service.addRemoveStatements(Set.of(vf.createStatement(
				vf.createIRI("urn:s"),
				vf.createIRI("urn:p"),
				vf.createLiteral("x"))), Set.of());
		service.shutdown();

		assertEquals(0, requests.get());
		try (var files = Files.list(outboxDir)) {
			assertFalse(files.findAny().isPresent());
		}
	}

	@Test
	public void failOnErrorThrowsWhenEnabled() throws Exception {
		HttpFtsSearchService service = new HttpFtsSearchService();
		service.configure(Map.of(
				HttpFtsSearchService.PROP_ENDPOINT, endpoint(),
				HttpFtsSearchService.PROP_FAIL_ON_ERROR, "true",
				HttpFtsSearchService.PROP_OUTBOX_DIR, newOutbox().toString()
		));
		responseCode = 400;

		service.begin();
		service.addRemoveStatements(Set.of(vf.createStatement(
				vf.createIRI("urn:s"),
				vf.createIRI("urn:p"),
				vf.createLiteral("x"))), Set.of());
		try {
			service.commit();
			fail("Expected exception on HTTP error with failOnError=true");
		} catch (IOException expected) {
			assertTrue(expected.getMessage().contains("HTTP 400"));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void failOnErrorCanBeDisabled() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
		responseCode = 400;

		service.begin();
		service.addRemoveStatements(Set.of(vf.createStatement(
				vf.createIRI("urn:s"),
				vf.createIRI("urn:p"),
				vf.createLiteral("x"))), Set.of());
		service.commit();
		service.shutdown();

		assertEquals(1, requests.get());
		assertEquals(1, pendingCount(outboxDir));
	}

	@Test
	public void retriesPendingOutboxAfterFailedCommit() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		responseCode = 400;
		service.begin();
		service.addRemoveStatements(Set.of(vf.createStatement(
				vf.createIRI("urn:s"),
				vf.createIRI("urn:p"),
				vf.createLiteral("x"))), Set.of());
		try {
			service.commit();
			fail("Expected initial failure");
		} catch (IOException expected) {
			assertTrue(expected.getMessage().contains("HTTP 400"));
		}

		responseCode = 200;
		responseBody = null;
		service.commit();
		service.shutdown();

		assertEquals(2, requests.get());
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void clearContextsUsesDeleteByQuery() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		service.begin();
		service.clearContexts(vf.createIRI("urn:ctx:A"), vf.createIRI("urn:ctx:B"));
		service.commit();
		service.shutdown();

		assertEquals(List.of("/_refresh", "/_delete_by_query", "/_count"), paths);
		assertEquals("conflicts=proceed&refresh=true&wait_for_completion=false", deleteQuery.get());
		JsonNode payload = mapper.readTree(deleteBody.get());
		assertTrue(payload.path("query").path("terms").has("context"));
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void clearContextsKeepsTransactionOrder() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		Statement before = vf.createStatement(vf.createIRI("urn:s:before"), vf.createIRI("urn:p"),
				vf.createLiteral("before"), vf.createIRI("urn:ctx"));
		Statement after = vf.createStatement(vf.createIRI("urn:s:after"), vf.createIRI("urn:p"),
				vf.createLiteral("after"), vf.createIRI("urn:ctx"));

		service.begin();
		service.addRemoveStatements(Set.of(before), Set.of());
		service.clearContexts(vf.createIRI("urn:ctx"));
		service.addRemoveStatements(Set.of(after), Set.of());
		service.commit();
		service.shutdown();

		assertEquals(List.of("/_bulk", "/_refresh", "/_delete_by_query", "/_count", "/_bulk"), paths);
		assertTrue(bodies.get(0).contains("before"));
		assertTrue(bodies.get(4).contains("after"));
	}

	@Test
	public void commitSplitsLargeBulkRequestIntoMultipleNdjsonPosts() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());

		service.begin();
		for (int i = 0; i < 20_000; i++) {
			service.addRemoveStatements(Set.of(vf.createStatement(
					vf.createIRI("urn:s:" + i),
					vf.createIRI("urn:label"),
					vf.createLiteral("value-" + i + "-abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"))), Set.of());
		}
		service.commit();
		service.shutdown();

		assertTrue(bodies.size() > 1);
		for (String requestBody : bodies) {
			if (requestBody.isBlank()) {
				continue;
			}
			assertTrue(requestBody.getBytes(StandardCharsets.UTF_8).length <= 5 * 1024 * 1024 + 1024);
			String[] lines = requestBody.strip().split("\\n");
			assertEquals(0, lines.length % 2);
		}
	}

	@Test
	public void clearRefreshesScopedIndexAndRetriesRemainingDocuments() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/test-index/_bulk", true,
				outboxDir.toString());
		deleteResponse = "{\"timed_out\":false,\"total\":2,\"deleted\":1,\"version_conflicts\":1,\"failures\":[]}";
		countReplies = List.of("{\"count\":1," + SHARDS + "}", "{\"count\":0," + SHARDS + "}");
		service.begin();
		service.clear();
		service.commit();
		service.shutdown();

		assertEquals(List.of("/test-index/_refresh", "/test-index/_delete_by_query", "/test-index/_count",
				"/test-index/_refresh", "/test-index/_delete_by_query", "/test-index/_count"), paths);
		assertTrue(mapper.readTree(deleteBody.get()).path("query").has("match_all"));
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void incompleteDeleteResponsesKeepPayloadAndSkipLaterBulk() throws Exception {
		for (String invalid : List.of("", "{}", "{\"timed_out\":true,\"failures\":[]}",
				"{\"timed_out\":false,\"failures\":[{\"reason\":\"failed\"}]}",
				"{\"timed_out\":false,\"total\":1,\"deleted\":1,\"version_conflicts\":-1,\"failures\":[]}")) {
			Path outboxDir = newOutbox();
			HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
			deleteResponse = invalid;
			service.begin();
			service.clear();
			addStatement(service, "after-clear");
			try {
				service.commit();
				fail("Expected incomplete delete response to fail: " + invalid);
			} catch (IOException expected) {
				assertEquals(1, pendingCount(outboxDir));
			} finally {
				service.shutdown();
			}
		}
		assertFalse(paths.contains("/_bulk"));
		assertFalse(paths.contains("/_count"));
	}

	@Test
	public void deletionMustConvergeAndCountMustBeComplete() throws Exception {
		for (String invalidCount : List.of("{}", "{\"count\":0,\"_shards\":{\"total\":2,\"successful\":1,\"failed\":1}}",
				"{\"count\":1," + SHARDS + "}")) {
			Path outboxDir = newOutbox();
			HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
			countResponse = invalidCount;
			int before = requests.get();
			service.begin();
			service.clearContexts(vf.createIRI("urn:ctx:A"));
			service.commit();
			service.shutdown();
			assertEquals(1, pendingCount(outboxDir));
			assertEquals(invalidCount.contains("\"count\":1") ? 9 : 3, requests.get() - before);
		}
	}

	@Test
	public void refreshFailureDoesNotStartDelete() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
		refreshResponse = "{\"_shards\":{\"total\":1,\"successful\":0,\"failed\":1}}";
		service.begin();
		service.clear();
		service.commit();
		service.shutdown();
		assertEquals(List.of("/_refresh"), paths);
		assertEquals(1, pendingCount(outboxDir));
	}

	@Test
	public void deleteNotFoundIsAnIdempotentReplaySuccess() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		bulkResponseFactory = this::deleteNotFoundBulkResponse;
		service.begin();
		service.addRemoveStatements(Set.of(), Set.of(vf.createStatement(vf.createIRI("urn:s"),
				vf.createIRI("urn:p"), vf.createLiteral("x"))));
		service.commit();
		service.shutdown();
		assertEquals(1, requests.get());
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void deleteSubmissionServerErrorsDiscoverAcceptedTaskWithoutResubmitting() throws Exception {
		for (int status : List.of(500, 503)) {
			Path outboxDir = newOutbox();
			deleteStatus = status;
			taskDiscoveryMatchesSubmission = true;
			HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
			try {
				service.begin();
				service.clear();
				service.commit();
				assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
				assertEquals(1, countRequests.get());
				assertEquals(2, taskRequests.get());
				assertEquals(0, pendingCount(outboxDir));
				try (var files = Files.list(outboxDir)) {
					assertFalse(files.anyMatch(path -> path.toString().endsWith(".uncertain")));
				}
			} finally {
				service.shutdown();
			}
			paths.clear();
			requests.set(0);
			countRequests.set(0);
			taskRequests.set(0);
			taskRequestTimes.clear();
		}
	}

	@Test
	public void deleteSubmissionServerErrorsWithUnknownTaskRetainFenceWithoutResubmit() throws Exception {
		Path outboxDir = newOutbox();
		deleteStatus = 503;
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
		try {
			service.begin();
			service.clear();
			service.commit();
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
			Path fence = marker(outboxDir);
			service.commit();
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
			assertTrue(Files.exists(fence));
			assertEquals(1, pendingCount(outboxDir));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void uncertainBulkResponseBlocksReplayAndLaterUpdates() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
		responseCode = 500;
		service.begin();
		addStatement(service, "first");
		service.commit();
		service.begin();
		addStatement(service, "second");
		service.commit();
		assertEquals(1, requests.get());
		assertEquals(2, pendingCount(outboxDir));
		assertTrue(Files.exists(marker(outboxDir)));

		responseCode = 200;
		service.commit();
		service.shutdown();
		assertEquals(1, requests.get());
		assertEquals(2, pendingCount(outboxDir));
	}

	@Test
	public void bulkItemFailureHonorsFailOnErrorAndStopsQueue() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
		bulkResponseFactory = this::bulkFailureResponse;
		service.begin();
		addStatement(service, "first");
		service.commit();
		assertEquals(1, requests.get());
		assertEquals(1, pendingCount(outboxDir));
		service.shutdown();
	}

	@Test
	public void malformedOrIncompleteBulkResponsesDoNotAdvanceOutbox() throws Exception {
		for (String invalidResponse : List.of(
				"",
				"not-json",
				"[]",
				"{}",
				"{\"errors\":false}",
				"{\"errors\":false,\"items\":[]}",
				"{\"errors\":false,\"items\":[{\"index\":{}}]}",
				"{\"errors\":false,\"items\":[{\"index\":{\"_id\":\"id\",\"status\":\"201\"}}]}",
				"{\"errors\":false,\"items\":[{\"index\":{\"status\":201}}]}",
				"{\"errors\":false,\"items\":[{\"index\":{\"_id\":\"id\",\"status\":400}}]}",
				"{\"errors\":false,\"items\":[{\"index\":{\"_id\":\"id\",\"status\":201},"
						+ "\"delete\":{\"_id\":\"id\",\"status\":200}}]}",
				"{\"errors\":false,\"items\":[{\"index\":{\"_id\":\"id\",\"status\":201}},{"
						+ "\"index\":{\"_id\":\"other\",\"status\":201}}]}")) {
			Path outboxDir = newOutbox();
			responseBody = invalidResponse;
			HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
			try {
				service.begin();
				addStatement(service, "invalid-response");
				try {
					service.commit();
					fail("Expected malformed bulk response to fail: " + invalidResponse);
				} catch (IOException expected) {
					assertTrue(expected.getMessage().contains("Invalid Elasticsearch bulk response")
							|| expected.getMessage().contains("HTTP 400 bulk"));
				}
				assertEquals(1, pendingCount(outboxDir));
				try (var files = Files.list(outboxDir)) {
					assertFalse(files.anyMatch(path -> path.toString().endsWith(".progress")));
				}
				assertEquals(1, Collections.frequency(paths, "/_bulk"));
			} finally {
				service.shutdown();
			}
			paths.clear();
			requests.set(0);
		}
	}

	@Test
	public void bulkResponseRejectsWrongOperationForMatchingDocumentId() throws Exception {
		Path outboxDir = newOutbox();
		bulkResponseFactory = requestBody -> bulkResponseFor(requestBody, false, true);
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		try {
			service.begin();
			addStatement(service, "wrong-operation");
			try {
				service.commit();
				fail("Expected wrong bulk operation to be rejected");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("operation at item 0"));
			}
			assertEquals(1, pendingCount(outboxDir));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void bulkResponseRejectsItemsReturnedOutOfOrder() throws Exception {
		Path outboxDir = newOutbox();
		bulkResponseFactory = requestBody -> bulkResponseFor(requestBody, true, false);
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		Statement added = vf.createStatement(vf.createIRI("urn:s"), vf.createIRI("urn:p"),
				vf.createLiteral("added"));
		Statement removed = vf.createStatement(vf.createIRI("urn:s"), vf.createIRI("urn:p"),
				vf.createLiteral("removed"));
		try {
			service.begin();
			service.addRemoveStatements(Set.of(added), Set.of(removed));
			try {
				service.commit();
				fail("Expected out-of-order bulk items to be rejected");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("operation at item 0"));
			}
			assertEquals(1, pendingCount(outboxDir));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void bulkResponseAcceptsValidMixedIndexAndDeleteItemsInOrder() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		Statement added = vf.createStatement(vf.createIRI("urn:s"), vf.createIRI("urn:p"),
				vf.createLiteral("added"));
		Statement removed = vf.createStatement(vf.createIRI("urn:s"), vf.createIRI("urn:p"),
				vf.createLiteral("removed"));
		service.begin();
		service.addRemoveStatements(Set.of(added), Set.of(removed));
		service.commit();
		service.shutdown();
		assertEquals(1, requests.get());
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void serviceInstancesSharingDirectorySerializePublishAndDrain() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService first = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		HttpFtsSearchService second = new HttpFtsSearchService(endpoint(), "/_bulk", true,
				outboxDir.resolve(".").toString());
		requestEntered = new CountDownLatch(1);
		twoRequestsEntered = new CountDownLatch(2);
		releaseRequest = new CountDownLatch(1);
		ExecutorService commits = Executors.newFixedThreadPool(2);
		try {
			Future<?> firstCommit = commits.submit(() -> commitStatement(first, "first"));
			assertTrue(requestEntered.await(5, TimeUnit.SECONDS));
			CountDownLatch secondStarted = new CountDownLatch(1);
			Future<?> secondCommit = commits.submit(() -> {
				try {
					second.begin();
					addStatement(second, "second");
					secondStarted.countDown();
					second.commit();
				} catch (Exception error) {
					throw new RuntimeException(error);
				}
			});
			assertTrue(secondStarted.await(5, TimeUnit.SECONDS));
			assertFalse(twoRequestsEntered.await(250, TimeUnit.MILLISECONDS));
			assertFalse(secondCommit.isDone());
			releaseRequest.countDown();
			firstCommit.get(5, TimeUnit.SECONDS);
			secondCommit.get(5, TimeUnit.SECONDS);
			assertEquals(2, requests.get());
			assertEquals(1, maxActiveRequests.get());
			assertEquals(0, pendingCount(outboxDir));
		} finally {
			releaseRequest.countDown();
			commits.shutdownNow();
			first.shutdown();
			second.shutdown();
		}
	}

	@Test
	public void socketTimeoutBlocksReplayAcrossInstancesUntilExplicitReconciliation() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService first = new HttpFtsSearchService(Map.of(
				HttpFtsSearchService.PROP_ENDPOINT, endpoint(),
				HttpFtsSearchService.PROP_OUTBOX_DIR, outboxDir.toString(),
				HttpFtsSearchService.PROP_REQUEST_TIMEOUT, 100,
				HttpFtsSearchService.PROP_FAIL_ON_ERROR, false));
		requestEntered = new CountDownLatch(1);
		releaseRequest = new CountDownLatch(1);
		requestFinished = new CountDownLatch(1);
		first.begin();
		addStatement(first, "first");
		first.commit();
		first.shutdown();
		assertEquals(1, requests.get());
		assertEquals(1, pendingCount(outboxDir));

		HttpFtsSearchService second = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
		second.begin();
		addStatement(second, "second");
		second.commit();
		assertEquals(1, requests.get());
		assertEquals(2, pendingCount(outboxDir));
		releaseRequest.countDown();
		assertTrue(requestFinished.await(5, TimeUnit.SECONDS));
		requestEntered = null;
		try (var files = Files.list(outboxDir)) {
			for (Path marker : files.filter(path -> path.toString().endsWith(".uncertain")).toList()) {
				Files.delete(marker);
			}
		}
		second.commit();
		second.shutdown();
		assertEquals(3, requests.get());
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void gatewayTimeoutIsNotBlindlyRetried() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
		responseCode = 504;
		service.begin();
		addStatement(service, "first");
		service.commit();
		service.commit();
		service.shutdown();
		assertEquals(1, requests.get());
		assertEquals(1, pendingCount(outboxDir));
	}

	@Test
	public void persistedDeleteTaskRecoversAcrossInstancesWithoutOverlappingReplay() throws Exception {
		Path outboxDir = newOutbox();
		taskReply = "{\"completed\":false}";
		HttpFtsSearchService first = new HttpFtsSearchService(endpoint(), "/_bulk", false,
				outboxDir.toString(), 100);
		first.begin();
		first.clear();
		addStatement(first, "first");
		first.commit();
		first.shutdown();
		assertEquals(2, requests.get());
		Path marker = marker(outboxDir);
		assertEquals("node:1", mapper.readTree(Files.readString(marker)).path("taskId").asText());

		HttpFtsSearchService second = new HttpFtsSearchService(endpoint(), "/_bulk", false,
				outboxDir.toString(), 100);
		second.begin();
		addStatement(second, "second");
		second.commit();
		assertEquals(2, requests.get());
		assertEquals(2, pendingCount(outboxDir));
		taskReply = null;
		second.commit();
		second.shutdown();
		assertEquals(0, pendingCount(outboxDir));
		assertFalse(Files.exists(marker));
		assertEquals(List.of("/_refresh", "/_delete_by_query",
				"/_count", "/_bulk", "/_bulk"), paths);
		assertTrue(bodies.get(bodies.size() - 2).contains("first"));
		assertTrue(bodies.get(bodies.size() - 1).contains("second"));
	}

	@Test
	public void lostDeleteAcknowledgementDiscoversTaskUsingPersistedOpaqueId() throws Exception {
		Path outboxDir = newOutbox();
		deleteStatus = 504;
		taskReply = "{\"completed\":false}";
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false,
				outboxDir.toString(), 100);
		service.begin();
		service.clear();
		service.commit();
		Path marker = marker(outboxDir);
		JsonNode fence = mapper.readTree(Files.readString(marker));
		assertEquals(opaqueId.get(), fence.path("requestId").asText());
		assertFalse(fence.has("taskId"));
		taskListing = mapper.writeValueAsString(Map.of("tasks", List.of(Map.of(
				"node", "node", "id", 1, "headers", Map.of("X-Opaque-Id", opaqueId.get())))));
		service.commit();
		assertEquals("node:1", mapper.readTree(Files.readString(marker)).path("taskId").asText());
		assertEquals(2, requests.get());
		deleteStatus = 200;
		taskReply = null;
		service.commit();
		service.shutdown();
		assertEquals(0, pendingCount(outboxDir));
		assertFalse(Files.exists(marker));
	}

	@Test
	public void observedBulkTaskCompletionAllowsOrderedRecoveryButMissingNodeDoesNot() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false,
				outboxDir.toString());
		service.begin();
		addStatement(service, "first");
		responseCode = 504;
		service.commit();
		Path marker = marker(outboxDir);
		JsonNode fence = mapper.readTree(Files.readString(marker));
		taskListing = mapper.writeValueAsString(Map.of("tasks", List.of(Map.of(
				"node", "node", "id", 1, "headers", Map.of("X-Opaque-Id", fence.path("requestId").asText())))));
		taskStatus = 404;
		taskReply = "{\"error\":{\"reason\":\"node [node] isn't part of the cluster\"}}";
		service.begin();
		addStatement(service, "second");
		service.commit();
		assertEquals(1, requests.get());
		assertTrue(Files.exists(marker));
		assertEquals("node:1", mapper.readTree(Files.readString(marker)).path("taskId").asText());
		taskReply = "{\"error\":{\"reason\":\"task [node:1] isn't running and hasn't stored its results\"}}";
		responseCode = 200;
		service.commit();
		service.shutdown();
		assertEquals(3, requests.get());
		assertEquals(0, pendingCount(outboxDir));
		assertTrue(bodies.get(1).contains("first"));
		assertTrue(bodies.get(2).contains("second"));
	}

	@Test
	public void legacyMarkerRequiresExplicitReconciliationWithoutNetworkReplay() throws Exception {
		Path outboxDir = newOutbox();
		Path payload = outboxDir.resolve("1-legacy.jsonl");
		Files.writeString(payload, "{\"op\":\"clear\"}\n");
		Path marker = payload.resolveSibling(payload.getFileName() + ".uncertain");
		Files.writeString(marker, "FTS request in progress; confirm Elasticsearch has finished before replay.");
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		try {
			service.commit();
			fail("Expected legacy marker to block replay");
		} catch (IOException expected) {
			assertTrue(expected.getMessage().contains("No completion proof"));
		} finally {
			service.shutdown();
		}
		assertEquals(0, requests.get());
		assertEquals(0, taskRequests.get());
		assertTrue(Files.exists(payload));
		assertTrue(Files.exists(marker));
	}

	@Test
	public void taskPollingFailureRetainsTaskIdAndDoesNotSendBulk() throws Exception {
		Path outboxDir = newOutbox();
		taskStatus = 503;
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString(), 300);
		service.begin();
		service.clear();
		addStatement(service, "after-clear");
		service.commit();
		assertEquals("node:1", mapper.readTree(Files.readString(marker(outboxDir))).path("taskId").asText());
		assertFalse(paths.contains("/_bulk"));
		taskStatus = 200;
		service.commit();
		service.shutdown();
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void taskPollingRecoversFromBackpressureWithoutResubmittingDeletion() throws Exception {
		Path outboxDir = newOutbox();
		taskStatuses = List.of(429, 503, 502, 408, 504, 200);
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true,
				outboxDir.toString(), 8_000);
		try {
			service.begin();
			service.clear();
			addStatement(service, "after-clear");
			service.commit();
			assertEquals(6, taskRequests.get());
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
			assertEquals(0, pendingCount(outboxDir));
			try (var files = Files.list(outboxDir)) {
				assertFalse(files.anyMatch(path -> path.toString().endsWith(".uncertain")));
			}
			assertTrue(TimeUnit.NANOSECONDS.toMillis(taskRequestTimes.get(1) - taskRequestTimes.get(0)) >= 90);
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void repeatedTaskBackpressureExhaustsBudgetAndRetainsOriginalTask() throws Exception {
		Path outboxDir = newOutbox();
		ScriptedPollingService service = new ScriptedPollingService(outboxDir, PollingFailure.DEADLINE);
		try {
			service.begin();
			service.clear();
			addStatement(service, "after-clear");
			for (int commit = 0; commit < 2; commit++) {
				try {
					service.commit();
					fail("Expected bounded polling failure");
				} catch (IOException expected) {
					String message = expected.getMessage();

					assertNotNull("Exception message must not be null", message);

					assertTrue(
							"Expected polling budget exhaustion, got: " + message,
							message.contains("polling budget exhausted")
					);

					assertTrue(
							"Expected HTTP 429 in exception, got: " + message,
							message.contains("HTTP 429")
					);

					assertTrue(
							"Expected circuit_breaking_exception, got: " + message,
							message.contains("circuit_breaking_exception")
					);
				}
				assertEquals(TimeUnit.MILLISECONDS.toNanos(2_000L * (commit + 1)), service.now);
				assertEquals("node:1", mapper.readTree(Files.readString(marker(outboxDir))).path("taskId").asText());
			}
			assertEquals(6, service.polls);
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
			assertFalse(paths.contains("/_bulk"));
			assertEquals(1, pendingCount(outboxDir));
			Path fence = marker(outboxDir);
			service.recovered = true;
			service.commit();
			assertEquals(0, pendingCount(outboxDir));
			assertFalse(Files.exists(fence));
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void pollingRetainsBackpressureWhenLessThanOneMillisecondRemains() throws Exception {
		assertScriptedPollingFailure(PollingFailure.SUB_MILLISECOND, false, true);
	}

	@Test
	public void pollingRetainsBackpressureWhenRetrySleepExhaustsBudget() throws Exception {
		assertScriptedPollingFailure(PollingFailure.RETRY_SLEEP, false, true);
	}

	@Test
	public void pollingRetainsBackpressureAlongsideLaterSocketTimeout() throws Exception {
		assertScriptedPollingFailure(PollingFailure.SOCKET_TIMEOUT, true, true);
	}

	@Test
	public void pollingTimeoutDoesNotInventAnHttpFailure() throws Exception {
		assertScriptedPollingFailure(PollingFailure.TIMEOUT_ONLY, true, false);
	}

	private void assertScriptedPollingFailure(PollingFailure failure, boolean timeout, boolean http)
			throws Exception {
		Path outboxDir = newOutbox();
		ScriptedPollingService service = new ScriptedPollingService(outboxDir, failure);
		try {
			service.begin();
			service.clear();
			addStatement(service, "after-clear");
			try {
				service.commit();
				fail("Expected polling budget exhaustion");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("polling budget exhausted"));
				assertEquals(http, expected.getMessage().contains("HTTP 429"));
				assertEquals(http, expected.getMessage().contains("circuit_breaking_exception"));
				if (timeout) {
					assertTrue(expected.getCause() instanceof SocketTimeoutException);
					assertTrue(expected.getMessage().contains("Read timed out"));
					assertEquals(http ? 1 : 0, expected.getSuppressed().length);
				} else {
					assertTrue(expected.getCause() instanceof HttpFtsSearchService.HttpRequestException);
				}
			}
			Path fence = marker(outboxDir);
			assertEquals("node:1", mapper.readTree(Files.readString(fence)).path("taskId").asText());
			assertEquals(1, pendingCount(outboxDir));
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
			assertFalse(paths.contains("/_bulk"));
			service.recovered = true;
			service.commit();
			assertFalse(Files.exists(fence));
			assertEquals(0, pendingCount(outboxDir));
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
		} finally {
			service.shutdown();
		}
	}

	private enum PollingFailure {
		DEADLINE, SUB_MILLISECOND, RETRY_SLEEP, SOCKET_TIMEOUT, TIMEOUT_ONLY
	}

	private final class ScriptedPollingService extends HttpFtsSearchService {
		private final PollingFailure failure;
		private long now;
		private int polls;
		private boolean recovered;

		private ScriptedPollingService(Path outboxDir, PollingFailure failure) {
			super(endpoint(), "/_bulk", true, outboxDir.toString(), 2_000);
			this.failure = failure;
		}

		@Override
		long pollingNanoTime() {
			return now;
		}

		@Override
		JsonNode getResponseOnce(String path, int timeout) throws IOException {
			assertTrue(path.startsWith("/_tasks/node:1?"));
			assertTrue(timeout > 0 && timeout <= 2_000);
			polls++;
			if (recovered) {
				return mapper.readTree("{\"completed\":true,\"response\":" + DELETE_SUCCESS_RESPONSE + "}");
			}
			if (failure == PollingFailure.TIMEOUT_ONLY
					|| (failure == PollingFailure.SOCKET_TIMEOUT && polls > 1)) {
				now += TimeUnit.MILLISECONDS.toNanos(timeout);
				throw new SocketTimeoutException("Read timed out");
			}
			throw new HttpRequestException(429,
					"HTTP 429 while checking FTS task: {\"error\":{\"type\":\"circuit_breaking_exception\"}}");
		}

		@Override
		boolean retryTaskPolling(int attempt, IOException error, long deadline) {
			if (error instanceof SocketTimeoutException || failure == PollingFailure.RETRY_SLEEP) {
				now = deadline;
				return false;
			}
			if (failure == PollingFailure.SUB_MILLISECOND) {
				now = deadline - 500_000;
			} else if (failure == PollingFailure.DEADLINE && attempt == 3) {
				now = deadline;
			} else {
				now += TimeUnit.MILLISECONDS.toNanos(100);
			}
			return true;
		}
	}

	@Test
	public void delayedTaskEndpointTimesOutAndRetainsOriginalTaskForRecovery() throws Exception {
		Path outboxDir = newOutbox();
		taskReply = "{\"completed\":false}";
		taskDelayMillis = 500;
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true,
				outboxDir.toString(), 150);
		try {
			service.begin();
			service.clear();
			long start = System.nanoTime();
			try {
				service.commit();
				fail("Expected bounded task polling timeout");
			} catch (IOException expected) {
				String message = expected.getMessage();
				assertNotNull(message);
				assertTrue(message.contains("polling budget exhausted"));
				String lowerMessage = message.toLowerCase();
				assertTrue(lowerMessage.contains("timeout") || lowerMessage.contains("timed out"));
			}
			assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 2_000);
			JsonNode fence = mapper.readTree(Files.readString(marker(outboxDir)));
			assertEquals("node:1", fence.path("taskId").asText());
			assertTrue(fence.has("taskId"));
			assertEquals(1, pendingCount(outboxDir));

			taskDelayMillis = 0;
			taskReply = null;
			service.commit();
			assertEquals(0, pendingCount(outboxDir));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void taskPollingHonorsRetryAfterWithoutExceedingBudget() throws Exception {
		Path outboxDir = newOutbox();
		taskStatuses = List.of(429, 200);
		taskRetryAfter = "1";
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true,
				outboxDir.toString(), 2_500);
		try {
			service.begin();
			service.clear();
			service.commit();
			assertTrue(TimeUnit.NANOSECONDS.toMillis(taskRequestTimes.get(1) - taskRequestTimes.get(0)) >= 1_000);
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
			assertEquals(0, pendingCount(outboxDir));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void taskListingBackpressureRetainsFenceAndRecoversWithoutSubmission() throws Exception {
		Path outboxDir = newOutbox();
		deleteStatus = 504;
		taskListingStatus = 429;
		taskRetryAfter = "60";
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true,
				outboxDir.toString(), 300);
		try {
			service.begin();
			service.clear();
			try {
				service.commit();
				fail("Expected listing backpressure to exhaust budget");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("HTTP 429"));
			}
			Path marker = marker(outboxDir);
			assertFalse(mapper.readTree(Files.readString(marker)).has("taskId"));
			assertEquals(1, taskRequests.get());
			taskRetryAfter = null;
			taskListingStatus = 200;
			taskStatuses = List.of(200, 429, 200);
			taskListing = mapper.writeValueAsString(Map.of("tasks", List.of(Map.of(
					"node", "node", "id", 1, "headers", Map.of("X-Opaque-Id", opaqueId.get())))));
			taskReply = "{\"completed\":false}";
			try {
				service.commit();
				fail("Expected discovered task to remain fenced while running");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("still running"));
			}
			assertEquals("node:1", mapper.readTree(Files.readString(marker)).path("taskId").asText());
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void malformedDeleteAcknowledgementAndPartialTaskListingRemainFenced() throws Exception {
		Path outboxDir = newOutbox();
		deleteSubmission = "{}";
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
		service.begin();
		service.clear();
		service.commit();
		Path marker = marker(outboxDir);
		String id = mapper.readTree(Files.readString(marker)).path("requestId").asText();
		taskListing = mapper.writeValueAsString(Map.of(
				"tasks", List.of(Map.of("node", "node", "id", 1, "headers", Map.of("X-Opaque-Id", id))),
				"node_failures", List.of(Map.of("reason", "unavailable node"))));
		service.commit();
		service.shutdown();
		assertTrue(Files.exists(marker));
		assertEquals(2, requests.get());
		assertFalse(mapper.readTree(Files.readString(marker)).has("taskId"));
	}

	@Test
	public void replayStreamsLargeSingleRecordAndPreservesGlobalRemoveOrdering() throws Exception {
		Path outboxDir = newOutbox();
		Path payload = outboxDir.resolve("1-large.jsonl");
		int documents = Integer.getInteger("fts.test.replayDocuments", 25_000);
		captureBodies = false;
		try (var json = mapper.getFactory().createGenerator(payload.toFile(),
				com.fasterxml.jackson.core.JsonEncoding.UTF8)) {
			json.writeStartObject();
			// Legacy JSON property ordering is supported without materializing the record.
			json.writeObjectFieldStart("documents");
			for (int i = 0; i < documents; i++) {
				json.writeObjectFieldStart("id-" + i);
				json.writeStringField("id", "id-" + i);
				json.writeStringField("value", "x".repeat(256));
				json.writeEndObject();
			}
			json.writeEndObject();
			json.writeStringField("op", "upsert");
			json.writeEndObject();
			json.writeStartObject();
			json.writeStringField("op", "remove");
			json.writeObjectFieldStart("documents");
			json.writeObjectFieldStart("id-0");
			json.writeStringField("id", "id-0");
			json.writeEndObject();
			json.writeEndObject();
			json.writeEndObject();
		}
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		service.commit();
		service.shutdown();
		assertTrue(requests.get() > 1);
		assertTrue(maxBodyBytes.get() <= 5 * 1024 * 1024);
		assertEquals(documents * 2L + 1, receivedLines.get());
		String last = body.get();
		assertTrue(last.endsWith("{\"delete\":{\"_id\":\"id-0\"}}\n"));
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void malformedPayloadFailsBeforeCreatingFenceOrStartingDeletion() throws Exception {
		Path outboxDir = newOutbox();
		Files.writeString(outboxDir.resolve("1-invalid.jsonl"),
				"{\"op\":\"clear\"}\n{\"op\":\"upsert\",\"documents\":{\"invalid\":123}}\n");
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", false, outboxDir.toString());
		service.commit();
		service.shutdown();
		assertEquals(0, requests.get());
		assertEquals(1, pendingCount(outboxDir));
		try (var files = Files.list(outboxDir)) {
			assertFalse(files.anyMatch(path -> path.toString().endsWith(".uncertain")));
		}
	}

	@Test
	public void clearDoesNotReplayDocumentsFromBeforeLastClear() throws Exception {
		Path outboxDir = newOutbox();
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		service.begin();
		addStatement(service, "before");
		service.clear();
		addStatement(service, "after");
		service.commit();
		service.shutdown();
		assertFalse(body.get().contains("before"));
		assertTrue(body.get().contains("after"));
		assertEquals(0, pendingCount(outboxDir));
	}

	@Test
	public void completedDeleteIsNotResubmittedWhenCountConfirmationFails() throws Exception {
		Path outboxDir = newOutbox();

		// The first count response is deliberately incomplete. The next count
		// response uses the normal successful response configured in setUp().
		countReplies = List.of("{\"count\":0}");

		HttpFtsSearchService service = new HttpFtsSearchService(
				endpoint(), "/_bulk", true, outboxDir.toString());

		try {
			service.begin();
			service.clear();
			addStatement(service, "after-clear");

			try {
				service.commit();
				fail("Expected the first delete count confirmation to fail");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("Invalid Elasticsearch response field"));
			}

			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
			assertEquals(1, pendingCount(outboxDir));
			Path progress = progressMarker(outboxDir);
			JsonNode state = mapper.readTree(Files.readString(progress));
			assertEquals("clear:0", state.path("taskCompleted").asText());
			service.commit();
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
			assertEquals(2, countRequests.get());
			assertTrue(paths.contains("/_bulk"));
			assertEquals(0, pendingCount(outboxDir));
			assertFalse(Files.exists(progress));
			try (var files = Files.list(outboxDir)) {
				assertFalse(files.anyMatch(path -> path.toString().endsWith(".uncertain")));
			}
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void countConfirmationRecoversAcrossInstancesWithoutReplayingEarlierBulk() throws Exception {
		Path outboxDir = newOutbox();
		countReplies = List.of("{\"count\":0}", "{\"count\":0}");
		HttpFtsSearchService first = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		try {
			first.begin();
			addStatement(first, "before-clear");
			first.clearContexts(vf.createIRI("urn:ctx"));
			addStatement(first, "after-clear");
			try {
				first.commit();
				fail("Expected count confirmation failure");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("Invalid Elasticsearch response field"));
			}
			assertEquals("clear:1", mapper.readTree(Files.readString(progressMarker(outboxDir)))
					.path("taskCompleted").asText());
		} finally {
			first.shutdown();
		}
		HttpFtsSearchService second = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		try {
			try {
				second.commit();
				fail("Expected repeated count confirmation failure");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("Invalid Elasticsearch response field"));
			}
			assertEquals(List.of("/_bulk", "/_refresh", "/_delete_by_query", "/_count", "/_count"), paths);
			assertEquals(1, pendingCount(outboxDir));
			second.commit();
			assertEquals(List.of("/_bulk", "/_refresh", "/_delete_by_query", "/_count", "/_count",
					"/_count", "/_bulk"), paths);
			assertEquals(0, pendingCount(outboxDir));
			assertTrue(body.get().contains("after-clear"));
			assertFalse(body.get().contains("before-clear"));
			try (var files = Files.list(outboxDir)) {
				assertFalse(files.anyMatch(path -> path.toString().endsWith(".progress")
						|| path.toString().endsWith(".uncertain")));
			}
		} finally {
			second.shutdown();
		}
	}

	@Test
	public void recoveredCountWithRemainingDocumentsResubmitsDeletion() throws Exception {
		Path outboxDir = newOutbox();
		countReplies = List.of("{\"count\":0}", "{\"count\":1," + SHARDS + "}");
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		try {
			service.begin();
			service.clear();
			try {
				service.commit();
				fail("Expected count confirmation failure");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("Invalid Elasticsearch response field"));
			}
			service.commit();
			assertEquals(2, Collections.frequency(paths, "/_delete_by_query"));
			assertEquals(3, countRequests.get());
			assertEquals(0, pendingCount(outboxDir));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void invalidReplayProgressBlocksRequestsAndRetainsPayload() throws Exception {
		Path outboxDir = newOutbox();
		Path payload = outboxDir.resolve("1-test.jsonl");
		Files.writeString(payload, "{\"op\":\"clear\"}\n");
		Path progress = outboxDir.resolve("1-test.jsonl.uncertain.progress");
		Files.writeString(progress, "{\"version\":1,\"completedOperations\":-1}");
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		try {
			try {
				service.commit();
				fail("Expected invalid progress to block replay");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("Invalid FTS replay progress"));
			}
			assertEquals(0, requests.get());
			assertTrue(Files.exists(payload));
			assertTrue(Files.exists(progress));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void persistedCompletionRemovesStaleFenceWithoutPollingExpiredTask() throws Exception {
		Path outboxDir = newOutbox();
		countReplies = List.of("{\"count\":0}");
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		try {
			service.begin();
			service.clear();
			try {
				service.commit();
				fail("Expected count confirmation failure");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("Invalid Elasticsearch response field"));
			}
			Path progress = progressMarker(outboxDir);
			Path fence = progress.resolveSibling(progress.getFileName().toString().replaceFirst("\\.progress$", ""));
			Files.writeString(fence, "{\"version\":1,\"kind\":\"delete\",\"requestId\":\"test\","
					+ "\"operation\":\"clear:0\",\"taskId\":\"node:1\"}");
			int polls = taskRequests.get();
			taskStatus = 404;
			service.commit();
			assertEquals(polls, taskRequests.get());
			assertEquals(1, Collections.frequency(paths, "/_delete_by_query"));
			assertFalse(Files.exists(fence));
			assertFalse(Files.exists(progress));
			assertEquals(0, pendingCount(outboxDir));
		} finally {
			service.shutdown();
		}
	}

	@Test
	public void laterBulkFailureDoesNotReplayConfirmedClear() throws Exception {
		Path outboxDir = newOutbox();
		bulkResponseFactory = this::bulkFailureResponse;
		HttpFtsSearchService service = new HttpFtsSearchService(endpoint(), "/_bulk", true, outboxDir.toString());
		try {
			service.begin();
			service.clear();
			addStatement(service, "after-clear");
			try {
				service.commit();
				fail("Expected bulk item failure");
			} catch (IOException expected) {
				assertTrue(expected.getMessage().contains("HTTP 400"));
			}
			assertEquals(1, mapper.readTree(Files.readString(progressMarker(outboxDir)))
					.path("completedOperations").longValue());
			bulkResponseFactory = null;
			responseBody = null;
			service.commit();
			assertEquals(List.of("/_refresh", "/_delete_by_query", "/_count", "/_bulk", "/_bulk"), paths);
			assertEquals(0, pendingCount(outboxDir));
		} finally {
			service.shutdown();
		}
	}

	private Path progressMarker(Path outboxDir) throws IOException {
		try (var files = Files.list(outboxDir)) {
			return files.filter(path -> path.toString().endsWith(".uncertain.progress"))
					.findFirst()
					.orElseThrow();
		}
	}

	private Path marker(Path outboxDir) throws IOException {
		try (var files = Files.list(outboxDir)) {
			return files.filter(path -> path.toString().endsWith(".uncertain")).findFirst().orElseThrow();
		}
	}

	private void addStatement(HttpFtsSearchService service, String value) {
		service.addRemoveStatements(Set.of(vf.createStatement(vf.createIRI("urn:s"),
				vf.createIRI("urn:p"), vf.createLiteral(value))), Set.of());
	}

	private void commitStatement(HttpFtsSearchService service, String value) {
		try {
			service.begin();
			addStatement(service, value);
			service.commit();
		} catch (Exception error) {
			throw new RuntimeException(error);
		}
	}

	private String endpoint() {
		return "http://127.0.0.1:" + server.getAddress().getPort();
	}

	private Path newOutbox() throws IOException {
		return Files.createTempDirectory(testDirectory, "outbox-");
	}

	private long pendingCount(Path directory) throws IOException {
		try (var files = Files.list(directory)) {
			return files.filter(path -> path.toString().endsWith(".jsonl")).count();
		}
	}

	private void handleRequest(HttpExchange exchange) throws IOException {
		requests.incrementAndGet();
		if (twoRequestsEntered != null) {
			twoRequestsEntered.countDown();
		}
		int active = activeRequests.incrementAndGet();
		maxActiveRequests.accumulateAndGet(active, Math::max);
		String path = exchange.getRequestURI().getPath();
		opaqueId.set(exchange.getRequestHeaders().getFirst("X-Opaque-Id"));
		paths.add(path);
		try (InputStream in = exchange.getRequestBody()) {
			byte[] bytes = in.readAllBytes();
			body.set(new String(bytes, StandardCharsets.UTF_8));
			if (captureBodies) {
				bodies.add(body.get());
			} else {
				maxBodyBytes.accumulateAndGet(bytes.length, Math::max);
				receivedLines.addAndGet(body.get().lines().count());
			}
		}

		String reply = responseBody;
		int status = responseCode;
		if (path.endsWith("/_delete_by_query")) {
			deleteBody.set(body.get());
			deleteQuery.set(exchange.getRequestURI().getQuery());
			deleteOpaqueId = exchange.getRequestHeaders().getFirst("X-Opaque-Id");
			reply = deleteSubmission;
			status = deleteStatus;
		} else if (path.endsWith("/_refresh")) {
			reply = refreshResponse;
		} else if (path.endsWith("/_count")) {
			int index = countRequests.getAndIncrement();
			reply = index < countReplies.size() ? countReplies.get(index) : countResponse;
		} else if (path.endsWith("/_bulk")) {
			reply = bulkResponseFactory != null ? bulkResponseFactory.create(body.get())
					: responseBody == null ? successfulBulkResponse(body.get()) : responseBody;
		}
		try {
			if (requestEntered != null) {
				requestEntered.countDown();
				if (!releaseRequest.await(5, TimeUnit.SECONDS)) {
					throw new IOException("Timed out waiting to release test request");
				}
			}
			byte[] response = reply.getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(status, response.length);
			exchange.getResponseBody().write(response);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} finally {
			activeRequests.decrementAndGet();
			exchange.close();
			if (requestFinished != null) {
				requestFinished.countDown();
			}
		}
	}

	private void handleTaskRequest(HttpExchange exchange) throws IOException {
		int index = taskRequests.getAndIncrement();
		taskRequestTimes.add(System.nanoTime());
		boolean listing = exchange.getRequestURI().getPath().equals("/_tasks");
		int status = index < taskStatuses.size() ? taskStatuses.get(index) : listing ? taskListingStatus : taskStatus;
		String reply = listing
				? taskDiscoveryMatchesSubmission ? taskListingForDelete() : taskListing
				: taskReply == null ? "{\"completed\":true,\"response\":" + deleteResponse + "}" : taskReply;
		if (taskDelayMillis > 0) {
			try {
				Thread.sleep(taskDelayMillis);
			} catch (InterruptedException error) {
				Thread.currentThread().interrupt();
				throw new IOException("Interrupted while delaying task response", error);
			}
		}
		if (status == 429 && taskRetryAfter != null) {
			exchange.getResponseHeaders().set("Retry-After", taskRetryAfter);
		}
		byte[] bytes = reply.getBytes(StandardCharsets.UTF_8);
		exchange.sendResponseHeaders(status, bytes.length);
		exchange.getResponseBody().write(bytes);
		exchange.close();
	}

	private String successfulBulkResponse(String requestBody) throws IOException {
		return bulkResponseFor(requestBody, false, false);
	}

	private String deleteNotFoundBulkResponse(String requestBody) throws IOException {
		JsonNode action = firstBulkAction(requestBody);
		String operation = action.fieldNames().next();
		String id = action.path(operation).path("_id").asText();
		return mapper.writeValueAsString(Map.of("errors", true, "items", List.of(Map.of(operation,
				Map.of("_id", id, "status", 404, "result", "not_found")))));
	}

	private String bulkFailureResponse(String requestBody) throws IOException {
		JsonNode action = firstBulkAction(requestBody);
		String operation = action.fieldNames().next();
		String id = action.path(operation).path("_id").asText();
		return mapper.writeValueAsString(Map.of("errors", true, "items", List.of(Map.of(operation,
				Map.of("_id", id, "status", 400, "error", Map.of("type", "bad_mapping"))))));
	}

	private JsonNode firstBulkAction(String requestBody) throws IOException {
		for (String line : requestBody.lines().toList()) {
			JsonNode action = mapper.readTree(line);
			if (action.isObject() && action.size() == 1) {
				String operation = action.fieldNames().next();
				if ("index".equals(operation) || "delete".equals(operation)) {
					return action;
				}
			}
		}
		throw new IOException("Test bulk request did not contain an action");
	}

	private String bulkResponseFor(String requestBody, boolean reverse, boolean changeFirstOperation)
			throws IOException {
		List<JsonNode> actions = new ArrayList<>();
		for (String line : requestBody.lines().toList()) {
			JsonNode action = mapper.readTree(line);
			if (action.isObject() && action.size() == 1) {
				String operation = action.fieldNames().next();
				if ("index".equals(operation) || "delete".equals(operation)) {
					actions.add(action);
				}
			}
		}
		if (reverse) {
			Collections.reverse(actions);
		}
		List<Map<String, Object>> items = new ArrayList<>();
		for (int index = 0; index < actions.size(); index++) {
			JsonNode action = actions.get(index);
			String operation = action.fieldNames().next();
			String responseOperation = changeFirstOperation && index == 0
					? "index".equals(operation) ? "delete" : "index"
					: operation;
			String id = action.path(operation).path("_id").asText();
			items.add(Map.of(responseOperation,
					Map.of("_id", id, "status", "index".equals(responseOperation) ? 201 : 200)));
		}
		return mapper.writeValueAsString(Map.of("errors", false, "items", items));
	}

	@FunctionalInterface
	private interface BulkResponseFactory {
		String create(String requestBody) throws IOException;
	}

	private String taskListingForDelete() throws IOException {
		return mapper.writeValueAsString(Map.of("tasks", List.of(Map.of(
				"node", "node",
				"id", 1,
				"headers", Map.of("X-Opaque-Id", deleteOpaqueId)))));
	}
}
