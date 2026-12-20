package io.github.linkedfactory.core.rdf4j.fts.elastic;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.linkedfactory.core.rdf4j.fts.FtsSearchBackend;
import io.github.linkedfactory.core.rdf4j.fts.FtsSearchHit;
import io.github.linkedfactory.core.rdf4j.fts.FtsSearchRequest;
import org.apache.http.HttpEntity;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

public class ElasticKeywordSearchBackend implements FtsSearchBackend {
	private static final Logger logger = LoggerFactory.getLogger(ElasticKeywordSearchBackend.class);
	private static final int MAX_ATTEMPTS = 3;
	private static final long RETRY_BACKOFF_MILLIS = 100L;

	public static final String PROP_ENDPOINT = "fts.endpoint";
	public static final String PROP_SEARCH_PATH = "fts.searchPath";
	public static final String PROP_FAIL_ON_ERROR = "fts.failOnError";
	public static final String PROP_DEFAULT_LIMIT = "fts.defaultLimit";

	private final ObjectMapper mapper = new ObjectMapper();
	private final String endpoint;
	private final String searchPath;
	private final boolean failOnError;
	private final int defaultLimit;
	private final RequestConfig requestConfig = RequestConfig.custom()
			.setConnectTimeout(5_000)
			.setConnectionRequestTimeout(5_000)
			.setSocketTimeout(30_000)
			.build();
	private volatile CloseableHttpClient httpClient;

	public ElasticKeywordSearchBackend(String endpoint) {
		this(endpoint, "/fts/_search", true, 100);
	}

	public ElasticKeywordSearchBackend(String endpoint, String searchPath, boolean failOnError, int defaultLimit) {
		this.endpoint = normalizeEndpoint(endpoint);
		this.searchPath = normalizePath(searchPath, "/fts/_search");
		this.failOnError = failOnError;
		this.defaultLimit = Math.max(defaultLimit, 1);
	}

	@Override
	/*
	  Performs a search query against the configured FTS backend.

	  @param request The search request containing keywords, field, limit, boost, snippet inclusion, and IRI filter.
	 * @return A list of search hits matching the query.
	 * @throws Exception If an error occurs during the search operation.

	 */
	public List<FtsSearchHit> search(FtsSearchRequest request) throws Exception {
		if (endpoint.isEmpty()) {
			return Collections.emptyList();
		}

		ObjectNode payload = mapper.createObjectNode();
		payload.put("size", request.getLimit() > 0 ? request.getLimit() : defaultLimit);
		payload.put("_source", false);
		payload.putArray("fields").add("subject");
		ObjectNode query = payload.putObject("query");
		ObjectNode boolQuery = query.putObject("bool");
		ArrayNode must = boolQuery.putArray("must");
		ObjectNode queryString = must.addObject().putObject("query_string");
		queryString.put("query", request.getKeywords());
		queryString.put("default_field", "value");
		ArrayNode filter = boolQuery.putArray("filter");
		if (request.getField() != null && !request.getField().isBlank()) {
			filter.addObject()
					.putObject("term")
					.put("predicate", request.getField());
		}
		if (request.getBoost() != null) {
			queryString.put("boost", request.getBoost());
		}
		if (request.getIriFilter() != null && !request.getIriFilter().isBlank()) {
			filter.addObject()
					.putObject("term")
					.put("subject", request.getIriFilter());
		}

		if (request.getContexts() != null) {
			ArrayNode contexts = filter.addObject().putObject("terms").putArray("context");
			request.getContexts().forEach(contexts::add);
		}

		if (request.isIncludeSnippet()) {
			payload.putObject("highlight").putObject("fields").putObject("value");
		}
		ObjectNode collapse = payload.putObject("collapse");
		collapse.put("field", "subject");

		ObjectNode innerHits = collapse.putObject("inner_hits");
		innerHits.put("name", "top_hit");
		innerHits.put("size", 1);

		ArrayNode ihSort = innerHits.putArray("sort");
		ihSort.addObject().putObject("_score").put("order", "desc");

		ArrayNode sortArr = payload.putArray("sort");
		sortArr.addObject().putObject("_score").put("order", "desc");
		sortArr.addObject().putObject("subject").put("order", "asc");

		payload.put("track_scores", true);

		String url = endpoint + searchPath;
		Exception lastError = null;
		for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
			int status;
			String body;
			try {
				HttpPost httpPost = new HttpPost(url);
				httpPost.setConfig(requestConfig);
				httpPost.setEntity(new StringEntity(mapper.writeValueAsString(payload), ContentType.APPLICATION_JSON));
				try (CloseableHttpResponse response = client().execute(httpPost)) {
					status = response.getStatusLine().getStatusCode();
					HttpEntity entity = response.getEntity();
					body = entity == null ? "" : EntityUtils.toString(entity, StandardCharsets.UTF_8);
				}
			} catch (IOException e) {
				lastError = e;
				if (attempt == MAX_ATTEMPTS) {
					if (failOnError) {
						throw e;
					}
					logger.error("Ignoring FTS query failure because {}=false", PROP_FAIL_ON_ERROR, e);
					return Collections.emptyList();
				}
				sleepBeforeRetry(attempt, e);
				continue;
			}
			if (status >= 300) {
				IOException error = new IOException("HTTP " + status + " while querying FTS backend: " + body);
				if (!isRetryableStatus(status) || attempt == MAX_ATTEMPTS) {
					if (failOnError) {
						throw error;
					}
					logger.error("Ignoring FTS query failure because {}=false", PROP_FAIL_ON_ERROR, error);
					return Collections.emptyList();
				}
				lastError = error;
				sleepBeforeRetry(attempt, error);
				continue;
			}
			return parseHits(body);
		}
		if (lastError != null) {
			if (failOnError) {
				throw lastError;
			}
			logger.error("Ignoring FTS query failure because {}=false", PROP_FAIL_ON_ERROR, lastError);
		}
		return Collections.emptyList();
	}

	private boolean isRetryableStatus(int status) {
		return status == 429 || status == 500 || status == 502 || status == 503 || status == 504;
	}

	private void sleepBeforeRetry(int attempt, Exception error) throws IOException {
		try {
			Thread.sleep(RETRY_BACKOFF_MILLIS * attempt);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IOException("Interrupted while retrying FTS query", e);
		}
		logger.warn("Retrying FTS query attempt {} after transient failure: {}", attempt + 1, error.getMessage());
	}

	@Override
	public void close() throws Exception {
		CloseableHttpClient client = httpClient;
		httpClient = null;
		if (client != null) {
			client.close();
		}
	}

	private CloseableHttpClient client() {
		CloseableHttpClient existing = httpClient;
		if (existing != null) {
			return existing;
		}
		synchronized (this) {
			if (httpClient == null) {
				httpClient = HttpClients.custom()
						.setDefaultRequestConfig(requestConfig)
						.disableAutomaticRetries()
						.build();
			}
			return httpClient;
		}
	}

	private List<FtsSearchHit> parseHits(String body) throws IOException {
		JsonNode root = mapper.readTree(body);
		JsonNode hitsArray = root.path("hits").path("hits");
		if (hitsArray.isArray()) {
			List<FtsSearchHit> hits = new ArrayList<>(hitsArray.size());
			for (JsonNode hit : hitsArray) {
				String iri = textOrNull(hit.path("fields").path("subject").isArray()
						? hit.path("fields").path("subject").get(0)
						: hit.path("_source").get("subject"));
				String documentId = textOrNull(hit.get("_id"));
				if (iri == null) {
					continue;
				}
				Double score = hit.has("_score") && !hit.get("_score").isNull() ? hit.get("_score").asDouble() : null;
				String snippet = firstSnippet(hit.path("highlight"));
				hits.add(new FtsSearchHit(iri, score, snippet, documentId));
			}
			return hits;
		}

		JsonNode results = root.path("results");
		if (results.isArray()) {
			List<FtsSearchHit> hits = new ArrayList<>(results.size());
			for (JsonNode result : results) {
				String iri = textOrNull(result.get("iri"));
				if (iri == null) {
					iri = textOrNull(result.get("id"));
				}
				if (iri == null) {
					continue;
				}
				Double score = result.has("score") && !result.get("score").isNull() ? result.get("score").asDouble() : null;
				String snippet = textOrNull(result.get("snippet"));
				hits.add(new FtsSearchHit(iri, score, snippet));
			}
			return hits;
		}

		return Collections.emptyList();
	}

	private String firstSnippet(JsonNode highlight) {
		if (!highlight.isObject()) {
			return null;
		}
		Iterator<JsonNode> values = highlight.elements();
		while (values.hasNext()) {
			JsonNode value = values.next();
			if (value.isArray() && value.size() > 0) {
				return textOrNull(value.get(0));
			}
		}
		return null;
	}

	private static String textOrNull(JsonNode node) {
		return node == null || node.isNull() ? null : node.asText();
	}

	private static String normalizeEndpoint(String endpoint) {
		if (endpoint == null || endpoint.isBlank()) {
			return "";
		}
		String trimmed = endpoint.trim();
		return trimmed.endsWith("/") ? trimmed.substring(0, trimmed.length() - 1) : trimmed;
	}

	private static String normalizePath(String path, String defaultPath) {
		String value = Objects.requireNonNullElse(path, defaultPath).trim();
		if (value.isEmpty()) {
			value = defaultPath;
		}
		return value.startsWith("/") ? value : "/" + value;
	}
}
