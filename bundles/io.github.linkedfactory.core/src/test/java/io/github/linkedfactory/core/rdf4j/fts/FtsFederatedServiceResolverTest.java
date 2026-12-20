package io.github.linkedfactory.core.rdf4j.fts;

import io.github.linkedfactory.core.rdf4j.fts.elastic.ElasticKeywordSearchBackendFactory;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class FtsFederatedServiceResolverTest {
	@Test
	public void resolvesRelativeServicePathAgainstConfiguredEndpoint() throws Exception {
		AtomicReference<String> endpointRef = new AtomicReference<>();
		FtsSearchBackendFactory factory = new FtsSearchBackendFactory() {
			@Override
			public String backendType() {
				return "custom";
			}

			@Override
			public FtsSearchBackend create(FtsFederatedServiceConfig config) {
				endpointRef.set(config.getEndpoint());
				return request -> List.of();
			}
		};
		FtsFederatedServiceResolver resolver = new FtsFederatedServiceResolver(
				new FtsFederatedServiceConfig("custom", "http://default:9200", "/fts/_search", true, 100),
				List.of(factory));

		var service = resolver.getService("fts:/custom/search");
		assertNotNull(service);
		assertTrue(service instanceof FtsFederatedService);
		assertTrue("http://default:9200/custom/search".equals(endpointRef.get()));
	}

	@Test
	public void rejectsAbsoluteServiceUrlOverrides() throws Exception {
		FtsFederatedServiceResolver resolver = new FtsFederatedServiceResolver(
				new FtsFederatedServiceConfig("custom", "http://default:9200", "/fts/_search", true, 100),
				List.of(new FtsSearchBackendFactory() {
					@Override
					public String backendType() {
						return "custom";
					}

					@Override
					public FtsSearchBackend create(FtsFederatedServiceConfig config) {
						return request -> List.of();
					}
				}));
		try {
			resolver.getService("fts:http://evil.example");
			fail("Expected QueryEvaluationException");
		} catch (QueryEvaluationException expected) {
			assertNotNull(expected.getCause());
			assertTrue(expected.getCause().getMessage().contains("Absolute FTS service URLs"));
		}
	}

	@Test
	public void failsForUnknownBackend() throws Exception {
		FtsFederatedServiceResolver resolver = new FtsFederatedServiceResolver(
				new FtsFederatedServiceConfig("unknown", "http://default:9200", "/fts/_search", true, 100),
				List.of(new ElasticKeywordSearchBackendFactory()));
		try {
			resolver.getService("fts:");
			fail("Expected QueryEvaluationException");
		} catch (QueryEvaluationException expected) {
			assertTrue(expected.getMessage().contains("Unknown FTS backend"));
		}
	}

	@Test
	public void rejectsRelativeServicePathsForLucene() throws Exception {
		Path baseDir = Files.createTempDirectory("lucene-fts-resolver-");
		FtsFederatedServiceResolver resolver = new FtsFederatedServiceResolver(
				new FtsFederatedServiceConfig("lucene", baseDir.resolve("index").toString(), null, true, 100));
		for (String path : List.of("other/dir", "../other", "/other")) {
			try {
				resolver.getService("fts:" + path);
				fail("Expected QueryEvaluationException");
			} catch (QueryEvaluationException expected) {
				assertTrue(expected.getCause().getMessage().contains("does not support relative service paths"));
			}
		}
		try (var files = Files.list(baseDir)) {
			assertEquals("a query must not create directories", 0, files.count());
		}
		Files.delete(baseDir);
	}
}
