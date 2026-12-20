package io.github.linkedfactory.core.rdf4j.fts;

public class LuceneSearchBackendFactory implements FtsSearchBackendFactory {
	public static final String BACKEND_TYPE = "lucene";

	@Override
	public String backendType() {
		return BACKEND_TYPE;
	}

	/** The endpoint is a local directory, which a query must not be able to choose or create. */
	@Override
	public boolean supportsRelativeServicePaths() {
		return false;
	}

	@Override
	public FtsSearchBackend create(FtsFederatedServiceConfig config) throws Exception {
		String indexDir = config.getEndpoint();
		LuceneFtsIndex index = LuceneFtsIndexRegistry.getOrCreate(indexDir);
		return new LuceneFtsSearchBackend(index, indexDir, config.getDefaultLimit());
	}
}
