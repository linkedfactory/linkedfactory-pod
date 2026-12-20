package io.github.linkedfactory.core.rdf4j.fts;

public interface FtsSearchBackendFactory {
	String backendType();

	/** Returns whether a service IRI such as {@code fts:relative/path} may select another endpoint. */
	default boolean supportsRelativeServicePaths() {
		return true;
	}

	FtsSearchBackend create(FtsFederatedServiceConfig config) throws Exception;
}
