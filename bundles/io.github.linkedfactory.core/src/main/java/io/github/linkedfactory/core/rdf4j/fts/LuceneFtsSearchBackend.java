package io.github.linkedfactory.core.rdf4j.fts;

import java.util.List;

public class LuceneFtsSearchBackend implements FtsSearchBackend {
	private final LuceneFtsIndex index;
	private final String registryKey;
	private final int defaultLimit;

	public LuceneFtsSearchBackend(LuceneFtsIndex index) {
		this(index, null, FtsFederatedServiceConfig.DEFAULT_LIMIT);
	}

	public LuceneFtsSearchBackend(LuceneFtsIndex index, String registryKey, int defaultLimit) {
		this.index = index;
		this.registryKey = registryKey;
		this.defaultLimit = Math.max(defaultLimit, 1);
	}

	@Override
	public List<FtsSearchHit> search(FtsSearchRequest request) throws Exception {
		return index.search(request, defaultLimit);
	}

	@Override
	public void close() throws Exception {
		if (registryKey != null) {
			LuceneFtsIndexRegistry.release(registryKey);
		}
	}
}
