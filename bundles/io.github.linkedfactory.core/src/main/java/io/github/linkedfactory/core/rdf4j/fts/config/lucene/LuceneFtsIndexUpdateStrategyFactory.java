package io.github.linkedfactory.core.rdf4j.fts.config.lucene;

import io.github.linkedfactory.core.rdf4j.fts.FtsIndexUpdateStrategy;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsIndexRegistry;
import io.github.linkedfactory.core.rdf4j.fts.LuceneFtsSearchService;
import io.github.linkedfactory.core.rdf4j.fts.LuceneSearchBackendFactory;
import io.github.linkedfactory.core.rdf4j.fts.config.FtsIndexUpdateStrategyFactory;
import io.github.linkedfactory.core.rdf4j.fts.config.FtsSailConfig;
import org.eclipse.rdf4j.sail.config.SailConfigException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.UUID;

/** Service provider for the embedded Lucene update strategy. */
public final class LuceneFtsIndexUpdateStrategyFactory implements FtsIndexUpdateStrategyFactory {
	@Override
	public String backendType() {
		return LuceneSearchBackendFactory.BACKEND_TYPE;
	}

	@Override
	public FtsIndexUpdateStrategy create(FtsSailConfig config) throws SailConfigException {
		if (config.getIndexDir() == null || config.getIndexDir().isBlank()) {
			throw new SailConfigException("The lucene FTS backend requires fts:indexDir");
		}
		String indexDir = config.getIndexDir();
		validateWritableDirectory(indexDir);
		try {
			return new LuceneFtsSearchService(LuceneFtsIndexRegistry.getOrCreate(indexDir), indexDir);
		} catch (Exception e) {
			throw new SailConfigException(
					"Unable to initialize embedded Lucene FTS index at " + indexDir, e);
		}
	}

	private static void validateWritableDirectory(String indexDir) throws SailConfigException {
		Path path = Path.of(indexDir);
		Path probe = path.resolve(".fts-lucene-write-check-" + UUID.randomUUID());
		try {
			Files.createDirectories(path);
			Files.writeString(probe, "fts", StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW,
					StandardOpenOption.WRITE);
		} catch (IOException e) {
			throw new SailConfigException("fts:indexDir must be a writable directory: " + indexDir, e);
		} finally {
			try {
				Files.deleteIfExists(probe);
			} catch (IOException ignored) {
			}
		}
	}
}
