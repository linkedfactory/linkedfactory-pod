package io.github.linkedfactory.core.rdf4j.fts;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

public final class LuceneFtsIndexRegistry {
	private static final Object LOCK = new Object();
	private static final Map<String, Entry> ENTRIES = new HashMap<>();

	private LuceneFtsIndexRegistry() {
	}

	public static LuceneFtsIndex getOrCreate(String indexDir) throws IOException {
		String key = normalize(indexDir);
		synchronized (LOCK) {
			Entry entry = awaitClosing(key);
			if (entry != null) {
				entry.refCount++;
				return entry.index;
			}
			LuceneFtsIndex created = new LuceneFtsIndex(Path.of(key));
			ENTRIES.put(key, new Entry(created));
			return created;
		}
	}

	public static void release(String indexDir) throws IOException {
		String key = normalize(indexDir);
		LuceneFtsIndex toClose = null;
		synchronized (LOCK) {
			Entry entry = ENTRIES.get(key);
			if (entry == null) {
				return;
			}
			entry.refCount--;
			if (entry.refCount <= 0) {
				entry.closing = true;
				toClose = entry.index;
			}
		}
		if (toClose == null) {
			return;
		}
		try {
			toClose.close();
		} finally {
			synchronized (LOCK) {
				ENTRIES.remove(key);
				LOCK.notifyAll();
			}
		}
	}

	// Blocks reacquisition of a directory whose previous index is mid-close, so a new
	// IndexWriter never races the old one for the same Lucene write lock.
	private static Entry awaitClosing(String key) {
		Entry entry = ENTRIES.get(key);
		while (entry != null && entry.closing) {
			try {
				LOCK.wait();
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				throw new IllegalStateException("Interrupted while waiting for FTS index at " + key + " to close", e);
			}
			entry = ENTRIES.get(key);
		}
		return entry;
	}

	private static String normalize(String indexDir) throws IOException {
		Path path = Path.of(indexDir).toAbsolutePath().normalize();
		Files.createDirectories(path);
		return path.toRealPath().toString();
	}

	private static final class Entry {
		private final LuceneFtsIndex index;
		private int refCount = 1;
		private boolean closing;

		private Entry(LuceneFtsIndex index) {
			this.index = index;
		}
	}
}
