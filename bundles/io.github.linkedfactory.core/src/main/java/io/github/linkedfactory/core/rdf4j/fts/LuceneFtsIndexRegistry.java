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
			if (entry == null || entry.closeFailure != null) {
				return;
			}
			entry.refCount--;
			// Only the release that first drives refCount to zero may close: an extra,
			// unmatched release() call must not re-trigger close() on an entry that is
			// already closing or closed.
			if (entry.refCount <= 0 && !entry.closing) {
				entry.closing = true;
				toClose = entry.index;
			}
		}
		if (toClose == null) {
			return;
		}
		try {
			toClose.close();
		} catch (Exception e) {
			// close() failed partway through (searcherManager/writer/directory are each
			// closed in sequence), so whether the Lucene write lock was released is unknown.
			// Keep the entry registered so no later acquisition can race it; fail that
			// acquisition fast instead of silently reopening a possibly still-locked directory.
			synchronized (LOCK) {
				ENTRIES.get(key).closeFailure = e;
				LOCK.notifyAll();
			}
			throw e;
		}
		synchronized (LOCK) {
			ENTRIES.remove(key);
			LOCK.notifyAll();
		}
	}

	// Blocks reacquisition of a directory whose previous index is mid-close, so a new
	// IndexWriter never races the old one for the same Lucene write lock.
	private static Entry awaitClosing(String key) throws IOException {
		Entry entry = ENTRIES.get(key);
		while (entry != null && entry.closing) {
			if (entry.closeFailure != null) {
				throw new IOException("FTS index at " + key
						+ " failed to close and its Lucene write lock state is unknown; restart the process before reusing this directory",
						entry.closeFailure);
			}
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
		private Exception closeFailure;

		private Entry(LuceneFtsIndex index) {
			this.index = index;
		}
	}
}
