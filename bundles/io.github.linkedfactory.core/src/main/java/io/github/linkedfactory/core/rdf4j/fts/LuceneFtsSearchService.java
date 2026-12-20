package io.github.linkedfactory.core.rdf4j.fts;

import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.StreamSupport;

public class LuceneFtsSearchService implements FtsSearchService {
	private final LuceneFtsIndex index;
	private final String registryKey;
	// Set only while an update or a rebuild is applied; coordinators serialize both.
	private Set<String> transactionsToRecord;
	private boolean rebuilding;

	public LuceneFtsSearchService(LuceneFtsIndex index) {
		this(index, null);
	}

	public LuceneFtsSearchService(LuceneFtsIndex index, String registryKey) {
		this.index = index;
		this.registryKey = registryKey;
	}

	@Override
	public void addRemoveStatements(Set<Statement> added, Set<Statement> removed) throws IOException {
		index.applyAddRemove(entries(added), entries(removed));
	}

	@Override
	public void clearContexts(Resource... contexts) throws IOException {
		if (contexts == null) {
			return;
		}
		Set<String> contextValues = new LinkedHashSet<>();
		for (Resource context : contexts) {
			if (context != null) {
				contextValues.add(context.stringValue());
			}
		}
		index.clearContexts(contextValues);
	}

	@Override
	public void clear() throws IOException {
		index.clearAll();
	}

	@Override
	public void commit() throws IOException {
		if (rebuilding) {
			index.commitComplete(transactionsToRecord);
		} else if (transactionsToRecord == null) {
			index.commit();
		} else {
			index.commit(transactionsToRecord);
		}
	}

	@Override
	public void apply(FtsIndexUpdate update, Set<String> appliedTransactions) throws FtsIndexUpdateException {
		transactionsToRecord = appliedTransactions;
		try {
			apply(update);
		} finally {
			transactionsToRecord = null;
		}
	}

	@Override
	public boolean requiresRebuild() {
		return !index.isComplete();
	}

	@Override
	public void rebuild(FtsIndexUpdate update, Set<String> appliedTransactions) throws FtsIndexUpdateException {
		index.markIncomplete();
		rebuilding = true;
		transactionsToRecord = appliedTransactions;
		try {
			apply(update);
		} finally {
			transactionsToRecord = null;
			rebuilding = false;
		}
	}

	@Override
	public boolean supportsBatches() {
		return true;
	}

	/** Applies all updates with one Lucene commit, whose fsyncs dominate the cost of small updates. */
	@Override
	public void applyBatch(List<FtsIndexUpdate> updates) throws FtsIndexUpdateException {
		if (updates.isEmpty()) {
			return;
		}
		if (updates.size() == 1) {
			apply(updates.get(0));
			return;
		}
		FtsIndexUpdate first = updates.get(0);
		FtsIndexUpdate last = updates.get(updates.size() - 1);
		// Each update's operations are opened only when the previous update has been consumed.
		Iterable<FtsIndexOperation> operations = () -> updates.stream()
				.flatMap(update -> StreamSupport.stream(update.operations().spliterator(), false))
				.iterator();
		apply(new FtsIndexUpdate(first.transactionId() + ".." + last.transactionId(), last.sequence(), operations));
	}

	@Override
	public Set<String> appliedTransactions() {
		return index.appliedTransactions();
	}

	@Override
	public void ensureWritable() throws IOException {
		index.ensureWritable();
	}

	@Override
	public void close() throws IOException {
		if (registryKey != null) {
			LuceneFtsIndexRegistry.release(registryKey);
		}
	}

	private static Map<LuceneFtsIndex.Key, List<LuceneFtsIndex.Entry>> entries(Set<Statement> statements) {
		Map<LuceneFtsIndex.Key, List<LuceneFtsIndex.Entry>> entries = new LinkedHashMap<>();
		for (Statement statement : statements) {
			if (statement.getObject() instanceof Literal literal) {
				var key = new LuceneFtsIndex.Key(statement.getSubject().stringValue(),
						statement.getContext() == null ? null : statement.getContext().stringValue());
				entries.computeIfAbsent(key, k -> new ArrayList<>()).add(new LuceneFtsIndex.Entry(
						statement.getPredicate().stringValue(),
						literal.getLabel(),
						literal.getLanguage().orElse(null),
						literal.getDatatype() == null ? null : literal.getDatatype().stringValue()));
			}
		}
		return entries;
	}
}
