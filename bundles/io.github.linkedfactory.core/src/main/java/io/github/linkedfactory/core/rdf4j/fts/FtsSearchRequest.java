package io.github.linkedfactory.core.rdf4j.fts;

import java.util.Set;

public class FtsSearchRequest {
	private final String keywords;
	private final String field;
	private final int limit;
	private final Double boost;
	private final boolean includeSnippet;
	private final String iriFilter;
	private final Set<String> contexts;

	public FtsSearchRequest(String keywords, String field, int limit, Double boost, boolean includeSnippet, String iriFilter) {
		this(keywords, field, limit, boost, includeSnippet, iriFilter, null);
	}

	public FtsSearchRequest(String keywords, String field, int limit, Double boost, boolean includeSnippet, String iriFilter,
			Set<String> contexts) {
		this.keywords = keywords;
		this.field = field;
		this.limit = limit;
		this.boost = boost;
		this.includeSnippet = includeSnippet;
		this.iriFilter = iriFilter;
		this.contexts = contexts == null ? null : Set.copyOf(contexts);
	}

	public String getKeywords() {
		return keywords;
	}

	public String getField() {
		return field;
	}

	public int getLimit() {
		return limit;
	}

	public Double getBoost() {
		return boost;
	}

	public boolean isIncludeSnippet() {
		return includeSnippet;
	}

	public String getIriFilter() {
		return iriFilter;
	}

	/**
	 * Returns the contexts (models) to search, or null to search all statements. An empty set matches nothing.
	 */
	public Set<String> getContexts() {
		return contexts;
	}
}
