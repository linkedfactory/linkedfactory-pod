package io.github.linkedfactory.core.rdf4j;

import net.enilink.komma.core.URI;

import java.util.Set;
import java.util.function.Predicate;

public interface ContextProvider {
	URI getContext();

	/**
	 * Returns the contexts a query without a <code>GRAPH</code> pattern refers to, that is, the context
	 * of the current request and the contexts it imports. It is called in the thread of the request.
	 */
	default Set<URI> getQueriedContexts() {
		return Set.of(getContext());
	}

	/**
	 * Returns a test for the contexts whose values the current request may read. It is called in the
	 * thread of the request, the returned test may be used in other threads of the same query.
	 */
	default Predicate<URI> getReadableContexts() {
		return context -> true;
	}
}
