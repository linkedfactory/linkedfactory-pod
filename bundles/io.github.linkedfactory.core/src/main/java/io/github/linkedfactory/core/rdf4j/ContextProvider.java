package io.github.linkedfactory.core.rdf4j;

import net.enilink.komma.core.URI;

import java.util.function.Predicate;

public interface ContextProvider {
	URI getContext();

	/**
	 * Returns a test for the contexts whose values the current request may read. It is called in the
	 * thread of the request, the returned test may be used in other threads of the same query.
	 */
	default Predicate<URI> getReadableContexts() {
		return context -> true;
	}
}
