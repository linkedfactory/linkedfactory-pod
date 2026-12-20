package io.github.linkedfactory.core.rdf4j;

import com.google.inject.Binding;
import com.google.inject.Key;
import io.github.linkedfactory.core.kvin.Kvin;
import io.github.linkedfactory.core.kvin.http.KvinHttp;
import io.github.linkedfactory.core.rdf4j.aas.AasFederatedService;
import io.github.linkedfactory.core.rdf4j.common.BaseFederatedServiceResolver;
import io.github.linkedfactory.core.rdf4j.fts.FtsFederatedServiceConfig;
import io.github.linkedfactory.core.rdf4j.fts.FtsFederatedServiceResolver;
import io.github.linkedfactory.core.rdf4j.fts.FtsSail;
import io.github.linkedfactory.core.rdf4j.io.SPARQLResultsParquetWriterFactory;
import io.github.linkedfactory.core.rdf4j.kvin.KvinFederatedService;
import io.github.linkedfactory.core.rdf4j.kvin.functions.DateTimeFunction;
import net.enilink.komma.core.URI;
import net.enilink.komma.model.IModelSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.algebra.evaluation.federation.AbstractFederatedServiceResolver;
import org.eclipse.rdf4j.query.algebra.evaluation.federation.FederatedService;
import org.eclipse.rdf4j.query.algebra.evaluation.federation.FederatedServiceResolverClient;
import org.eclipse.rdf4j.query.algebra.evaluation.function.FunctionRegistry;
import org.eclipse.rdf4j.query.resultio.TupleQueryResultWriterRegistry;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.Sail;
import org.eclipse.rdf4j.sail.StackableSail;
import org.osgi.service.component.annotations.*;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Predicate;

@Component
public class FederatedServiceComponent {
	private static ExecutorService executorService;
	IModelSet ms;
	Kvin kvin;
	AbstractFederatedServiceResolver serviceResolver;
	AbstractFederatedServiceResolver ftsServiceResolver;
	@Reference(cardinality = ReferenceCardinality.OPTIONAL)
	volatile ContextProvider contextProvider;

	public static synchronized ExecutorService getExecutorService() {
		if (executorService == null) {
			executorService = Executors.newCachedThreadPool();
			Runtime.getRuntime().addShutdownHook(new Thread(() -> {
				if (executorService != null) {
					executorService.shutdown();
				}
			}));
		}
		return executorService;
	}

	@Activate
	void activate() {
		// register Parquet SPARQL result writer
		TupleQueryResultWriterRegistry.getInstance().add(new SPARQLResultsParquetWriterFactory());

		// add custom SPARQL functions
		FunctionRegistry.getInstance().add(new DateTimeFunction());

		IModelSet.Internal msInternal = (IModelSet.Internal) ms;
		Binding<Repository> repositoryBinding = msInternal.getInjector().getExistingBinding(Key.get(Repository.class));
		if (repositoryBinding != null) {
			final Repository repository = repositoryBinding.getProvider().get();
			if (repository instanceof FederatedServiceResolverClient) {
				ContextProvider currentProvider = new ContextProvider() {
					@Override
					public URI getContext() {
						return currentContext();
					}

					@Override
					public Set<URI> getQueriedContexts() {
						ContextProvider provider = contextProvider;
						return provider == null ? Set.of(Kvin.DEFAULT_CONTEXT) : provider.getQueriedContexts();
					}

					@Override
					public Predicate<URI> getReadableContexts() {
						ContextProvider provider = contextProvider;
						return provider == null ? context -> true : provider.getReadableContexts();
					}
				};
				ftsServiceResolver = new FtsFederatedServiceResolver(readFtsFederatedConfig(repository), currentProvider);
				serviceResolver = new BaseFederatedServiceResolver() {
					@Override
					protected FederatedService createService(String serviceUrl)
							throws QueryEvaluationException {
						if (serviceUrl.startsWith("aas-api:")) {
							return new AasFederatedService(serviceUrl.replaceFirst("^aas-api:", ""), this::getExecutorService);
						} else if (serviceUrl.equals("kvin:")) {
							return new KvinFederatedService(kvin, this::getExecutorService, currentProvider, false);
						} else if (getKvinServiceUrl(serviceUrl).isPresent()) {
							String url = getKvinServiceUrl(serviceUrl).get();
							// the remote endpoint checks the access to its contexts itself
							return new KvinFederatedService(new KvinHttp(url), this::getExecutorService,
									FederatedServiceComponent.this::currentContext, true);
						} else if (serviceUrl.startsWith("fts:")) {
							return ftsServiceResolver.getService(serviceUrl);
						}
						return null;
					}
				};
				((FederatedServiceResolverClient) repository).setFederatedServiceResolver(serviceResolver);
			}
		}
	}

	@Deactivate
	void deactivate() {
		if (serviceResolver != null) {
			serviceResolver.shutDown();
			serviceResolver = null;
		}
		if (ftsServiceResolver != null) {
			ftsServiceResolver.shutDown();
			ftsServiceResolver = null;
		}
	}

	private URI currentContext() {
		return contextProvider == null ? Kvin.DEFAULT_CONTEXT : contextProvider.getContext();
	}

	private Optional<String> getKvinServiceUrl(String serviceUrl) {
		Optional<String> url = Optional.empty();
		if (serviceUrl.startsWith("kvin:")) {
			url = Optional.of(serviceUrl.replace("kvin:", ""));
		}
		return url;
	}

	private FtsFederatedServiceConfig readFtsFederatedConfig(Repository repository) {
		if (repository instanceof SailRepository sailRepository) {
			FtsSail ftsSail = findSailOfType(sailRepository.getSail(), FtsSail.class);
			if (ftsSail != null) {
				return ftsSail.getFederatedServiceConfig();
			}
		}
		return FtsFederatedServiceConfig.defaults();
	}

	private <T> T findSailOfType(Sail sail, Class<T> type) {
		if (type.isInstance(sail)) {
			return type.cast(sail);
		}
		if (sail instanceof StackableSail stackableSail && stackableSail.getBaseSail() != null) {
			return findSailOfType(stackableSail.getBaseSail(), type);
		}
		return null;
	}

	@Reference
	void setModelSet(IModelSet ms) {
		this.ms = ms;
	}

	@Reference
	void setKvin(Kvin kvin) {
		this.kvin = kvin;
	}
}
