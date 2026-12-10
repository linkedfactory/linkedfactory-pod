package io.github.linkedfactory.core.rdf4j.fts.config;

import io.github.linkedfactory.core.rdf4j.fts.elastic.HttpFtsSearchService;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.util.Models;
import org.eclipse.rdf4j.sail.config.AbstractDelegatingSailImplConfig;
import org.eclipse.rdf4j.sail.config.SailConfigException;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;

public class FtsSailConfig extends AbstractDelegatingSailImplConfig {
	public static final String CONFIG_NS = "http://linkedfactory.github.io/config/sail/fts#";
	private static final ValueFactory VF = SimpleValueFactory.getInstance();
	private static final IRI BACKEND = VF.createIRI(CONFIG_NS, "backend");
	private static final IRI ENDPOINT = VF.createIRI(CONFIG_NS, "endpoint");
	private static final IRI BULK_PATH = VF.createIRI(CONFIG_NS, "bulkPath");
	private static final IRI SEARCH_PATH = VF.createIRI(CONFIG_NS, "searchPath");
	private static final IRI FAIL_ON_ERROR = VF.createIRI(CONFIG_NS, "failOnError");
	private static final IRI OUTBOX_DIR = VF.createIRI(CONFIG_NS, "outboxDir");
	private static final IRI STORE_IDENTITY = VF.createIRI(CONFIG_NS, "storeIdentity");
	private static final IRI REQUEST_TIMEOUT = VF.createIRI(CONFIG_NS, "requestTimeoutMillis");
	private static final IRI EXCLUDED_MODELS = VF.createIRI(CONFIG_NS, "excludedModels");
	private static final IRI INDEX_DIR = VF.createIRI(CONFIG_NS, "indexDir");
	private static final IRI DEFAULT_LIMIT = VF.createIRI(CONFIG_NS, "defaultLimit");
	private static final IRI DELIVERY_MODE = VF.createIRI(CONFIG_NS, "deliveryMode");

	private String backend = "elastic";
	private String endpoint;
	private String bulkPath = "/fts/bulk";
	private String searchPath = "/fts/_search";
	private List<String> excludedModels = new ArrayList<>();
	private boolean failOnError = true;
	private String outboxDir;
	private String storeIdentity;
	private String indexDir;
	private int defaultLimit = 100;
	private int requestTimeoutMillis = HttpFtsSearchService.DEFAULT_REQUEST_TIMEOUT_MILLIS;
	private String deliveryMode = "async";

	public FtsSailConfig() {
		super(FtsSailFactory.SAIL_TYPE);
	}

	public String getBackend() {
		return backend;
	}

	public void setBackend(String backend) {
		if (backend != null && !backend.isBlank()) {
			this.backend = backend;
		}
	}

	public String getEndpoint() {
		return endpoint;
	}

	public void setEndpoint(String endpoint) {
		this.endpoint = endpoint;
	}

	public String getBulkPath() {
		return bulkPath;
	}

	public void setBulkPath(String bulkPath) {
		if (bulkPath != null && !bulkPath.isBlank()) {
			this.bulkPath = bulkPath;
		}
	}

	public boolean isFailOnError() {
		return failOnError;
	}

	public void setFailOnError(boolean failOnError) {
		this.failOnError = failOnError;
	}

	public String getOutboxDir() {
		return outboxDir;
	}

	public void setOutboxDir(String outboxDir) {
		if (outboxDir != null && !outboxDir.isBlank()) {
			Path path = Path.of(outboxDir.trim()).toAbsolutePath();
			if (!path.isAbsolute()) {
				throw new IllegalArgumentException("fts:outboxDir must be an absolute persistent path: "+ path);
			}
			this.outboxDir = path.normalize().toString();
		}
	}

	public String getStoreIdentity() {
		return storeIdentity;
	}

	public void setStoreIdentity(String storeIdentity) {
		if (storeIdentity != null && !storeIdentity.isBlank()) {
			this.storeIdentity = storeIdentity.trim();
		}
	}

	public String getIndexDir() {
		return indexDir;
	}

	public void setIndexDir(String indexDir) {
		if (indexDir != null && !indexDir.isBlank()) {
			Path path = Path.of(indexDir.trim()).toAbsolutePath();
			if (!path.isAbsolute()) {
				throw new IllegalArgumentException("fts:indexDir must be an absolute persistent path: " + path);
			}
			this.indexDir = path.normalize().toString();
		}
	}

	public String getSearchPath() {
		return searchPath;
	}

	public int getRequestTimeoutMillis() {
		return requestTimeoutMillis;
	}

	public void setRequestTimeoutMillis(int requestTimeoutMillis) {
		if (requestTimeoutMillis <= 0) {
			throw new IllegalArgumentException("fts:requestTimeoutMillis must be positive");
		}
		this.requestTimeoutMillis = requestTimeoutMillis;
	}

	public void setSearchPath(String searchPath) {
		if (searchPath != null && !searchPath.isBlank()) {
			this.searchPath = searchPath;
		}
	}

	public List<String> getExcludedModels() {
		return excludedModels;
	}

	public void setExcludedModels(List<String> excludedModels) {
		this.excludedModels.clear();
		if (excludedModels == null) {
			return;
		}
		Set<String> uniqueModels = new LinkedHashSet<>();
		for (String excludedModel : excludedModels) {
			if (excludedModel != null && !excludedModel.isBlank()) {
				uniqueModels.add(excludedModel.trim());
			}
		}
		this.excludedModels.addAll(uniqueModels);
	}

	public int getDefaultLimit() {
		return defaultLimit;
	}

	public void setDefaultLimit(int defaultLimit) {
		this.defaultLimit = Math.max(defaultLimit, 1);
	}

	public String getDeliveryMode() {
		return deliveryMode;
	}

	public void setDeliveryMode(String deliveryMode) {
		if (deliveryMode == null || deliveryMode.isBlank()) {
			return;
		}
		String normalized = deliveryMode.trim().toLowerCase(Locale.ROOT);
		if (!"async".equals(normalized) && !"sync".equals(normalized)) {
			throw new IllegalArgumentException("fts:deliveryMode must be 'async' or 'sync': " + deliveryMode);
		}
		this.deliveryMode = normalized;
	}

	@Override
	public Resource export(Model model) {
		Resource implNode = super.export(model);
		if (backend != null && !backend.isBlank()) {
			model.add(implNode, BACKEND, VF.createLiteral(backend));
		}
		if (endpoint != null && !endpoint.isBlank()) {
			model.add(implNode, ENDPOINT, VF.createLiteral(endpoint));
		}
		if (bulkPath != null && !bulkPath.isBlank()) {
			model.add(implNode, BULK_PATH, VF.createLiteral(bulkPath));
		}
		if (searchPath != null && !searchPath.isBlank()) {
			model.add(implNode, SEARCH_PATH, VF.createLiteral(searchPath));
		}
		if(excludedModels != null && !excludedModels.isEmpty()) {
			for (String modelUri : excludedModels) {
				model.add(implNode, EXCLUDED_MODELS, VF.createIRI(modelUri));
			}
		}
		model.add(implNode, FAIL_ON_ERROR, VF.createLiteral(failOnError));
		if (outboxDir != null) {
			model.add(implNode, OUTBOX_DIR, VF.createLiteral(outboxDir));
		}
		if (storeIdentity != null) {
			model.add(implNode, STORE_IDENTITY, VF.createLiteral(storeIdentity));
		}
		model.add(implNode, REQUEST_TIMEOUT, VF.createLiteral(requestTimeoutMillis));
		if (indexDir != null) {
			model.add(implNode, INDEX_DIR, VF.createLiteral(indexDir));
		}
		model.add(implNode, DEFAULT_LIMIT, VF.createLiteral(defaultLimit));
		model.add(implNode, DELIVERY_MODE, VF.createLiteral(deliveryMode));
		return implNode;
	}

	@Override
	public void parse(Model model, Resource implNode) throws SailConfigException {
		super.parse(model, implNode);

		Optional<Literal> backendLiteral = Models.objectLiteral(model.filter(implNode, BACKEND, null));
		backendLiteral.ifPresent(literal -> backend = literal.getLabel());

		Optional<Literal> endpointLiteral = Models.objectLiteral(model.filter(implNode, ENDPOINT, null));
		endpointLiteral.ifPresent(literal -> endpoint = literal.getLabel());

		Optional<Literal> bulkPathLiteral = Models.objectLiteral(model.filter(implNode, BULK_PATH, null));
		bulkPathLiteral.ifPresent(literal -> bulkPath = literal.getLabel());

		Optional<Literal> searchPathLiteral = Models.objectLiteral(model.filter(implNode, SEARCH_PATH, null));
		searchPathLiteral.ifPresent(literal -> searchPath = literal.getLabel());

		List<String> parsedExcludedModels = new ArrayList<>();
		model.filter(implNode, EXCLUDED_MODELS, null).objects().forEach(value -> {
			if (value instanceof IRI) {
				parsedExcludedModels.add(value.stringValue());
			}
		});
		setExcludedModels(parsedExcludedModels);

		Optional<Literal> failOnErrorLiteral = Models.objectLiteral(model.filter(implNode, FAIL_ON_ERROR, null));
		if (failOnErrorLiteral.isPresent()) {
			try {
				failOnError = failOnErrorLiteral.get().booleanValue();
			} catch (IllegalArgumentException e) {
				throw new SailConfigException("Invalid boolean for fts:failOnError", e);
			}
		}

		Optional<Literal> outboxDirLiteral = Models.objectLiteral(model.filter(implNode, OUTBOX_DIR, null));
		if (outboxDirLiteral.isPresent()) {
			try {
				setOutboxDir(outboxDirLiteral.get().getLabel());
			} catch (IllegalArgumentException e) {
				throw new SailConfigException("Invalid absolute path for fts:outboxDir", e);
			}
		}

		Optional<Literal> storeIdentityLiteral = Models.objectLiteral(model.filter(implNode, STORE_IDENTITY, null));
		if (storeIdentityLiteral.isPresent()) {
			setStoreIdentity(storeIdentityLiteral.get().getLabel());
		}

		Optional<Literal> timeoutLiteral = Models.objectLiteral(model.filter(implNode, REQUEST_TIMEOUT, null));
		if (timeoutLiteral.isPresent()) {
			try {
				setRequestTimeoutMillis(timeoutLiteral.get().intValue());
			} catch (IllegalArgumentException e) {
				throw new SailConfigException("Invalid positive integer for fts:requestTimeoutMillis", e);
			}
		}

		Optional<Literal> indexDirLiteral = Models.objectLiteral(model.filter(implNode, INDEX_DIR, null));
		indexDirLiteral.ifPresent(literal -> indexDir = literal.getLabel());

		Optional<Literal> defaultLimitLiteral = Models.objectLiteral(model.filter(implNode, DEFAULT_LIMIT, null));
		if (defaultLimitLiteral.isPresent()) {
			try {
				defaultLimit = Math.max(defaultLimitLiteral.get().intValue(), 1);
			} catch (IllegalArgumentException e) {
				throw new SailConfigException("Invalid integer for fts:defaultLimit", e);
			}
		}

		Optional<Literal> deliveryModeLiteral = Models.objectLiteral(model.filter(implNode, DELIVERY_MODE, null));
		if (deliveryModeLiteral.isPresent()) {
			try {
				setDeliveryMode(deliveryModeLiteral.get().getLabel());
			} catch (IllegalArgumentException e) {
				throw new SailConfigException("Invalid fts:deliveryMode", e);
			}
		}
	}
}
