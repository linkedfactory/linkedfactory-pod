package io.github.linkedfactory.service.config;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.AppConfigurationEntry.LoginModuleControlFlag;

import org.junit.Assert;
import org.junit.Test;

import net.enilink.commons.util.Pair;
import net.enilink.komma.core.IGraph;
import net.enilink.komma.core.ILiteral;
import net.enilink.komma.core.IStatement;
import net.enilink.komma.core.LinkedHashGraph;
import net.enilink.komma.core.visitor.IDataVisitor;
import net.enilink.komma.model.ModelUtil;
import net.enilink.platform.core.ConfigVocabulary;
import net.enilink.platform.core.jaas.LoginConfiguration;

/**
 * Checks the platform configurations that Pod ships.
 */
public class PlatformConfigurationFilesTest {
	static final List<Path> FILES = List.of(
			Path.of("../../configurations/default.ttl"),
			Path.of("../../configurations/default-with-search.ttl"),
			Path.of("../../server/src/main/resources/workspace/config.ttl"));

	static IGraph read(Path file) throws Exception {
		IGraph graph = new LinkedHashGraph();
		try (InputStream in = Files.newInputStream(file)) {
			ModelUtil.readData(in, file.toUri().toString(), "text/turtle", new IDataVisitor<Void>() {
				@Override
				public Void visitBegin() {
					return null;
				}

				@Override
				public Void visitEnd() {
					return null;
				}

				@Override
				public Void visitStatement(IStatement stmt) {
					graph.add(stmt);
					return null;
				}
			});
		}
		return graph;
	}

	@Test
	public void testLoginMethod() throws Exception {
		for (Path file : FILES) {
			LoginConfiguration configuration = new LoginConfiguration(read(file), name -> Optional.empty());
			Assert.assertEquals(file.toString(), List.of(new Pair<>("LinkedFactory-POD", "LinkedFactory-POD")),
					configuration.getLoginMethods());

			AppConfigurationEntry[] entries = configuration.getAppConfigurationEntry("LinkedFactory-POD");
			Assert.assertEquals(file.toString(), 1, entries.length);
			Assert.assertEquals(file.toString(), LoginModuleControlFlag.REQUIRED, entries[0].getControlFlag());
			Map<String, ?> options = entries[0].getOptions();
			Assert.assertEquals(file.toString(), "enilink",
					options.get("net.enilink.platform.core.jaas.DelegatingLoginModule.module"));
			Assert.assertEquals("Login with name and password needs the standalone mode: " + file, "standalone",
					options.get("mode"));
		}
	}

	@Test
	public void testQueryTimeout() throws Exception {
		for (Path file : FILES) {
			Object timeout = read(file).filter(ConfigVocabulary.NAMESPACE_URI, ConfigVocabulary.QUERY_TIMEOUT, null)
					.objectValue();
			Assert.assertTrue("No query timeout in the namespace of eniLINK: " + file, timeout instanceof ILiteral);
			Assert.assertTrue(file.toString(), Long.parseLong(((ILiteral) timeout).getLabel()) > 0);
		}
	}

	@Test
	public void testBearerTokensDisabled() throws Exception {
		for (Path file : FILES) {
			LoginConfiguration configuration = new LoginConfiguration(read(file), name -> Optional.empty());
			Assert.assertEquals("The commented example must not enable bearer tokens: " + file, Optional.empty(),
					configuration.getBearerEntry());
		}
	}
}
