package io.github.linkedfactory.core.rdf4j;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Guice;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import net.enilink.komma.core.*;
import net.enilink.komma.core.visitor.IDataVisitor;
import net.enilink.komma.model.*;
import net.enilink.vocab.owl.Restriction;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class KvinModelSetTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private HttpServer server;

    @Test
    public void testBasicConfig() {
        assertModelCreated("/kvin-modelset-config.ttl");
    }

    @Test
    public void testSearchConfig() throws IOException {
        setUp();
        assertModelCreated("/kvin-modelset-config-with-search.ttl");
        if (server != null) {
            server.stop(0);
        }
    }

    private void assertModelCreated(String configPath) {

        // create configuration and a model set factory
        KommaModule module = ModelPlugin.createModelSetModule(getClass().getClassLoader());
        IModelSetFactory factory = Guice.createInjector(new ModelSetModule(module)).getInstance(IModelSetFactory.class);

        IGraph config = new LinkedHashGraph();
        ModelUtil.readData(getClass().getResourceAsStream(configPath), null,
                "text/turtle", new IDataVisitor<Object>() {
                    @Override
                    public Object visitBegin() {
                        return null;
                    }

                    @Override
                    public Object visitEnd() {
                        return null;
                    }

                    @Override
                    public Object visitStatement(IStatement stmt) {
                        return config.add(stmt);
                    }
                });

        IModelSet modelSet = factory.createModelSet(URIs.createURI("urn:enilink:data"), config);
        Assert.assertTrue(modelSet.createModel(URIs.createURI("test:model"))
                .getManager().create(Restriction.class) instanceof Restriction);
        modelSet.dispose();
    }

    private void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(9222), 0);
        server.createContext("/_bulk", this::handleRequest);
        server.createContext("/_search", this::handleRequest);
        server.start();
    }

    private void handleRequest(HttpExchange exchange) throws IOException {
        byte[] response;
        if (exchange.getRequestURI().getPath().endsWith("/_bulk")) {
            String requestBody;
            try (InputStream in = exchange.getRequestBody()) {
                requestBody = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            List<Map<String, Object>> items = new ArrayList<>();
            for (String line : requestBody.lines().toList()) {
                JsonNode action = MAPPER.readTree(line);
                if (action.isObject() && action.size() == 1) {
                    String operation = action.fieldNames().next();
                    if ("index".equals(operation) || "delete".equals(operation)) {
                        items.add(Map.of(operation, Map.of(
                                "_id", action.path(operation).path("_id").asText(),
                                "status", "index".equals(operation) ? 201 : 200)));
                    }
                }
            }
            response = MAPPER.writeValueAsBytes(Map.of("errors", false, "items", items));
        } else {
            response = "{\"hits\":{\"total\":{\"value\":0,\"relation\":\"eq\"},\"hits\":[]}}"
                    .getBytes(StandardCharsets.UTF_8);
        }
        exchange.sendResponseHeaders(200, response.length);
        exchange.getResponseBody().write(response);
        exchange.close();
    }

}
