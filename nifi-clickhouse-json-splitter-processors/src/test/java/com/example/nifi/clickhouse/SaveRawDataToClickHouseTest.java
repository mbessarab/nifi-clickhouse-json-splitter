package com.example.nifi.clickhouse;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.nifi.util.MockFlowFile;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SaveRawDataToClickHouseTest {
    private static final String INPUT_JSON = "{\"data\":{\"qwe\":[{\"id\":1},{\"id\":2},{\"id\":3},{\"id\":4},{\"id\":5}]},\"name\":\"name1\"}";

    @Test
    void passwordPropertyIsSensitive() {
        assertTrue(SaveRawDataToClickHouse.CLICKHOUSE_PASSWORD.isSensitive());
    }

    @Test
    void insertsChunkedRowsAndKeepsOriginalFlowFileContent() throws Exception {
        try (RecordingHttpServer server = new RecordingHttpServer(200, "Ok")) {
            final TestRunner runner = newRunner(server);
            runner.setProperty(SaveRawDataToClickHouse.TARGET_TABLE, "test.raw_data");
            runner.setProperty(SaveRawDataToClickHouse.MAX_ROWS_PER_HTTP_REQUEST, "2");
            runner.enqueue(INPUT_JSON.getBytes(StandardCharsets.UTF_8), defaultAttributes());

            runner.run(1);

            runner.assertAllFlowFilesTransferred(SaveRawDataToClickHouse.REL_SUCCESS, 1);
            final MockFlowFile result = runner.getFlowFilesForRelationship(SaveRawDataToClickHouse.REL_SUCCESS).get(0);
            result.assertContentEquals(INPUT_JSON);
            result.assertAttributeEquals("save_raw_data.chunks_count", "3");
            result.assertAttributeEquals("save_raw_data.rows_inserted", "3");
            result.assertAttributeEquals("save_raw_data.target_table", "test.raw_data");
            result.assertAttributeEquals("records_inserted", "3");

            assertEquals(2, server.requests.size());
            assertTrue(server.requests.get(0).query.contains("database=default"));
            assertTrue(server.requests.get(0).query.contains("query="));
            assertEquals("Basic " + Base64.getEncoder().encodeToString("user:secret".getBytes(StandardCharsets.UTF_8)),
                    server.requests.get(0).authorization);

            final List<String> dataContents = new ArrayList<>();
            dataContents.addAll(extractDataContents(server.requests.get(0).body));
            dataContents.addAll(extractDataContents(server.requests.get(1).body));
            assertEquals(List.of(
                    "{\"data\":{\"qwe\":[{\"id\":1},{\"id\":2}]},\"name\":\"name1\"}",
                    "{\"data\":{\"qwe\":[{\"id\":3},{\"id\":4}]},\"name\":\"name1\"}",
                    "{\"data\":{\"qwe\":[{\"id\":5}]},\"name\":\"name1\"}"
            ), dataContents);

            final List<String> createdAtValues = new ArrayList<>();
            createdAtValues.addAll(extractFieldValues(server.requests.get(0).body, "created_at"));
            createdAtValues.addAll(extractFieldValues(server.requests.get(1).body, "created_at"));
            assertEquals(3, createdAtValues.size());
            assertTrue(createdAtValues.stream()
                    .allMatch(value -> value.matches("\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}")));
        }
    }

    @Test
    void insertsOriginalJsonWithoutSplittingWhenSplitAttributesAreMissing() throws Exception {
        try (RecordingHttpServer server = new RecordingHttpServer(200, "Ok")) {
            final TestRunner runner = newRunner(server);
            final Map<String, String> attributes = defaultAttributes();
            attributes.remove("split_array_path");
            attributes.remove("split_chunk_size");
            runner.enqueue(INPUT_JSON.getBytes(StandardCharsets.UTF_8), attributes);

            runner.run(1);

            runner.assertAllFlowFilesTransferred(SaveRawDataToClickHouse.REL_SUCCESS, 1);
            final MockFlowFile result = runner.getFlowFilesForRelationship(SaveRawDataToClickHouse.REL_SUCCESS).get(0);
            result.assertContentEquals(INPUT_JSON);
            result.assertAttributeEquals("save_raw_data.chunks_count", "1");
            result.assertAttributeEquals("save_raw_data.rows_inserted", "1");
            result.assertAttributeEquals("records_inserted", "1");

            assertEquals(1, server.requests.size());
            assertEquals(List.of(INPUT_JSON), extractDataContents(server.requests.get(0).body));
        }
    }

    @Test
    void routesToFailureWhenArrayPathIsMissing() throws Exception {
        try (RecordingHttpServer server = new RecordingHttpServer(200, "Ok")) {
            final TestRunner runner = newRunner(server);
            final Map<String, String> attributes = defaultAttributes();
            attributes.put("split_array_path", "data.missing");
            runner.enqueue(INPUT_JSON.getBytes(StandardCharsets.UTF_8), attributes);

            runner.run(1);

            runner.assertAllFlowFilesTransferred(SaveRawDataToClickHouse.REL_FAILURE, 1);
            final MockFlowFile result = runner.getFlowFilesForRelationship(SaveRawDataToClickHouse.REL_FAILURE).get(0);
            result.assertAttributeExists("save_raw_data.error");
            assertEquals(0, server.requests.size());
        }
    }

    @Test
    void routesToFailureWhenChunkSizeIsInvalid() throws Exception {
        try (RecordingHttpServer server = new RecordingHttpServer(200, "Ok")) {
            final TestRunner runner = newRunner(server);
            final Map<String, String> attributes = defaultAttributes();
            attributes.put("split_chunk_size", "0");
            runner.enqueue(INPUT_JSON.getBytes(StandardCharsets.UTF_8), attributes);

            runner.run(1);

            runner.assertAllFlowFilesTransferred(SaveRawDataToClickHouse.REL_FAILURE, 1);
            assertEquals(0, server.requests.size());
        }
    }

    private TestRunner newRunner(final RecordingHttpServer server) {
        final TestRunner runner = TestRunners.newTestRunner(SaveRawDataToClickHouse.class);
        runner.setProperty(SaveRawDataToClickHouse.CLICKHOUSE_JDBC_URL,
                "jdbc:clickhouse://127.0.0.1:" + server.port + "/default?ssl=false");
        runner.setProperty(SaveRawDataToClickHouse.CLICKHOUSE_USER, "user");
        runner.setProperty(SaveRawDataToClickHouse.CLICKHOUSE_PASSWORD, "secret");
        runner.setProperty(SaveRawDataToClickHouse.CONNECT_TIMEOUT, "5 sec");
        runner.setProperty(SaveRawDataToClickHouse.READ_TIMEOUT, "5 sec");
        runner.setProperty(SaveRawDataToClickHouse.RETRY_BACKOFF, "1 millis");
        runner.setProperty(SaveRawDataToClickHouse.MAX_RETRIES, "0");
        return runner;
    }

    private Map<String, String> defaultAttributes() {
        final Map<String, String> attributes = new HashMap<>();
        attributes.put("split_array_path", "data.qwe");
        attributes.put("split_chunk_size", "2");
        attributes.put("pipeline_execution_id", "11111111-1111-1111-1111-111111111111");
        attributes.put("step_execution_log_id", "22222222-2222-2222-2222-222222222222");
        attributes.put("step_code", "mms_physical_model_clickhouse");
        return attributes;
    }

    private List<String> extractDataContents(final String body) throws Exception {
        return extractFieldValues(body, "data_content");
    }

    private List<String> extractFieldValues(final String body, final String targetFieldName) throws Exception {
        final JsonFactory jsonFactory = new JsonFactory();
        final List<String> result = new ArrayList<>();
        for (final String line : body.split("\\R")) {
            if (line.isBlank()) {
                continue;
            }
            try (JsonParser parser = jsonFactory.createParser(line)) {
                if (parser.nextToken() != JsonToken.START_OBJECT) {
                    throw new IOException("Expected JSON object");
                }
                while (parser.nextToken() != JsonToken.END_OBJECT) {
                    final String fieldName = parser.currentName();
                    parser.nextToken();
                    if (targetFieldName.equals(fieldName)) {
                        result.add(parser.getValueAsString());
                    } else {
                        parser.skipChildren();
                    }
                }
            }
        }
        return result;
    }

    private static final class RecordingHttpServer implements AutoCloseable {
        private final HttpServer server;
        private final ExecutorService executorService;
        private final List<RecordedRequest> requests = new ArrayList<>();
        private final int responseCode;
        private final String responseBody;
        private final int port;

        private RecordingHttpServer(final int responseCode, final String responseBody) throws IOException {
            this.responseCode = responseCode;
            this.responseBody = responseBody;
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            port = server.getAddress().getPort();
            server.createContext("/", this::handle);
            executorService = Executors.newSingleThreadExecutor();
            server.setExecutor(executorService);
            server.start();
        }

        private void handle(final HttpExchange exchange) throws IOException {
            final byte[] bodyBytes = exchange.getRequestBody().readAllBytes();
            requests.add(new RecordedRequest(
                    exchange.getRequestURI().getRawQuery(),
                    exchange.getRequestHeaders().getFirst("Authorization"),
                    new String(bodyBytes, StandardCharsets.UTF_8)));
            final byte[] response = responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(responseCode, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        }

        @Override
        public void close() {
            server.stop(0);
            executorService.shutdownNow();
        }
    }

    private static final class RecordedRequest {
        private final String query;
        private final String authorization;
        private final String body;

        private RecordedRequest(final String query, final String authorization, final String body) {
            this.query = query;
            this.authorization = authorization;
            this.body = body;
        }
    }
}
