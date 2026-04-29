package com.example.nifi.clickhouse;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JsonPayloadSplitterTest {
    @TempDir
    Path tempDir;

    private final JsonPayloadSplitter splitter = new JsonPayloadSplitter();

    @Test
    void splitsNestedArrayAndKeepsOuterStructure() throws Exception {
        final Path file = writeJson("{\"data\":{\"qwe\":[{\"id\":1},{\"id\":2},{\"id\":3}]},\"name\":\"name1\"}");
        final List<String> path = JsonPayloadSplitter.parseDotPath("data.qwe");

        assertEquals(3, splitter.countArrayElements(file, path));
        assertEquals("{\"data\":{\"qwe\":[{\"id\":1},{\"id\":2}]},\"name\":\"name1\"}", writeChunk(file, path, 0, 2));
        assertEquals("{\"data\":{\"qwe\":[{\"id\":3}]},\"name\":\"name1\"}", writeChunk(file, path, 2, 3));
    }

    @Test
    void writesEmptyArrayChunk() throws Exception {
        final Path file = writeJson("{\"data\":{\"qwe\":[]},\"name\":\"name1\"}");
        final List<String> path = JsonPayloadSplitter.parseDotPath("data.qwe");

        assertEquals(0, splitter.countArrayElements(file, path));
        assertEquals("{\"data\":{\"qwe\":[]},\"name\":\"name1\"}", writeChunk(file, path, 0, 0));
    }

    @Test
    void failsWhenPathDoesNotPointToArray() throws Exception {
        final Path file = writeJson("{\"data\":{\"qwe\":{\"id\":1}},\"name\":\"name1\"}");
        final List<String> path = JsonPayloadSplitter.parseDotPath("data.qwe");

        assertThrows(Exception.class, () -> splitter.countArrayElements(file, path));
    }

    @Test
    void handlesLargePayloadWithoutKeepingAFullChunkModel() throws Exception {
        final StringBuilder json = new StringBuilder("{\"data\":{\"qwe\":[");
        for (int i = 0; i < 2_000; i++) {
            if (i > 0) {
                json.append(',');
            }
            json.append("{\"id\":").append(i).append(",\"name\":\"item-").append(i).append("\"}");
        }
        json.append("]},\"name\":\"large\"}");

        final Path file = writeJson(json.toString());
        final List<String> path = JsonPayloadSplitter.parseDotPath("data.qwe");

        assertEquals(2_000, splitter.countArrayElements(file, path));
        assertEquals("{\"data\":{\"qwe\":[{\"id\":1998,\"name\":\"item-1998\"},{\"id\":1999,\"name\":\"item-1999\"}]},\"name\":\"large\"}",
                writeChunk(file, path, 1_998, 2_000));
    }

    private Path writeJson(final String json) throws Exception {
        final Path file = tempDir.resolve("payload.json");
        Files.write(file, json.getBytes(StandardCharsets.UTF_8));
        return file;
    }

    private String writeChunk(final Path file, final List<String> path, final int fromInclusive, final int toExclusive)
            throws Exception {
        final ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        splitter.writeChunk(file, path, fromInclusive, toExclusive, outputStream);
        return outputStream.toString(StandardCharsets.UTF_8.name());
    }
}
