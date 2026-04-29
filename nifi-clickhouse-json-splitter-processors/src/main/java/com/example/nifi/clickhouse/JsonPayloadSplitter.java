package com.example.nifi.clickhouse;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Потоковый разбор большого JSON-файла и выборка участка массива по dot-path без построения полного документа в памяти.
 * При записи чанка исходный файл читается заново; генератор воспроизводит объект с тем же деревом ключей и обрезанным массивом.
 */
final class JsonPayloadSplitter {
    private final JsonFactory jsonFactory;

    JsonPayloadSplitter() {
        jsonFactory = new JsonFactory();
        jsonFactory.configure(JsonGenerator.Feature.AUTO_CLOSE_TARGET, false);
    }

    int countArrayElements(final Path jsonFile, final List<String> targetPath) throws IOException {
        try (JsonParser parser = jsonFactory.createParser(jsonFile.toFile())) {
            final JsonToken firstToken = parser.nextToken();
            if (firstToken == null) {
                throw new IOException("FlowFile content is empty");
            }
            final Integer count = countInValue(parser, Collections.emptyList(), targetPath);
            if (count == null) {
                throw new IOException("JSON array path was not found: " + String.join(".", targetPath));
            }
            return count;
        }
    }

    void writeChunk(final Path jsonFile, final List<String> targetPath, final int fromInclusive,
                    final int toExclusive, final OutputStream outputStream) throws IOException {
        try (JsonParser parser = jsonFactory.createParser(jsonFile.toFile());
             JsonGenerator generator = jsonFactory.createGenerator(outputStream)) {
            final JsonToken firstToken = parser.nextToken();
            if (firstToken == null) {
                throw new IOException("FlowFile content is empty");
            }
            final boolean found = copyValue(parser, generator, Collections.emptyList(), targetPath, fromInclusive, toExclusive);
            if (!found) {
                throw new IOException("JSON array path was not found: " + String.join(".", targetPath));
            }
            generator.flush();
        }
    }

    static List<String> parseDotPath(final String path) {
        if (path == null || path.trim().isEmpty()) {
            throw new IllegalArgumentException("split array path is empty");
        }
        final List<String> result = new ArrayList<>();
        for (final String part : path.split("\\.")) {
            final String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                throw new IllegalArgumentException("split array path contains an empty segment: " + path);
            }
            result.add(trimmed);
        }
        return Collections.unmodifiableList(result);
    }

    private Integer countInValue(final JsonParser parser, final List<String> currentPath,
                                 final List<String> targetPath) throws IOException {
        final JsonToken token = parser.currentToken();
        if (token == JsonToken.START_OBJECT) {
            return countInObject(parser, currentPath, targetPath);
        }
        if (token == JsonToken.START_ARRAY) {
            return countInArray(parser, currentPath, targetPath);
        }
        return null;
    }

    private Integer countInObject(final JsonParser parser, final List<String> currentPath,
                                  final List<String> targetPath) throws IOException {
        while (parser.nextToken() != JsonToken.END_OBJECT) {
            final String fieldName = parser.currentName();
            final JsonToken valueToken = parser.nextToken();
            final List<String> childPath = append(currentPath, fieldName);
            if (childPath.equals(targetPath)) {
                if (valueToken != JsonToken.START_ARRAY) {
                    throw new IOException("JSON path is not an array: " + String.join(".", targetPath));
                }
                return countCurrentArray(parser);
            }
            final Integer count = countInValue(parser, childPath, targetPath);
            if (count != null) {
                return count;
            }
        }
        return null;
    }

    private Integer countInArray(final JsonParser parser, final List<String> currentPath,
                                 final List<String> targetPath) throws IOException {
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            final Integer count = countInValue(parser, currentPath, targetPath);
            if (count != null) {
                return count;
            }
        }
        return null;
    }

    private int countCurrentArray(final JsonParser parser) throws IOException {
        int count = 0;
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            count++;
            parser.skipChildren();
        }
        return count;
    }

    private boolean copyValue(final JsonParser parser, final JsonGenerator generator, final List<String> currentPath,
                              final List<String> targetPath, final int fromInclusive, final int toExclusive) throws IOException {
        final JsonToken token = parser.currentToken();
        if (token == JsonToken.START_OBJECT) {
            return copyObject(parser, generator, currentPath, targetPath, fromInclusive, toExclusive);
        }
        if (token == JsonToken.START_ARRAY) {
            return copyArray(parser, generator, currentPath, targetPath, fromInclusive, toExclusive);
        }
        generator.copyCurrentEvent(parser);
        return false;
    }

    private boolean copyObject(final JsonParser parser, final JsonGenerator generator, final List<String> currentPath,
                               final List<String> targetPath, final int fromInclusive, final int toExclusive) throws IOException {
        boolean found = false;
        generator.writeStartObject();
        while (parser.nextToken() != JsonToken.END_OBJECT) {
            final String fieldName = parser.currentName();
            generator.writeFieldName(fieldName);
            final JsonToken valueToken = parser.nextToken();
            final List<String> childPath = append(currentPath, fieldName);
            if (childPath.equals(targetPath)) {
                if (valueToken != JsonToken.START_ARRAY) {
                    throw new IOException("JSON path is not an array: " + String.join(".", targetPath));
                }
                copyTargetArray(parser, generator, fromInclusive, toExclusive);
                found = true;
            } else if (copyValue(parser, generator, childPath, targetPath, fromInclusive, toExclusive)) {
                found = true;
            }
        }
        generator.writeEndObject();
        return found;
    }

    private boolean copyArray(final JsonParser parser, final JsonGenerator generator, final List<String> currentPath,
                              final List<String> targetPath, final int fromInclusive, final int toExclusive) throws IOException {
        boolean found = false;
        generator.writeStartArray();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            if (copyValue(parser, generator, currentPath, targetPath, fromInclusive, toExclusive)) {
                found = true;
            }
        }
        generator.writeEndArray();
        return found;
    }

    private void copyTargetArray(final JsonParser parser, final JsonGenerator generator,
                                 final int fromInclusive, final int toExclusive) throws IOException {
        int index = 0;
        generator.writeStartArray();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            if (index >= fromInclusive && index < toExclusive) {
                generator.copyCurrentStructure(parser);
            } else {
                parser.skipChildren();
            }
            index++;
        }
        generator.writeEndArray();
    }

    private List<String> append(final List<String> currentPath, final String fieldName) {
        final List<String> next = new ArrayList<>(currentPath.size() + 1);
        next.addAll(currentPath);
        next.add(fieldName);
        return next;
    }
}
