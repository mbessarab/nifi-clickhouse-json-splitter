package com.example.nifi.clickhouse;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Минимальный клиент ClickHouse HTTP API: POST с телом {@code INSERT … FORMAT JSONEachRow}, Basic Auth, chunked upload.
 * Перебор хостов из JDBC URL и ретраи — на уровне {@link #executeInsert}.
 */
final class ClickHouseHttpClient {
    private static final int ERROR_BODY_LIMIT = 8192;

    void executeInsert(
            final JdbcClickHouseUrl jdbcUrl,
            final String insertSql,
            final String username,
            final String password,
            final int connectTimeoutMillis,
            final int readTimeoutMillis,
            final int maxRetries,
            final long retryBackoffMillis,
            final BodyWriter bodyWriter) throws IOException, InterruptedException {

        IOException lastFailure = null;
        final int attempts = Math.max(0, maxRetries) + 1;
        for (int attempt = 0; attempt < attempts; attempt++) {
            for (final String host : jdbcUrl.getHosts()) {
                try {
                    executeOnce(jdbcUrl.endpointForHost(host, insertSql), username, password,
                            connectTimeoutMillis, readTimeoutMillis, bodyWriter);
                    return;
                } catch (final ClickHouseHttpException e) {
                    if (!e.isRetryable()) {
                        throw e;
                    }
                    lastFailure = e;
                } catch (final IOException e) {
                    lastFailure = e;
                }
            }

            if (attempt + 1 < attempts && retryBackoffMillis > 0) {
                Thread.sleep(retryBackoffMillis);
            }
        }

        throw lastFailure == null ? new IOException("ClickHouse insert failed") : lastFailure;
    }

    private void executeOnce(
            final String endpoint,
            final String username,
            final String password,
            final int connectTimeoutMillis,
            final int readTimeoutMillis,
            final BodyWriter bodyWriter) throws IOException {

        final HttpURLConnection connection = (HttpURLConnection) new URL(endpoint).openConnection();
        connection.setRequestMethod("POST");
        connection.setConnectTimeout(connectTimeoutMillis);
        connection.setReadTimeout(readTimeoutMillis);
        connection.setDoOutput(true);
        connection.setRequestProperty("Content-Type", "application/json; charset=UTF-8");
        connection.setRequestProperty("Accept", "text/plain");
        connection.setChunkedStreamingMode(64 * 1024);
        setAuthorization(connection, username, password);

        try (OutputStream outputStream = connection.getOutputStream()) {
            bodyWriter.write(outputStream);
        }

        final int status = connection.getResponseCode();
        if (status < 200 || status >= 300) {
            final String errorBody = readLimited(connection.getErrorStream());
            throw new ClickHouseHttpException(status, errorBody);
        }
        consumeAndClose(connection.getInputStream());
    }

    private static void setAuthorization(final HttpURLConnection connection, final String username, final String password) {
        if (username == null || username.isEmpty()) {
            return;
        }
        final String token = username + ":" + (password == null ? "" : password);
        final String encoded = Base64.getEncoder().encodeToString(token.getBytes(StandardCharsets.UTF_8));
        connection.setRequestProperty("Authorization", "Basic " + encoded);
    }

    private static String readLimited(final InputStream inputStream) throws IOException {
        if (inputStream == null) {
            return "";
        }
        final byte[] buffer = new byte[1024];
        final StringBuilder result = new StringBuilder();
        int remaining = ERROR_BODY_LIMIT;
        try (InputStream in = inputStream) {
            while (remaining > 0) {
                final int read = in.read(buffer, 0, Math.min(buffer.length, remaining));
                if (read < 0) {
                    break;
                }
                result.append(new String(buffer, 0, read, StandardCharsets.UTF_8));
                remaining -= read;
            }
        }
        return result.toString();
    }

    private static void consumeAndClose(final InputStream inputStream) throws IOException {
        if (inputStream == null) {
            return;
        }
        final byte[] buffer = new byte[1024];
        try (InputStream in = inputStream) {
            while (in.read(buffer) >= 0) {
                // Drain the response so the HTTP connection can be released.
            }
        }
    }

    interface BodyWriter {
        void write(OutputStream outputStream) throws IOException;
    }

    static final class ClickHouseHttpException extends IOException {
        private final int statusCode;

        private ClickHouseHttpException(final int statusCode, final String body) {
            super("ClickHouse HTTP " + statusCode + (body == null || body.isEmpty() ? "" : ": " + body));
            this.statusCode = statusCode;
        }

        boolean isRetryable() {
            return statusCode >= 500;
        }
    }
}
