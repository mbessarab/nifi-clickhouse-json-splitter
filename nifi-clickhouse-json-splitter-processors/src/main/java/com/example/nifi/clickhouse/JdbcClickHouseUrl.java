package com.example.nifi.clickhouse;

import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Разбор JDBC-строки {@code jdbc:clickhouse://…} в список хостов с портами, имя БД и признак SSL для выбора {@code http(s)}.
 * Построение query-string для HTTP ({@code database}, {@code query} с URL-encoded SQL).
 */
final class JdbcClickHouseUrl {
    private static final String PREFIX = "jdbc:clickhouse://";

    private final List<String> hosts;
    private final String database;
    private final boolean ssl;

    private JdbcClickHouseUrl(final List<String> hosts, final String database, final boolean ssl) {
        this.hosts = hosts;
        this.database = database;
        this.ssl = ssl;
    }

    static JdbcClickHouseUrl parse(final String jdbcUrl) {
        if (jdbcUrl == null || !jdbcUrl.toLowerCase(Locale.ROOT).startsWith(PREFIX)) {
            throw new IllegalArgumentException("ClickHouse JDBC URL must start with " + PREFIX);
        }

        final String withoutPrefix = jdbcUrl.substring(PREFIX.length());
        final int queryIndex = withoutPrefix.indexOf('?');
        final String authorityAndPath = queryIndex >= 0 ? withoutPrefix.substring(0, queryIndex) : withoutPrefix;
        final String query = queryIndex >= 0 ? withoutPrefix.substring(queryIndex + 1) : "";

        final int pathIndex = authorityAndPath.indexOf('/');
        final String hostsPart = pathIndex >= 0 ? authorityAndPath.substring(0, pathIndex) : authorityAndPath;
        final String database = pathIndex >= 0 && pathIndex + 1 < authorityAndPath.length()
                ? authorityAndPath.substring(pathIndex + 1)
                : "default";

        final List<String> hosts = new ArrayList<>();
        for (final String host : hostsPart.split(",")) {
            final String trimmed = host.trim();
            if (!trimmed.isEmpty()) {
                hosts.add(trimmed);
            }
        }
        if (hosts.isEmpty()) {
            throw new IllegalArgumentException("ClickHouse JDBC URL must contain at least one host");
        }

        final Map<String, String> params = parseQuery(query);
        final boolean ssl = Boolean.parseBoolean(params.getOrDefault("ssl", "false"));
        return new JdbcClickHouseUrl(Collections.unmodifiableList(hosts), database, ssl);
    }

    List<String> getHosts() {
        return hosts;
    }

    String endpointForHost(final String host, final String insertSql) {
        final String scheme = ssl ? "https" : "http";
        return scheme + "://" + host + "/?database=" + encode(database) + "&query=" + encode(insertSql);
    }

    private static Map<String, String> parseQuery(final String query) {
        final Map<String, String> params = new LinkedHashMap<>();
        if (query == null || query.isEmpty()) {
            return params;
        }
        for (final String pair : query.split("&")) {
            final int equalsIndex = pair.indexOf('=');
            final String key = equalsIndex >= 0 ? pair.substring(0, equalsIndex) : pair;
            final String value = equalsIndex >= 0 ? pair.substring(equalsIndex + 1) : "";
            params.put(key, value);
        }
        return params;
    }

    private static String encode(final String value) {
        try {
            return URLEncoder.encode(value, StandardCharsets.UTF_8.name());
        } catch (final UnsupportedEncodingException e) {
            throw new IllegalStateException(e);
        }
    }
}
