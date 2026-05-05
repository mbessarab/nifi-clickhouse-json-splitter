package com.example.nifi.clickhouse;

import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.ReadsAttribute;
import org.apache.nifi.annotation.behavior.ReadsAttributes;
import org.apache.nifi.annotation.behavior.WritesAttribute;
import org.apache.nifi.annotation.behavior.WritesAttributes;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.ValidationResult;
import org.apache.nifi.components.Validator;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.ProcessorInitializationContext;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/**
 * NiFi-процессор: сохранение «сырьевого» JSON в ClickHouse.
 * <ul>
 *   <li>Тело FF копируется во временный файл, чтобы не держать мегабайты в heap.</li>
 *   <li>Целевой массив находится потоково (Jackson), чанкуется по числу элементов.</li>
 *   <li>Каждый чанк → отдельная строка FORMAT JSONEachRow; {@code data_content} — JSON того же документа,
 *       но массив на пути ограничен элементами текущего чанка.</li>
 *   <li>Входной FlowFile на {@code success} не перезаписывается ({@link ProcessSession} не получает записи).</li>
 * </ul>
 */
@Tags({"clickhouse", "json", "split", "raw_data", "streaming"})
@CapabilityDescription("Splits a JSON array inside the incoming FlowFile content into chunked JSON documents "
        + "and inserts them into ClickHouse over the HTTP API as JSONEachRow rows. The original FlowFile content "
        + "is not modified.")
@InputRequirement(InputRequirement.Requirement.INPUT_REQUIRED)
@ReadsAttributes({
        @ReadsAttribute(attribute = "split_array_path", description = "Default attribute containing dot-separated JSON array path"),
        @ReadsAttribute(attribute = "split_chunk_size", description = "Default attribute containing number of array elements per chunk"),
        @ReadsAttribute(attribute = "pipeline_execution_id", description = "Raw data pipeline execution UUID"),
        @ReadsAttribute(attribute = "step_execution_log_id", description = "Raw data step execution log UUID"),
        @ReadsAttribute(attribute = "step_code", description = "Pipeline step code")
})
@WritesAttributes({
        @WritesAttribute(attribute = "save_raw_data.chunks_count", description = "Number of generated JSON chunks"),
        @WritesAttribute(attribute = "save_raw_data.rows_inserted", description = "Number of ClickHouse JSONEachRow rows inserted"),
        @WritesAttribute(attribute = "save_raw_data.target_table", description = "ClickHouse target table"),
        @WritesAttribute(attribute = "save_raw_data.error", description = "Failure reason when routed to failure"),
        @WritesAttribute(attribute = "error_message", description = "Failure reason compatible with the existing NiFi flow"),
        @WritesAttribute(attribute = "records_inserted", description = "Number of raw data rows inserted")
})
public class SaveRawDataToClickHouse extends AbstractProcessor {
    private static final Validator NON_EMPTY_VALIDATOR = (subject, input, context) ->
            buildValidationResult(subject, input, !isBlank(input), "value must not be empty");
    private static final Validator POSITIVE_INTEGER_VALIDATOR = integerValidator(1, "must be a positive integer");
    private static final Validator NON_NEGATIVE_INTEGER_VALIDATOR = integerValidator(0, "must be a non-negative integer");
    private static final Validator TIME_PERIOD_VALIDATOR = (subject, input, context) ->
            buildValidationResult(subject, input, !isBlank(input), "time period must not be empty");
    private static final DateTimeFormatter CLICKHOUSE_DATETIME_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC);

    static final PropertyDescriptor CLICKHOUSE_JDBC_URL = new PropertyDescriptor.Builder()
            .name("ClickHouse JDBC URL")
            .description("ClickHouse JDBC URL, for example jdbc:clickhouse://host1:8443,host2:8443/default?ssl=true&sslmode=none")
            .required(true)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor CLICKHOUSE_USER = new PropertyDescriptor.Builder()
            .name("ClickHouse User")
            .description("ClickHouse user for HTTP Basic authentication")
            .required(false)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor CLICKHOUSE_PASSWORD = new PropertyDescriptor.Builder()
            .name("ClickHouse Password")
            .description("ClickHouse password for HTTP Basic authentication")
            .required(false)
            .sensitive(true)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor TARGET_TABLE = new PropertyDescriptor.Builder()
            .name("Target Table")
            .description("ClickHouse table to insert raw JSON rows into")
            .required(true)
            .defaultValue("csc_integration.raw_data_storage_distr")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor SPLIT_ARRAY_PATH_ATTRIBUTE_NAME = new PropertyDescriptor.Builder()
            .name("Split Array Path Attribute Name")
            .description("FlowFile attribute name that contains the dot-separated JSON array path")
            .required(true)
            .defaultValue("split_array_path")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor SPLIT_CHUNK_SIZE_ATTRIBUTE_NAME = new PropertyDescriptor.Builder()
            .name("Split Chunk Size Attribute Name")
            .description("FlowFile attribute name that contains the number of array elements per generated JSON document")
            .required(true)
            .defaultValue("split_chunk_size")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor RETENTION_DAYS = new PropertyDescriptor.Builder()
            .name("Retention Days")
            .description("Value written to the retention_days ClickHouse column")
            .required(true)
            .defaultValue("30")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(POSITIVE_INTEGER_VALIDATOR)
            .build();

    static final PropertyDescriptor DATA_TYPE = new PropertyDescriptor.Builder()
            .name("Data Type")
            .description("Value written to the data_type ClickHouse column")
            .required(true)
            .defaultValue("json")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(NON_EMPTY_VALIDATOR)
            .build();

    static final PropertyDescriptor MAX_ROWS_PER_HTTP_REQUEST = new PropertyDescriptor.Builder()
            .name("Max Rows Per HTTP Request")
            .description("Maximum number of JSONEachRow rows sent in one ClickHouse HTTP request")
            .required(true)
            .defaultValue("100")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(POSITIVE_INTEGER_VALIDATOR)
            .build();

    static final PropertyDescriptor CONNECT_TIMEOUT = new PropertyDescriptor.Builder()
            .name("Connect Timeout")
            .description("ClickHouse HTTP connection timeout")
            .required(true)
            .defaultValue("30 sec")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(TIME_PERIOD_VALIDATOR)
            .build();

    static final PropertyDescriptor READ_TIMEOUT = new PropertyDescriptor.Builder()
            .name("Read Timeout")
            .description("ClickHouse HTTP read timeout")
            .required(true)
            .defaultValue("5 min")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(TIME_PERIOD_VALIDATOR)
            .build();

    static final PropertyDescriptor MAX_RETRIES = new PropertyDescriptor.Builder()
            .name("Max Retries")
            .description("Number of retries for transient network or ClickHouse 5xx failures")
            .required(true)
            .defaultValue("1")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(NON_NEGATIVE_INTEGER_VALIDATOR)
            .build();

    static final PropertyDescriptor RETRY_BACKOFF = new PropertyDescriptor.Builder()
            .name("Retry Backoff")
            .description("Delay between retry attempts")
            .required(true)
            .defaultValue("1 sec")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(TIME_PERIOD_VALIDATOR)
            .build();

    static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("The raw JSON chunks were inserted into ClickHouse; the same FlowFile continues downstream")
            .build();

    static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("The FlowFile failed validation, JSON splitting, or ClickHouse insert")
            .build();

    private static final Pattern TABLE_NAME_PATTERN = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");
    private static final String[] REQUIRED_ROW_ATTRIBUTES = {
            "pipeline_execution_id",
            "step_execution_log_id",
            "step_code"
    };

    private List<PropertyDescriptor> descriptors;
    private Set<Relationship> relationships;
    private JsonPayloadSplitter payloadSplitter;
    private ClickHouseHttpClient clickHouseHttpClient;

    @Override
    protected void init(final ProcessorInitializationContext context) {
        final List<PropertyDescriptor> propertyDescriptors = new ArrayList<>();
        propertyDescriptors.add(CLICKHOUSE_JDBC_URL);
        propertyDescriptors.add(CLICKHOUSE_USER);
        propertyDescriptors.add(CLICKHOUSE_PASSWORD);
        propertyDescriptors.add(TARGET_TABLE);
        propertyDescriptors.add(SPLIT_ARRAY_PATH_ATTRIBUTE_NAME);
        propertyDescriptors.add(SPLIT_CHUNK_SIZE_ATTRIBUTE_NAME);
        propertyDescriptors.add(RETENTION_DAYS);
        propertyDescriptors.add(DATA_TYPE);
        propertyDescriptors.add(MAX_ROWS_PER_HTTP_REQUEST);
        propertyDescriptors.add(CONNECT_TIMEOUT);
        propertyDescriptors.add(READ_TIMEOUT);
        propertyDescriptors.add(MAX_RETRIES);
        propertyDescriptors.add(RETRY_BACKOFF);
        descriptors = Collections.unmodifiableList(propertyDescriptors);

        final Set<Relationship> processorRelationships = new HashSet<>();
        processorRelationships.add(REL_SUCCESS);
        processorRelationships.add(REL_FAILURE);
        relationships = Collections.unmodifiableSet(processorRelationships);

        payloadSplitter = new JsonPayloadSplitter();
        clickHouseHttpClient = new ClickHouseHttpClient();
    }

    @Override
    public Set<Relationship> getRelationships() {
        return relationships;
    }

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return descriptors;
    }

    /**
     * Основной поток: временный файл → подсчёт элементов массива → сегментация по чанкам → один или несколько HTTP POST в ClickHouse.
     */
    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        Path tempFile = null;
        try {
            final ProcessorConfig config = readConfig(context, flowFile);
            validateRequiredAttributes(flowFile);

            // Одна распаковка тела во временный файл на весь триггер: повторных полных сканирований большого файла можно избежать,
            // перечитывая этот файл при генерации каждого чанка (см. JsonPayloadSplitter#writeChunk).
            tempFile = Files.createTempFile("nifi-clickhouse-raw-", ".json");
            final Path targetTempFile = tempFile;
            session.read(flowFile, inputStream -> Files.copy(inputStream, targetTempFile, StandardCopyOption.REPLACE_EXISTING));

            final int totalElements = config.isSplitEnabled()
                    ? payloadSplitter.countArrayElements(tempFile, config.splitArrayPath)
                    : 1;
            final int chunksCount = config.isSplitEnabled()
                    ? Math.max(1, (totalElements + config.splitChunkSize - 1) / config.splitChunkSize)
                    : 1;
            final JdbcClickHouseUrl jdbcUrl = JdbcClickHouseUrl.parse(config.clickHouseJdbcUrl);
            final String insertSql = buildInsertSql(config.targetTable);
            final FlowFile inputFlowFile = flowFile;

            // Батчи: не больше maxRowsPerHTTPRequest строк JSONEachRow в одном HTTP POST.
            for (int chunkIndex = 0; chunkIndex < chunksCount; chunkIndex += config.maxRowsPerHttpRequest) {
                final int requestStartChunk = chunkIndex;
                final int requestEndChunk = Math.min(chunksCount, chunkIndex + config.maxRowsPerHttpRequest);
                final Path requestTempFile = tempFile;
                clickHouseHttpClient.executeInsert(
                        jdbcUrl,
                        insertSql,
                        config.clickHouseUser,
                        config.clickHousePassword,
                        config.connectTimeoutMillis,
                        config.readTimeoutMillis,
                        config.maxRetries,
                        config.retryBackoffMillis,
                        outputStream -> writeRows(outputStream, requestTempFile, inputFlowFile, config, totalElements,
                                requestStartChunk, requestEndChunk));
            }

            flowFile = session.putAttribute(flowFile, "save_raw_data.chunks_count", Integer.toString(chunksCount));
            flowFile = session.putAttribute(flowFile, "save_raw_data.rows_inserted", Integer.toString(chunksCount));
            flowFile = session.putAttribute(flowFile, "save_raw_data.target_table", config.targetTable);
            flowFile = session.putAttribute(flowFile, "records_inserted", Integer.toString(chunksCount));
            session.transfer(flowFile, REL_SUCCESS);
        } catch (final Exception e) {
            final String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            flowFile = session.putAttribute(flowFile, "save_raw_data.error", message);
            flowFile = session.putAttribute(flowFile, "error_message", message);
            getLogger().error("Failed to save raw data to ClickHouse", e);
            session.transfer(flowFile, REL_FAILURE);
        } finally {
            if (tempFile != null) {
                try {
                    Files.deleteIfExists(tempFile);
                } catch (final IOException e) {
                    getLogger().warn("Failed to delete temporary JSON file {}", new Object[]{tempFile}, e);
                }
            }
        }
    }

    private ProcessorConfig readConfig(final ProcessContext context, final FlowFile flowFile) {
        final String targetTable = getProperty(context, flowFile, TARGET_TABLE);
        if (!TABLE_NAME_PATTERN.matcher(targetTable).matches()) {
            throw new IllegalArgumentException("Target Table must be a dot-separated ClickHouse identifier: " + targetTable);
        }

        final String splitPathAttributeName = getProperty(context, flowFile, SPLIT_ARRAY_PATH_ATTRIBUTE_NAME);
        final String splitChunkSizeAttributeName = getProperty(context, flowFile, SPLIT_CHUNK_SIZE_ATTRIBUTE_NAME);
        final String splitPath = optionalAttribute(flowFile, splitPathAttributeName);
        final String splitChunkSizeValue = optionalAttribute(flowFile, splitChunkSizeAttributeName);
        final boolean splitEnabled = !isBlank(splitPath) && !isBlank(splitChunkSizeValue);

        return new ProcessorConfig(
                getProperty(context, flowFile, CLICKHOUSE_JDBC_URL),
                emptyToNull(getProperty(context, flowFile, CLICKHOUSE_USER)),
                emptyToNull(getProperty(context, flowFile, CLICKHOUSE_PASSWORD)),
                targetTable,
                splitEnabled ? JsonPayloadSplitter.parseDotPath(splitPath) : Collections.emptyList(),
                splitEnabled ? parsePositiveInt(splitChunkSizeValue, splitChunkSizeAttributeName) : 1,
                getProperty(context, flowFile, RETENTION_DAYS),
                getProperty(context, flowFile, DATA_TYPE),
                context.getProperty(MAX_ROWS_PER_HTTP_REQUEST).evaluateAttributeExpressions(flowFile).asInteger(),
                context.getProperty(CONNECT_TIMEOUT).evaluateAttributeExpressions(flowFile).asTimePeriod(TimeUnit.MILLISECONDS).intValue(),
                context.getProperty(READ_TIMEOUT).evaluateAttributeExpressions(flowFile).asTimePeriod(TimeUnit.MILLISECONDS).intValue(),
                context.getProperty(MAX_RETRIES).evaluateAttributeExpressions(flowFile).asInteger(),
                context.getProperty(RETRY_BACKOFF).evaluateAttributeExpressions(flowFile).asTimePeriod(TimeUnit.MILLISECONDS));
    }

    private static String getProperty(final ProcessContext context, final FlowFile flowFile, final PropertyDescriptor descriptor) {
        final String value = context.getProperty(descriptor).evaluateAttributeExpressions(flowFile).getValue();
        return value == null ? "" : value.trim();
    }

    private static String optionalAttribute(final FlowFile flowFile, final String attributeName) {
        final String value = flowFile.getAttribute(attributeName);
        return value == null ? "" : value.trim();
    }

    private static String requireAttribute(final FlowFile flowFile, final String attributeName) {
        final String value = flowFile.getAttribute(attributeName);
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException("Missing required FlowFile attribute: " + attributeName);
        }
        return value.trim();
    }

    private static void validateRequiredAttributes(final FlowFile flowFile) {
        for (final String attributeName : REQUIRED_ROW_ATTRIBUTES) {
            requireAttribute(flowFile, attributeName);
        }
    }

    private static int parsePositiveInt(final String value, final String name) {
        try {
            final int parsed = Integer.parseInt(value);
            if (parsed <= 0) {
                throw new IllegalArgumentException(name + " must be positive");
            }
            return parsed;
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a positive integer: " + value, e);
        }
    }

    private static String emptyToNull(final String value) {
        return value == null || value.isEmpty() ? null : value;
    }

    private static boolean isBlank(final String value) {
        return value == null || value.trim().isEmpty();
    }

    private static Validator integerValidator(final int minValue, final String message) {
        return (subject, input, context) -> {
            boolean valid = false;
            if (!isBlank(input)) {
                try {
                    valid = Integer.parseInt(input) >= minValue;
                } catch (final NumberFormatException e) {
                    valid = false;
                }
            }
            return buildValidationResult(subject, input, valid, message);
        };
    }

    private static ValidationResult buildValidationResult(final String subject, final String input,
                                                          final boolean valid, final String explanation) {
        return new ValidationResult.Builder()
                .subject(subject)
                .input(input)
                .valid(valid)
                .explanation(valid ? null : explanation)
                .build();
    }

    private static String buildInsertSql(final String targetTable) {
        return "INSERT INTO " + targetTable + " "
                + "(raw_data_id, pipeline_execution_id, step_execution_log_id, step_code, data_type, data_content, retention_days, created_at) "
                + "FORMAT JSONEachRow";
    }

    private void writeRows(final OutputStream outputStream, final Path tempFile, final FlowFile flowFile,
                           final ProcessorConfig config, final int totalElements,
                           final int startChunk, final int endChunk) throws IOException {
        for (int chunkIndex = startChunk; chunkIndex < endChunk; chunkIndex++) {
            final int fromInclusive = config.isSplitEnabled() ? chunkIndex * config.splitChunkSize : 0;
            final int toExclusive = config.isSplitEnabled()
                    ? Math.min(totalElements, fromInclusive + config.splitChunkSize)
                    : totalElements;
            writeRow(outputStream, tempFile, flowFile, config, fromInclusive, toExclusive);
            outputStream.write('\n');
        }
    }

    private void writeRow(final OutputStream outputStream, final Path tempFile, final FlowFile flowFile,
                          final ProcessorConfig config, final int fromInclusive, final int toExclusive) throws IOException {
        writeAscii(outputStream, "{\"raw_data_id\":");
        writeJsonString(outputStream, UUID.randomUUID().toString());
        writeAscii(outputStream, ",\"pipeline_execution_id\":");
        writeJsonString(outputStream, flowFile.getAttribute("pipeline_execution_id"));
        writeAscii(outputStream, ",\"step_execution_log_id\":");
        writeJsonString(outputStream, flowFile.getAttribute("step_execution_log_id"));
        writeAscii(outputStream, ",\"step_code\":");
        writeJsonString(outputStream, flowFile.getAttribute("step_code"));
        writeAscii(outputStream, ",\"data_type\":");
        writeJsonString(outputStream, config.dataType);
        writeAscii(outputStream, ",\"data_content\":\"");

        final JsonStringEscapingOutputStream escapingOutputStream = new JsonStringEscapingOutputStream(outputStream);
        if (config.isSplitEnabled()) {
            payloadSplitter.writeChunk(tempFile, config.splitArrayPath, fromInclusive, toExclusive, escapingOutputStream);
        } else {
            Files.copy(tempFile, escapingOutputStream);
        }
        escapingOutputStream.flush();

        writeAscii(outputStream, "\",\"retention_days\":");
        writeAscii(outputStream, config.retentionDays);
        writeAscii(outputStream, ",\"created_at\":");
        writeJsonString(outputStream, CLICKHOUSE_DATETIME_FORMATTER.format(Instant.now()));
        writeAscii(outputStream, "}");
    }

    private static void writeAscii(final OutputStream outputStream, final String value) throws IOException {
        outputStream.write(value.getBytes(StandardCharsets.US_ASCII));
    }

    private static void writeJsonString(final OutputStream outputStream, final String value) throws IOException {
        outputStream.write('"');
        final String safeValue = value == null ? "" : value;
        final byte[] bytes = safeValue.getBytes(StandardCharsets.UTF_8);
        new JsonStringEscapingOutputStream(outputStream).write(bytes);
        outputStream.write('"');
    }

    private static final class ProcessorConfig {
        private final String clickHouseJdbcUrl;
        private final String clickHouseUser;
        private final String clickHousePassword;
        private final String targetTable;
        private final List<String> splitArrayPath;
        private final int splitChunkSize;
        private final String retentionDays;
        private final String dataType;
        private final int maxRowsPerHttpRequest;
        private final int connectTimeoutMillis;
        private final int readTimeoutMillis;
        private final int maxRetries;
        private final long retryBackoffMillis;

        private ProcessorConfig(
                final String clickHouseJdbcUrl,
                final String clickHouseUser,
                final String clickHousePassword,
                final String targetTable,
                final List<String> splitArrayPath,
                final int splitChunkSize,
                final String retentionDays,
                final String dataType,
                final int maxRowsPerHttpRequest,
                final int connectTimeoutMillis,
                final int readTimeoutMillis,
                final int maxRetries,
                final long retryBackoffMillis) {
            this.clickHouseJdbcUrl = clickHouseJdbcUrl;
            this.clickHouseUser = clickHouseUser;
            this.clickHousePassword = clickHousePassword;
            this.targetTable = targetTable;
            this.splitArrayPath = splitArrayPath;
            this.splitChunkSize = splitChunkSize;
            this.retentionDays = retentionDays;
            this.dataType = dataType;
            this.maxRowsPerHttpRequest = maxRowsPerHttpRequest;
            this.connectTimeoutMillis = connectTimeoutMillis;
            this.readTimeoutMillis = readTimeoutMillis;
            this.maxRetries = maxRetries;
            this.retryBackoffMillis = retryBackoffMillis;
        }

        private boolean isSplitEnabled() {
            return !splitArrayPath.isEmpty();
        }
    }
}
