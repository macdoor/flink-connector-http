/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.http.table.lookup;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.http.WireMockServerPortAllocator;
import org.apache.flink.connector.http.config.HttpConnectorConfigConstants;
import org.apache.flink.connector.http.utils.HttpHeaderUtils;
import org.apache.flink.connector.http.utils.SerializationSchemaUtils;
import org.apache.flink.formats.json.JsonFormatFactory;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.factories.DynamicTableFactory;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.runtime.connector.source.LookupRuntimeProviderContext;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collection;
import java.util.SortedSet;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Row-level contrast on the FIXED probe fixture (asset_id='probe-shape-3-inner', file_id=-1,
 * bucket='dict-docs', object_key='2026/11/19/probe-shape-3-inner.zip',
 * file_name='probe-shape-3-inner.zip', byte_size=187) against a stub that ALWAYS answers {@code
 * 200} with an EMPTY body — the service returns NO business row ("无右行") for this call; every output
 * row below is produced by the lookup function itself (candidate row or LEFT-JOIN padding), never
 * fabricated.
 *
 * <p>Deliverables per the contrast request:
 *
 * <ul>
 *   <li><b>candidate-row dump before JOIN</b> (post-fix jar, real {@code lookup()} drive, dumped
 *       column-by-column to stdout and a temp file);
 *   <li><b>raw JOIN output</b> (INNER + LEFT, printed rows verbatim);
 *   <li><b>plan</b> ({@code EXPLAIN} text, join-relevant lines printed);
 *   <li>pre-fix side is the recorded on-site 42 evidence (v3 jar, same fixture/shape): LEFT JOIN
 *       printed {@code +I[SENTINEL_LEFT, null×8]}, INNER JOIN produced zero rows — kept verbatim in
 *       the ledger, not re-run here.
 * </ul>
 *
 * <p>No attribution is asserted in this class: it only dumps what the pipeline actually produced.
 */
@ExtendWith(MiniClusterExtension.class)
class FixtureRowLevelContrastTest {

    private static final int SERVER_PORT = WireMockServerPortAllocator.getServerPort();
    private static final String ENDPOINT = "/empty";
    private static final Path DUMP_PATH =
            Paths.get(System.getProperty("java.io.tmpdir"), "fixture-row-level-dump.txt");

    // ---- fixed fixture (gen12 形态③) ----
    private static final String ASSET_ID = "probe-shape-3-inner";
    private static final long FILE_ID = -1L;
    private static final String BUCKET = "dict-docs";
    private static final String OBJECT_KEY = "2026/11/19/probe-shape-3-inner.zip";
    private static final String FILE_NAME = "probe-shape-3-inner.zip";
    private static final long BYTE_SIZE = 187L;

    private static final String[] PHYSICAL_COLS = {
        "root_asset_id", "root_file_id", "bucket", "object_key", "file_name", "byte_size"
    };

    private WireMockServer wireMockServer;

    @BeforeEach
    void setup() {
        wireMockServer = new WireMockServer(SERVER_PORT);
        wireMockServer.start();
        wireMockServer.stubFor(
                post(urlEqualTo(ENDPOINT))
                        .willReturn(
                                aResponse()
                                        .withStatus(200)
                                        .withHeader("Content-Type", "application/json")
                                        .withBody("")));
    }

    @AfterEach
    void tearDown() {
        if (wireMockServer != null) {
            wireMockServer.stop();
        }
    }

    private static RowData fixtureKeyRow() {
        return GenericRowData.of(
                StringData.fromString(ASSET_ID),
                FILE_ID,
                StringData.fromString(BUCKET),
                StringData.fromString(OBJECT_KEY),
                StringData.fromString(FILE_NAME),
                BYTE_SIZE);
    }

    /** Real polling-client assembly against the live stub; four generic metadata converters. */
    private HttpTableLookupFunction openLookupFunction(DynamicTableFactory.Context factoryContext)
            throws Exception {
        java.util.Properties properties = new java.util.Properties();
        properties.setProperty(HttpConnectorConfigConstants.RESULT_TYPE, "single-value");
        properties.setProperty(
                HttpConnectorConfigConstants.LOOKUP_SOURCE_HEADER_PREFIX + "Content-Type",
                "application/json");

        HttpLookupConfig lookupConfig =
                HttpLookupConfig.builder()
                        .url("http://127.0.0.1:" + SERVER_PORT + ENDPOINT)
                        .readableConfig(new Configuration())
                        .properties(properties)
                        .httpPostRequestCallback(new Slf4JHttpLookupPostRequestCallback())
                        .build();

        // request-body schema: the six fixture key columns
        DataType lookupPhysicalDataType =
                org.apache.flink.table.api.DataTypes.ROW(
                        org.apache.flink.table.api.DataTypes.FIELD(
                                "root_asset_id", org.apache.flink.table.api.DataTypes.STRING()),
                        org.apache.flink.table.api.DataTypes.FIELD(
                                "root_file_id", org.apache.flink.table.api.DataTypes.BIGINT()),
                        org.apache.flink.table.api.DataTypes.FIELD(
                                "bucket", org.apache.flink.table.api.DataTypes.STRING()),
                        org.apache.flink.table.api.DataTypes.FIELD(
                                "object_key", org.apache.flink.table.api.DataTypes.STRING()),
                        org.apache.flink.table.api.DataTypes.FIELD(
                                "file_name", org.apache.flink.table.api.DataTypes.STRING()),
                        org.apache.flink.table.api.DataTypes.FIELD(
                                "byte_size", org.apache.flink.table.api.DataTypes.BIGINT()));

        SerializationSchema<RowData> jsonSerializer =
                new JsonFormatFactory()
                        .createEncodingFormat(factoryContext, new Configuration())
                        .createRuntimeEncoder(null, lookupPhysicalDataType);

        BodyBasedRequestFactory requestFactory =
                new BodyBasedRequestFactory(
                        "POST",
                        new org.apache.flink.connector.http.table.lookup.querycreators
                                .GenericJsonQueryCreator(jsonSerializer),
                        HttpHeaderUtils.createBasicAuthorizationHeaderPreprocessor(),
                        lookupConfig);

        // response decode schema: the lookup table physical columns (six scalar keys)
        DataType physicalRowDataType = lookupPhysicalDataType;
        org.apache.flink.api.common.serialization.DeserializationSchema<RowData> schemaDecoder =
                new JsonFormatFactory()
                        .createDecodingFormat(factoryContext, new Configuration())
                        .createRuntimeDecoder(
                                new LookupRuntimeProviderContext(new int[][] {{0}}, false),
                                physicalRowDataType);
        schemaDecoder.open(
                SerializationSchemaUtils.createDeserializationInitContext(
                        FixtureRowLevelContrastTest.class));

        LookupRow lookupRow = new LookupRow();
        lookupRow.addLookupEntry(
                new RowDataSingleValueLookupSchemaEntry(
                        PHYSICAL_COLS[0],
                        RowData.createFieldGetter(new VarCharType(VarCharType.MAX_LENGTH), 0)));
        lookupRow.addLookupEntry(
                new RowDataSingleValueLookupSchemaEntry(
                        PHYSICAL_COLS[1], RowData.createFieldGetter(new BigIntType(), 1)));
        lookupRow.addLookupEntry(
                new RowDataSingleValueLookupSchemaEntry(
                        PHYSICAL_COLS[2],
                        RowData.createFieldGetter(new VarCharType(VarCharType.MAX_LENGTH), 2)));
        lookupRow.addLookupEntry(
                new RowDataSingleValueLookupSchemaEntry(
                        PHYSICAL_COLS[3],
                        RowData.createFieldGetter(new VarCharType(VarCharType.MAX_LENGTH), 3)));
        lookupRow.addLookupEntry(
                new RowDataSingleValueLookupSchemaEntry(
                        PHYSICAL_COLS[4],
                        RowData.createFieldGetter(new VarCharType(VarCharType.MAX_LENGTH), 4)));
        lookupRow.addLookupEntry(
                new RowDataSingleValueLookupSchemaEntry(
                        PHYSICAL_COLS[5], RowData.createFieldGetter(new BigIntType(), 5)));

        HttpTableLookupFunction function =
                new HttpTableLookupFunction(
                        new JavaNetHttpPollingClientFactory(requestFactory),
                        schemaDecoder,
                        lookupRow,
                        lookupConfig,
                        new MetadataConverter[] {
                            new MetadataConverter.ErrorStringConverter(),
                            new MetadataConverter.HttpStatusCodeConverter(),
                            new MetadataConverter.HttpHeadersConverter(),
                            new MetadataConverter.HttpCompletionStateConverter()
                        },
                        physicalRowDataType);
        FunctionContext context = mock(FunctionContext.class);
        org.mockito.Mockito.when(context.getMetricGroup())
                .thenReturn(new UnregisteredMetricsGroup());
        function.open(context);
        return function;
    }

    @Test
    void candidateRowDumpBeforeJoin() throws Exception {
        DynamicTableFactory.Context factoryContext =
                org.mockito.Mockito.mock(DynamicTableFactory.Context.class);
        HttpTableLookupFunction function = openLookupFunction(factoryContext);
        Collection<RowData> rows = function.lookup(fixtureKeyRow());

        StringBuilder dump = new StringBuilder();
        dump.append("=== JOIN 前候选行真实 dump（修后 jar 04:28，lookup() 直驱，fixture 固定） ===\n");
        dump.append("fixture: asset_id=")
                .append(ASSET_ID)
                .append(" file_id=")
                .append(FILE_ID)
                .append(" bucket=")
                .append(BUCKET)
                .append(" object_key=")
                .append(OBJECT_KEY)
                .append(" file_name=")
                .append(FILE_NAME)
                .append(" byte_size=")
                .append(BYTE_SIZE)
                .append("\n");
        dump.append("stub: POST /empty -> 200 空体（无右行：服务未返回任何业务行）\n");
        dump.append("candidate rows=").append(rows.size()).append("\n");
        assertThat(rows)
                .as("declared metadata + empty-200 must emit exactly one candidate row")
                .hasSize(1);
        GenericRowData row = (GenericRowData) rows.iterator().next();
        dump.append("arity=")
                .append(row.getArity())
                .append(" rowKind=")
                .append(row.getRowKind())
                .append("\n");
        String[] metaCols = {"err", "status_code", "headers", "completion"};
        for (int i = 0; i < row.getArity(); i++) {
            Object v = row.getField(i);
            String label =
                    i < PHYSICAL_COLS.length
                            ? PHYSICAL_COLS[i] + " (key)"
                            : metaCols[i - PHYSICAL_COLS.length] + " (metadata)";
            dump.append("col[")
                    .append(i)
                    .append("] ")
                    .append(label)
                    .append(" = ")
                    .append(describe(v))
                    .append("\n");
        }
        String text = dump.toString();
        System.out.println(text);
        try {
            Files.write(DUMP_PATH, text.getBytes(StandardCharsets.UTF_8));
        } catch (java.io.IOException ignored) {
            // dump file is best-effort; stdout carries the same content
        }

        // structural assertions on the dumped row (facts only, no attribution)
        assertThat(row.getField(0))
                .as("root_asset_id backfilled")
                .isEqualTo(StringData.fromString(ASSET_ID));
        assertThat(row.getField(1)).as("root_file_id backfilled").isEqualTo(FILE_ID);
        assertThat(row.getField(2))
                .as("bucket backfilled")
                .isEqualTo(StringData.fromString(BUCKET));
        assertThat(row.getField(3))
                .as("object_key backfilled")
                .isEqualTo(StringData.fromString(OBJECT_KEY));
        assertThat(row.getField(4))
                .as("file_name backfilled")
                .isEqualTo(StringData.fromString(FILE_NAME));
        assertThat(row.getField(5)).as("byte_size backfilled").isEqualTo(BYTE_SIZE);
        assertThat(row.getField(6)).as("err (empty body)").isNull();
        assertThat(row.getField(7)).as("status_code").isEqualTo(200);
        assertThat(row.getField(8)).as("headers present").isNotNull();
        assertThat(row.getField(9)).as("completion").isEqualTo(StringData.fromString("SUCCESS"));
        function.close();
    }

    @Test
    void afterJoinRawOutputAndPlan() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        String lookupDdl =
                "CREATE TEMPORARY TABLE shape_lookup ("
                        + "root_asset_id STRING,"
                        + "root_file_id BIGINT,"
                        + "bucket STRING,"
                        + "object_key STRING,"
                        + "file_name STRING,"
                        + "byte_size BIGINT,"
                        + "call_error_string STRING METADATA FROM 'error-string' VIRTUAL,"
                        + "call_status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
                        + "call_headers MAP<STRING, ARRAY<STRING>> METADATA FROM 'http-headers' VIRTUAL,"
                        + "call_completion_state STRING METADATA FROM 'http-completion-state' VIRTUAL"
                        + ") WITH ("
                        + "'connector'='http',"
                        + "'format'='json',"
                        + "'url'='http://127.0.0.1:"
                        + SERVER_PORT
                        + ENDPOINT
                        + "',"
                        + "'lookup-method'='POST',"
                        + "'async-polling'='true',"
                        + "'http.source.lookup.query-creator'='http-generic-json-query',"
                        + "'http.source.lookup.http-version'='HTTP_1_1',"
                        + "'http.source.lookup.connection.timeout'='5s',"
                        + "'http.source.lookup.request.timeout'='10000',"
                        + "'http.source.lookup.request.thread-pool.size'='1',"
                        + "'http.source.lookup.response.thread-pool.size'='1',"
                        + "'lookup.max-retries'='0',"
                        + "'http.source.lookup.continue-on-error'='true'"
                        + ")";
        tEnv.executeSql(lookupDdl);

        String srcDdl =
                "CREATE TEMPORARY VIEW probe_src AS "
                        + "SELECT tt.asset_id, tt.file_id, tt.bucket, tt.object_key, tt.file_name, "
                        + "tt.byte_size, PROCTIME() AS proc_time "
                        + "FROM (VALUES ('probe-shape-3-inner', CAST(-1 AS BIGINT), 'dict-docs', "
                        + "'2026/11/19/probe-shape-3-inner.zip', 'probe-shape-3-inner.zip', "
                        + "CAST(187 AS BIGINT))) "
                        + "AS tt (asset_id, file_id, bucket, object_key, file_name, byte_size)";
        tEnv.executeSql(srcDdl);

        String joinOn =
                "ON a.asset_id = l.root_asset_id"
                        + " AND a.file_id = l.root_file_id"
                        + " AND a.bucket = l.bucket"
                        + " AND a.object_key = l.object_key"
                        + " AND a.file_name = l.file_name"
                        + " AND a.byte_size = l.byte_size";

        // ---- EXPLAIN (plan deliverable) ----
        String innerSql =
                "SELECT l.root_asset_id, l.call_status_code, l.call_completion_state "
                        + "FROM probe_src a JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l "
                        + joinOn;
        String plan = tEnv.explainSql(innerSql);
        System.out.println("=== EXPLAIN (INNER plan, join-relevant lines) ===");
        for (String line : plan.split("\n")) {
            if (line.contains("Join")
                    || line.contains("Lookup")
                    || line.contains("probe_src")
                    || line.contains("shape_lookup")) {
                System.out.println("  " + line.trim());
            }
        }

        // ---- INNER: raw output rows ----
        System.out.println("=== JOIN 后原始输出（INNER，右行=无，行由候选行产生） ===");
        org.apache.flink.table.api.TableResult innerResult = tEnv.executeSql(innerSql);
        SortedSet<Row> innerRows = collect(innerResult, 1, 45);
        for (Row r : innerRows) {
            System.out.println("  INNER row: " + r);
        }
        assertThat(innerRows)
                .as("INNER must surface the candidate row (no right row exists)")
                .isNotEmpty();
        for (Row r : innerRows) {
            assertThat(r.getField(0)).as("root_asset_id").isEqualTo(ASSET_ID);
            assertThat(r.getField(1)).as("status_code").isEqualTo(200);
            assertThat(r.getField(2)).as("completion").isEqualTo("SUCCESS");
        }

        // ---- LEFT: raw output rows ----
        System.out.println("=== JOIN 后原始输出（LEFT，右行=无） ===");
        org.apache.flink.table.api.TableResult leftResult =
                tEnv.executeSql(
                        "SELECT a.asset_id AS left_key, l.root_asset_id, l.call_status_code, "
                                + "l.call_completion_state "
                                + "FROM probe_src a LEFT JOIN shape_lookup FOR SYSTEM_TIME AS OF"
                                + " a.proc_time AS l "
                                + joinOn);
        SortedSet<Row> leftRows = collect(leftResult, 1, 45);
        for (Row r : leftRows) {
            System.out.println("  LEFT row: " + r);
        }
        assertThat(leftRows).as("LEFT must yield exactly the padded/candidate row").isNotEmpty();
        for (Row r : leftRows) {
            assertThat(r.getField(0)).as("left key").isEqualTo(ASSET_ID);
            assertThat(r.getField(1)).as("lookup root_asset_id").isEqualTo(ASSET_ID);
            assertThat(r.getField(2)).as("status_code").isEqualTo(200);
            assertThat(r.getField(3)).as("completion").isEqualTo("SUCCESS");
        }
    }

    private static String describe(Object v) {
        if (v == null) {
            return "null";
        }
        if (v instanceof StringData) {
            return "\"" + ((StringData) v).toString() + "\" (StringData)";
        }
        String s = String.valueOf(v);
        return s.length() > 120 ? s.substring(0, 120) + "..." : s;
    }

    private static SortedSet<Row> collect(
            org.apache.flink.table.api.TableResult result, int expected, long timeoutSeconds)
            throws Exception {
        SortedSet<Row> rows =
                new java.util.TreeSet<>(
                        (o1, o2) -> String.valueOf(o1).compareTo(String.valueOf(o2)));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        try (org.apache.flink.util.CloseableIterator<Row> it = result.collect()) {
            while (rows.size() < expected && System.nanoTime() < deadline && it.hasNext()) {
                rows.add(it.next());
            }
        }
        return rows;
    }
}
