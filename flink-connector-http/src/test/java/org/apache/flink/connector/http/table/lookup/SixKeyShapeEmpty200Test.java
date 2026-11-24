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

import org.apache.flink.connector.http.WireMockServerPortAllocator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.Row;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.SortedSet;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * 6-scalar-key lookup shape (production expand_http_lookup form: 6 scalar join-key columns + four
 * generic VIRTUAL metadata columns, empty-200 stub) — the ONE shape dimension left after the 42
 * on-site bisect narrowed the empty-200 all-NULL divergence to the composite-6-key declaration
 * (single key T4 and two-key T5 were FACTS_VISIBLE on 42; S3/T1/T2 with 6 keys were all-NULL).
 *
 * <p>If this test FAILS locally (MiniCluster), the connector has a composite-key + metadata
 * emission defect to root-fix. If it passes locally while 42 failed with the identical shape, the
 * divergence is inside the intranet distribution's planner/runtime — hand the pair of results back
 * with the shape pinned.
 */
@ExtendWith(MiniClusterExtension.class)
class SixKeyShapeEmpty200Test {

    private static final int SERVER_PORT = WireMockServerPortAllocator.getServerPort();
    private static final String ENDPOINT = "/empty";

    private WireMockServer wireMockServer;

    @BeforeEach
    void setup() {
        wireMockServer = new WireMockServer(SERVER_PORT);
        wireMockServer.start();
    }

    @AfterEach
    void tearDown() {
        if (wireMockServer != null) {
            wireMockServer.stop();
        }
    }

    @Test
    void sixScalarKeysWithDeclaredMetadataMustCarryCallFactsOnEmpty200() throws Exception {
        wireMockServer.stubFor(
                post(urlEqualTo(ENDPOINT))
                        .willReturn(
                                aResponse()
                                        .withStatus(200)
                                        .withHeader("Content-Type", "application/json")
                                        .withBody("")));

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

        // INNER 腿：候选行语义判别（0 行 = miss；>0 行 = 候选行发出）
        org.apache.flink.table.api.TableResult innerResult =
                tEnv.executeSql(
                        "SELECT l.root_asset_id, l.call_status_code, l.call_completion_state "
                                + "FROM probe_src a "
                                + "JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l "
                                + "ON a.asset_id = l.root_asset_id"
                                + " AND a.file_id = l.root_file_id"
                                + " AND a.bucket = l.bucket"
                                + " AND a.object_key = l.object_key"
                                + " AND a.file_name = l.file_name"
                                + " AND a.byte_size = l.byte_size");

        SortedSet<Row> innerRows = collect(innerResult, 2, 60);
        assertThat(innerRows)
                .as(
                        "INNER JOIN with 6 scalar keys + declared metadata must surface the"
                                + " empty-200 candidate rows (one per probe row, with status/state"
                                + " filled). Zero rows = candidate swallowed (composite-key defect"
                                + " locally); rows with 200/SUCCESS = component innocent and the 42"
                                + " divergence lives in the intranet distribution")
                .isNotEmpty();
        for (Row row : innerRows) {
            assertThat(row.getField(1)).as("status_code must carry the 200").isEqualTo(200);
            assertThat(row.getField(2)).as("completion must carry SUCCESS").isEqualTo("SUCCESS");
        }

        // LEFT 腿：调用事实可见性
        org.apache.flink.table.api.TableResult leftResult =
                tEnv.executeSql(
                        "SELECT l.call_status_code, l.call_completion_state "
                                + "FROM probe_src a "
                                + "LEFT JOIN shape_lookup FOR SYSTEM_TIME AS OF a.proc_time AS l "
                                + "ON a.asset_id = l.root_asset_id"
                                + " AND a.file_id = l.root_file_id"
                                + " AND a.bucket = l.bucket"
                                + " AND a.object_key = l.object_key"
                                + " AND a.file_name = l.file_name"
                                + " AND a.byte_size = l.byte_size");
        SortedSet<Row> leftRows = collect(leftResult, 1, 60);
        assertThat(leftRows).isNotEmpty();
        for (Row row : leftRows) {
            assertThat(row.getField(0))
                    .as("LEFT JOIN row must carry status_code=200 (not padNull)")
                    .isEqualTo(200);
            assertThat(row.getField(1)).isEqualTo("SUCCESS");
        }
    }

    private static SortedSet<Row> collect(
            org.apache.flink.table.api.TableResult result, int expected, long timeoutSeconds)
            throws Exception {
        java.util.SortedSet<Row> rows =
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
