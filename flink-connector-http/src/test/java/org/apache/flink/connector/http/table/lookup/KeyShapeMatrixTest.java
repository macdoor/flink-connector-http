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
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.SortedSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

/**
 * Key-shape matrix to pin the exact switch of the empty-200 candidate-row swallow: K1 single STRING
 * key (known green), K2 two STRING keys (green on 42), K3 six STRING keys (isolates key COUNT), K4
 * six keys with two BIGINTs (production form, known red). Each case: INNER JOIN must surface
 * candidate rows with status/state filled.
 */
@ExtendWith(MiniClusterExtension.class)
class KeyShapeMatrixTest {

    private static final int SERVER_PORT = WireMockServerPortAllocator.getServerPort();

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

    static Stream<Map<String, String>> shapes() {
        Map<String, String> k1 = new LinkedHashMap<>();
        k1.put("name", "K1_single_string");
        k1.put("cols", "k1 STRING");
        k1.put("vals", "('v1')");
        k1.put("srcCols", "a1");
        k1.put("join", "a.a1 = l.k1");
        k1.put("projection", "l.k1");

        Map<String, String> k2 = new LinkedHashMap<>();
        k2.put("name", "K2_two_string");
        k2.put("cols", "k1 STRING, k2 STRING");
        k2.put("vals", "('v1', 'b1')");
        k2.put("srcCols", "a1, a2");
        k2.put("join", "a.a1 = l.k1 AND a.a2 = l.k2");
        k2.put("projection", "l.k1, l.k2");

        Map<String, String> k3 = new LinkedHashMap<>();
        k3.put("name", "K3_six_string");
        k3.put("cols", "k1 STRING, k2 STRING, k3 STRING, k4 STRING, k5 STRING, k6 STRING");
        k3.put("vals", "('v1', 'b1', 'c1', 'd1', 'e1', 'f1')");
        k3.put("srcCols", "a1, a2, a3, a4, a5, a6");
        k3.put(
                "join",
                "a.a1 = l.k1 AND a.a2 = l.k2 AND a.a3 = l.k3 AND a.a4 = l.k4 AND a.a5 = l.k5"
                        + " AND a.a6 = l.k6");
        k3.put("projection", "l.k1");

        Map<String, String> k4 = new LinkedHashMap<>();
        k4.put("name", "K4_six_mixed_bigint");
        k4.put("cols", "k1 STRING, k2 BIGINT, k3 STRING, k4 STRING, k5 STRING, k6 BIGINT");
        k4.put("vals", "('v1', CAST(1 AS BIGINT), 'c1', 'd1', 'e1', CAST(2 AS BIGINT))");
        k4.put("srcCols", "a1, a2, a3, a4, a5, a6");
        k4.put(
                "join",
                "a.a1 = l.k1 AND a.a2 = l.k2 AND a.a3 = l.k3 AND a.a4 = l.k4 AND a.a5 = l.k5"
                        + " AND a.a6 = l.k6");
        k4.put("projection", "l.k1");

        Map<String, String> k5 = new LinkedHashMap<>();
        k5.put("name", "K5_single_bigint");
        k5.put("cols", "k1 BIGINT");
        k5.put("vals", "(CAST(1 AS BIGINT))");
        k5.put("srcCols", "a1");
        k5.put("join", "a.a1 = l.k1");
        k5.put("projection", "l.k1");

        Map<String, String> k6 = new LinkedHashMap<>();
        k6.put("name", "K6_string_bigint_pair");
        k6.put("cols", "k1 STRING, k2 BIGINT");
        k6.put("vals", "('v1', CAST(1 AS BIGINT))");
        k6.put("srcCols", "a1, a2");
        k6.put("join", "a.a1 = l.k1 AND a.a2 = l.k2");
        k6.put("projection", "l.k1");

        return Stream.of(k1, k2, k3, k4, k5, k6);
    }

    @ParameterizedTest(name = "{index}: {0}")
    @MethodSource("shapes")
    void innerJoinMustSurfaceCandidateRows(Map<String, String> shape) throws Exception {
        wireMockServer.stubFor(
                post(urlEqualTo("/empty"))
                        .willReturn(
                                aResponse()
                                        .withStatus(200)
                                        .withHeader("Content-Type", "application/json")
                                        .withBody("")));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        String ddl =
                "CREATE TEMPORARY TABLE shape_lookup ("
                        + shape.get("cols")
                        + ", call_status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
                        + " call_completion_state STRING METADATA FROM 'http-completion-state' VIRTUAL"
                        + ") WITH ("
                        + "'connector'='http', 'format'='json',"
                        + "'url'='http://127.0.0.1:"
                        + SERVER_PORT
                        + "/empty',"
                        + "'lookup-method'='POST', 'async-polling'='true',"
                        + "'http.source.lookup.query-creator'='http-generic-json-query',"
                        + "'http.source.lookup.http-version'='HTTP_1_1',"
                        + "'http.source.lookup.connection.timeout'='5s',"
                        + "'http.source.lookup.request.timeout'='10000',"
                        + "'lookup.max-retries'='0',"
                        + "'http.source.lookup.continue-on-error'='true'"
                        + ")";
        tEnv.executeSql(ddl);

        tEnv.executeSql(
                "CREATE TEMPORARY VIEW probe_src AS SELECT "
                        + shape.get("srcCols")
                        + ", PROCTIME() AS proc_time FROM (VALUES "
                        + shape.get("vals")
                        + ") AS tt ("
                        + shape.get("srcCols")
                        + ")");

        org.apache.flink.table.api.TableResult result =
                tEnv.executeSql(
                        "SELECT "
                                + shape.get("projection")
                                + ", l.call_status_code, l.call_completion_state "
                                + "FROM probe_src a JOIN shape_lookup FOR SYSTEM_TIME AS OF"
                                + " a.proc_time AS l ON "
                                + shape.get("join"));

        SortedSet<Row> rows = collect(result, 1, 45);
        org.assertj.core.api.Assertions.assertThat(rows)
                .as(
                        "%s: INNER JOIN must surface the empty-200 candidate row with"
                                + " status/state filled",
                        shape.get("name"))
                .isNotEmpty();
        for (Row row : rows) {
            org.assertj.core.api.Assertions.assertThat(row.getField(row.getArity() - 2))
                    .as("%s: status_code", shape.get("name"))
                    .isEqualTo(200);
            org.assertj.core.api.Assertions.assertThat(row.getField(row.getArity() - 1))
                    .as("%s: completion", shape.get("name"))
                    .isEqualTo("SUCCESS");
        }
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
