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
 * K5 shape (single BIGINT key + declared metadata) with a NORMAL 200 payload response —
 * discriminates whether the BIGINT-key defect is limited to the empty-200 candidate-row path or
 * also hits the matched-row path (data loss).
 */
@ExtendWith(MiniClusterExtension.class)
class BigintKeyNormalResponseTest {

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

    @Test
    void bigintKeyWithPayload200MustReturnMatchedRows() throws Exception {
        wireMockServer.stubFor(
                post(urlEqualTo("/ok"))
                        .willReturn(
                                aResponse()
                                        .withStatus(200)
                                        .withHeader("Content-Type", "application/json")
                                        .withBody("{\"k1\":1,\"payload\":\"p-ok\"}")));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE shape_lookup ("
                        + "k1 BIGINT,"
                        + "payload STRING,"
                        + "call_status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
                        + "call_completion_state STRING METADATA FROM 'http-completion-state' VIRTUAL"
                        + ") WITH ("
                        + "'connector'='http', 'format'='json',"
                        + "'url'='http://127.0.0.1:"
                        + SERVER_PORT
                        + "/ok',"
                        + "'lookup-method'='POST', 'async-polling'='true',"
                        + "'http.source.lookup.query-creator'='http-generic-json-query',"
                        + "'http.source.lookup.http-version'='HTTP_1_1',"
                        + "'http.source.lookup.connection.timeout'='5s',"
                        + "'http.source.lookup.request.timeout'='10000',"
                        + "'lookup.max-retries'='0',"
                        + "'http.source.lookup.continue-on-error'='true'"
                        + ")");

        tEnv.executeSql(
                "CREATE TEMPORARY VIEW probe_src AS SELECT CAST(1 AS BIGINT) AS a1,"
                        + " PROCTIME() AS proc_time");

        org.apache.flink.table.api.TableResult result =
                tEnv.executeSql(
                        "SELECT l.k1, l.payload, l.call_status_code, l.call_completion_state "
                                + "FROM probe_src a JOIN shape_lookup FOR SYSTEM_TIME AS OF"
                                + " a.proc_time AS l ON a.a1 = l.k1");

        SortedSet<Row> rows = collect(result, 1, 45);
        assertThat(rows)
                .as("BIGINT key + normal 200 payload must return the matched row")
                .isNotEmpty();
        for (Row row : rows) {
            assertThat(row.getField(2)).as("status_code").isEqualTo(200);
            assertThat(row.getField(3)).as("completion").isEqualTo("SUCCESS");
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
