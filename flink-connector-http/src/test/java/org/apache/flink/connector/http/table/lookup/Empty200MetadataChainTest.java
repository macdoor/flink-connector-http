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
import com.github.tomakehurst.wiremock.client.WireMock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.ArrayList;
import java.util.List;
import java.util.SortedSet;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * FULL-CHAIN reproduction (planner assembly included) for the 42 phenomenon (controlled-stub probe,
 * 2026-11-18): declared generic VIRTUAL metadata columns + async polling + LEFT JOIN over an
 * empty-200 lookup — probe printed an all-NULL row including the metadata columns, call facts not
 * visible.
 *
 * <p>Component-level suites are green ({@link LookupRowEmissionTest} sync, {@link
 * AsyncLookupRowEmissionTest} async with an explicit {@code applyReadableMetadata} call mimicking
 * the planner). This suite closes the remaining layer: the real planner path — table declared with
 * {@code METADATA FROM ... VIRTUAL} columns through {@code StreamTableEnvironment}, LEFT JOIN on
 * proc-time, bounded datagen source — the exact shape of the 030 probe minus the gateway.
 *
 * <p>Verdict semantics: metadata values present in the joined rows = component + planner chain
 * innocent, the 42 silence lives in the probe/gateway assembly (hand back with the discrimination
 * steps). All-NULL metadata here = the defect is reproducible above the async function and must be
 * rooted out inside this connector repo.
 */
@ExtendWith(MiniClusterExtension.class)
class Empty200MetadataChainTest {
    private static final int SERVER_PORT = WireMockServerPortAllocator.getServerPort();
    private static final String ENDPOINT = "/itcase-empty";

    private WireMockServer wireMockServer;

    @BeforeEach
    void setup() {
        wireMockServer = new WireMockServer(SERVER_PORT);
        wireMockServer.start();
        WireMock.configureFor(SERVER_PORT);
    }

    @AfterEach
    void tearDown() {
        if (wireMockServer != null) {
            wireMockServer.stop();
        }
    }

    @Test
    void leftJoinWithDeclaredMetadataMustCarryCallFactsOnEmpty200() throws Exception {
        // empty-200 stub (probe form ③)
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
                "CREATE TABLE http_lookup ("
                        + "id STRING,"
                        + "payload STRING,"
                        + "err STRING METADATA FROM 'error-string' VIRTUAL,"
                        + "status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
                        + "completion STRING METADATA FROM 'http-completion-state' VIRTUAL"
                        + ") WITH ("
                        + "'connector'='http',"
                        + "'format'='json',"
                        + "'lookup-method'='POST',"
                        + "'url'='http://127.0.0.1:"
                        + SERVER_PORT
                        + ENDPOINT
                        + "',"
                        + "'async-polling'='true',"
                        + "'http.source.lookup.query-creator'='http-generic-json-query',"
                        + "'http.source.lookup.header.Content-Type'='application/json',"
                        + "'http.source.lookup.continue-on-error'='true',"
                        + "'lookup.max-retries'='0',"
                        + "'http.source.lookup.request.timeout'='30000'"
                        + ")";
        tEnv.executeSql(lookupDdl);

        String probeDdl =
                "CREATE TABLE probe_src ("
                        + "id STRING,"
                        + "proc_time AS PROCTIME()"
                        + ") WITH ("
                        + "'connector'='datagen',"
                        + "'rows-per-second'='1',"
                        + "'number-of-rows'='4',"
                        + "'fields.id.kind'='sequence',"
                        + "'fields.id.start'='1',"
                        + "'fields.id.end'='4'"
                        + ")";
        tEnv.executeSql(probeDdl);

        org.apache.flink.table.api.TableResult result =
                tEnv.executeSql(
                        "SELECT p.id AS probe_id, l.payload, l.err, l.status_code, l.completion "
                                + "FROM probe_src AS p "
                                + "LEFT JOIN http_lookup FOR SYSTEM_TIME AS OF p.proc_time AS l "
                                + "ON p.id = l.id");

        SortedSet<Row> rows = collectRows(result, 4, 60);
        assertThat(rows).as("LEFT JOIN must yield one row per probe key").hasSize(4);

        // Every row must carry the call facts: the lookup was executed (empty-200), so
        // status_code=200 and completion=SUCCESS must be visible — NOT all-NULL.
        List<String> verdicts = new ArrayList<>();
        for (Row row : rows) {
            Object statusCode = row.getField(3);
            Object completion = row.getField(4);
            verdicts.add(statusCode + "/" + completion);
        }
        assertThat(verdicts)
                .as(
                        "empty-200 call facts must be visible in the metadata columns; got %s. "
                                + "All-NULL verdicts mean the candidate row was swallowed above the"
                                + " async function (component defect); 200/SUCCESS verdicts mean the"
                                + " chain is innocent and the 42 silence lives in the probe assembly",
                        verdicts)
                .allSatisfy(v -> assertThat(v).isEqualTo("200/SUCCESS"));
    }

    @Test
    void innerJoinWithDeclaredMetadataMustEmitCandidateRowOnEmpty200() throws Exception {
        // empty-200 stub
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
                "CREATE TABLE http_lookup ("
                        + "id STRING,"
                        + "payload STRING,"
                        + "err STRING METADATA FROM 'error-string' VIRTUAL,"
                        + "status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
                        + "completion STRING METADATA FROM 'http-completion-state' VIRTUAL"
                        + ") WITH ("
                        + "'connector'='http',"
                        + "'format'='json',"
                        + "'lookup-method'='POST',"
                        + "'url'='http://127.0.0.1:"
                        + SERVER_PORT
                        + ENDPOINT
                        + "',"
                        + "'async-polling'='true',"
                        + "'http.source.lookup.query-creator'='http-generic-json-query',"
                        + "'http.source.lookup.header.Content-Type'='application/json',"
                        + "'http.source.lookup.continue-on-error'='true',"
                        + "'lookup.max-retries'='0',"
                        + "'http.source.lookup.request.timeout'='30000'"
                        + ")";
        tEnv.executeSql(lookupDdl);

        String probeDdl =
                "CREATE TABLE probe_src ("
                        + "id STRING,"
                        + "proc_time AS PROCTIME()"
                        + ") WITH ("
                        + "'connector'='datagen',"
                        + "'rows-per-second'='1',"
                        + "'number-of-rows'='4',"
                        + "'fields.id.kind'='sequence',"
                        + "'fields.id.start'='1',"
                        + "'fields.id.end'='4'"
                        + ")";
        tEnv.executeSql(probeDdl);

        // INNER JOIN: a bare miss yields ZERO rows; the candidate row yields one row per key
        org.apache.flink.table.api.TableResult result =
                tEnv.executeSql(
                        "SELECT p.id AS probe_id, l.err, l.status_code, l.completion "
                                + "FROM probe_src AS p "
                                + "JOIN http_lookup FOR SYSTEM_TIME AS OF p.proc_time AS l "
                                + "ON p.id = l.id");

        SortedSet<Row> rows = collectRows(result, 4, 60);
        assertThat(rows)
                .as(
                        "INNER JOIN must surface the empty-200 candidate rows (one per key with"
                                + " metadata values). Zero rows = candidate swallowed above the async"
                                + " function (component defect); four 200/SUCCESS rows = chain"
                                + " innocent")
                .hasSize(4);
        for (Row row : rows) {
            assertThat(row.getField(2)).isEqualTo(200);
            assertThat(row.getField(3)).isEqualTo("SUCCESS");
        }
    }

    @Test
    void badJson200WithIgnoreParseErrorsMustStillCarryCallFacts() throws Exception {
        // probe form ④ with the production-common tolerant format option
        wireMockServer.stubFor(
                post(urlEqualTo(ENDPOINT))
                        .willReturn(
                                aResponse()
                                        .withStatus(200)
                                        .withHeader("Content-Type", "text/html")
                                        .withBody("<html>busy</html>")));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        String lookupDdl =
                "CREATE TABLE http_lookup ("
                        + "id STRING,"
                        + "payload STRING,"
                        + "err STRING METADATA FROM 'error-string' VIRTUAL,"
                        + "status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
                        + "completion STRING METADATA FROM 'http-completion-state' VIRTUAL"
                        + ") WITH ("
                        + "'connector'='http',"
                        + "'format'='json',"
                        + "'json.ignore-parse-errors'='true',"
                        + "'lookup-method'='POST',"
                        + "'url'='http://127.0.0.1:"
                        + SERVER_PORT
                        + ENDPOINT
                        + "',"
                        + "'async-polling'='true',"
                        + "'http.source.lookup.query-creator'='http-generic-json-query',"
                        + "'http.source.lookup.header.Content-Type'='application/json',"
                        + "'http.source.lookup.continue-on-error'='true',"
                        + "'lookup.max-retries'='0',"
                        + "'http.source.lookup.request.timeout'='30000'"
                        + ")";
        tEnv.executeSql(lookupDdl);

        String probeDdl =
                "CREATE TABLE probe_src ("
                        + "id STRING,"
                        + "proc_time AS PROCTIME()"
                        + ") WITH ("
                        + "'connector'='datagen',"
                        + "'rows-per-second'='1',"
                        + "'number-of-rows'='4',"
                        + "'fields.id.kind'='sequence',"
                        + "'fields.id.start'='1',"
                        + "'fields.id.end'='4'"
                        + ")";
        tEnv.executeSql(probeDdl);

        org.apache.flink.table.api.TableResult result =
                tEnv.executeSql(
                        "SELECT p.id AS probe_id, l.payload, l.err, l.status_code, l.completion "
                                + "FROM probe_src AS p "
                                + "LEFT JOIN http_lookup FOR SYSTEM_TIME AS OF p.proc_time AS l "
                                + "ON p.id = l.id");

        SortedSet<Row> rows = collectRows(result, 4, 60);
        assertThat(rows).hasSize(4);
        // Ledger record (matches the R1c boundary): with ignore-parse-errors the bad-JSON body is
        // tolerated at the FORMAT layer, so completion=SUCCESS and error-string=NULL — but
        // status_code=200 MUST still be visible. All-NULL = candidate swallowed (component defect).
        for (Row row : rows) {
            assertThat(row.getField(3))
                    .as("status_code must stay visible even with ignore-parse-errors")
                    .isEqualTo(200);
        }
    }

    @Test
    void partialCacheWrappedAsyncMustStillCarryCallFactsOnEmpty200() throws Exception {
        // empty-200 stub — cache-wrapped variant: the last untested in-component dimension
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
                "CREATE TABLE http_lookup ("
                        + "id STRING,"
                        + "payload STRING,"
                        + "err STRING METADATA FROM 'error-string' VIRTUAL,"
                        + "status_code INT METADATA FROM 'http-status-code' VIRTUAL,"
                        + "completion STRING METADATA FROM 'http-completion-state' VIRTUAL"
                        + ") WITH ("
                        + "'connector'='http',"
                        + "'format'='json',"
                        + "'lookup-method'='POST',"
                        + "'url'='http://127.0.0.1:"
                        + SERVER_PORT
                        + ENDPOINT
                        + "',"
                        + "'async-polling'='true',"
                        + "'http.source.lookup.query-creator'='http-generic-json-query',"
                        + "'http.source.lookup.header.Content-Type'='application/json',"
                        + "'http.source.lookup.continue-on-error'='true',"
                        + "'lookup.max-retries'='0',"
                        + "'http.source.lookup.request.timeout'='30000',"
                        + "'lookup.cache'='PARTIAL',"
                        + "'lookup.partial-cache.expire-after-write'='10 min',"
                        + "'lookup.partial-cache.max-rows'='1000'"
                        + ")";
        tEnv.executeSql(lookupDdl);

        String probeDdl =
                "CREATE TABLE probe_src ("
                        + "id STRING,"
                        + "proc_time AS PROCTIME()"
                        + ") WITH ("
                        + "'connector'='datagen',"
                        + "'rows-per-second'='1',"
                        + "'number-of-rows'='4',"
                        + "'fields.id.kind'='sequence',"
                        + "'fields.id.start'='1',"
                        + "'fields.id.end'='4'"
                        + ")";
        tEnv.executeSql(probeDdl);

        org.apache.flink.table.api.TableResult result =
                tEnv.executeSql(
                        "SELECT p.id AS probe_id, l.payload, l.err, l.status_code, l.completion "
                                + "FROM probe_src AS p "
                                + "LEFT JOIN http_lookup FOR SYSTEM_TIME AS OF p.proc_time AS l "
                                + "ON p.id = l.id");

        SortedSet<Row> rows = collectRows(result, 4, 60);
        assertThat(rows).hasSize(4);
        List<String> verdicts = new ArrayList<>();
        for (Row row : rows) {
            verdicts.add(row.getField(3) + "/" + row.getField(4));
        }
        assertThat(verdicts)
                .as(
                        "cache-wrapped async must still surface call facts; got %s. All-NULL = the"
                                + " cache layer swallows the candidate row (component defect)",
                        verdicts)
                .allSatisfy(v -> assertThat(v).isEqualTo("200/SUCCESS"));
    }

    private static SortedSet<Row> collectRows(
            org.apache.flink.table.api.TableResult result, int expected, long timeoutSeconds)
            throws Exception {
        java.util.SortedSet<Row> rows =
                new java.util.TreeSet<>(
                        (o1, o2) ->
                                String.valueOf(o1.getField(0))
                                        .compareTo(String.valueOf(o2.getField(0))));
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        try (org.apache.flink.util.CloseableIterator<Row> it = result.collect()) {
            while (rows.size() < expected && System.nanoTime() < deadline && it.hasNext()) {
                rows.add(it.next());
            }
        }
        return rows;
    }
}
