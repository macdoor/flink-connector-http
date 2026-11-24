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
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.runtime.connector.source.LookupRuntimeProviderContext;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ASYNC-path candidate-row semantics with declared generic metadata columns (the 030 probe
 * configuration: async-polling=true, four VIRTUAL metadata columns declared, JSON format,
 * continue-on-error=true) — component level, driven through the REAL factory wiring ({@link
 * HttpLookupTableSource#getLookupRuntimeProvider}) so the converter chain and the async decorator
 * are the production ones, unlike the synchronous-only {@link LookupRowEmissionTest}.
 *
 * <p>Phenomenon under reproduction (42 controlled-stub probe, 2026-11-18): with declared metadata
 * columns and async polling, an empty-200 produced an all-NULL row including the metadata columns —
 * call facts not visible. Jar reconciliation is closed (42 jar == this tree, byte-level), so if
 * this suite reproduces the silence it is a component defect to fix here; if it stays green the
 * silence lives above the async function (planner / join operator), which the follow-up ITCase
 * shape covers.
 *
 * <p>DDL options mirror the probe: POST, async-polling=true, continue-on-error=true, max-retries=0,
 * JSON format, no cache.
 */
class AsyncLookupRowEmissionTest {

    private static final int SERVER_PORT = WireMockServerPortAllocator.getServerPort();
    private static final String ENDPOINT = "/async-emission";

    /** Probe-aligned lookup schema: physical key + payload, then the four generic metadata cols. */
    private static final ResolvedSchema LOOKUP_SCHEMA =
            ResolvedSchema.of(
                    Column.physical("id", org.apache.flink.table.api.DataTypes.STRING().notNull()),
                    Column.physical("payload", org.apache.flink.table.api.DataTypes.STRING()),
                    Column.metadata(
                            "err",
                            org.apache.flink.table.api.DataTypes.STRING(),
                            "error-string",
                            true),
                    Column.metadata(
                            "status_code",
                            org.apache.flink.table.api.DataTypes.INT(),
                            "http-status-code",
                            true),
                    Column.metadata(
                            "headers",
                            org.apache.flink.table.api.DataTypes.MAP(
                                    org.apache.flink.table.api.DataTypes.STRING(),
                                    org.apache.flink.table.api.DataTypes.ARRAY(
                                            org.apache.flink.table.api.DataTypes.STRING())),
                            "http-headers",
                            true),
                    Column.metadata(
                            "completion",
                            org.apache.flink.table.api.DataTypes.STRING(),
                            "http-completion-state",
                            true));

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
    void asyncPathMustSurfaceCallFactsForEmpty200AndBrokenJson() throws Exception {
        // ---------------------------------------------- empty-200: facts must reach the metadata
        // cols
        stub(200, "", "application/json");
        AsyncHttpTableLookupFunction function = openAsyncFunction();
        Collection<RowData> rows =
                function.asyncLookup(keyRow("1")).get(30, java.util.concurrent.TimeUnit.SECONDS);
        assertThat(rows)
                .as("empty-200 with declared metadata must emit exactly one candidate row")
                .hasSize(1);
        RowData row = rows.iterator().next();
        // produced row = physical(id, payload) + metadata(err, status_code, headers, completion)
        // R1g: join keys are now backfilled into the candidate row (BIGINT-key swallow fix)
        assertThat(field(row, 0)).as("physical id carries the backfilled join key").isEqualTo("1");
        assertThat(field(row, 1)).as("physical payload stays null").isNull();
        assertThat(field(row, 3)).as("http-status-code must carry the 200").isEqualTo("200");
        assertThat(field(row, 5))
                .as("http-completion-state must carry SUCCESS")
                .isEqualTo("SUCCESS");
        function.close();

        // --------------------------------------- 200 + non-JSON: UNABLE + raw body in error-string
        stub(200, "<html>service-busy</html>", "text/html");
        function = openAsyncFunction();
        rows = function.asyncLookup(keyRow("2")).get(30, java.util.concurrent.TimeUnit.SECONDS);
        assertThat(rows).as("non-JSON 200 must emit one candidate row").hasSize(1);
        row = rows.iterator().next();
        assertThat(field(row, 3)).isEqualTo("200");
        assertThat(field(row, 5)).isEqualTo("UNABLE_TO_DESERIALIZE_RESPONSE");
        assertThat(field(row, 2)).as("raw body preserved").isEqualTo("<html>service-busy</html>");
        function.close();

        // --------------------------------------------------------- non-2xx: HTTP_ERROR_STATUS +
        // envelope
        String envelope = "{\"error_code\":\"E50002\",\"message\":\"boom\"}";
        stub(500, envelope, "application/json");
        function = openAsyncFunction();
        rows = function.asyncLookup(keyRow("3")).get(30, java.util.concurrent.TimeUnit.SECONDS);
        assertThat(rows).as("non-2xx must emit one candidate row").hasSize(1);
        row = rows.iterator().next();
        assertThat(field(row, 3)).isEqualTo("500");
        assertThat(field(row, 5)).isEqualTo("HTTP_ERROR_STATUS");
        assertThat(field(row, 2)).isEqualTo(envelope);
        function.close();
    }

    // --------------------------------------------------------------------------------------------
    // Wiring: the REAL production assembly — DDL options -> HttpLookupTableSourceFactory ->
    // HttpLookupTableSource -> getLookupRuntimeProvider (async branch) ->
    // AsyncHttpTableLookupFunction
    // --------------------------------------------------------------------------------------------

    private void stub(int status, String body, String contentType) {
        wireMockServer.stubFor(
                post(urlEqualTo(ENDPOINT))
                        .withHeader("Content-Type", equalTo("application/json"))
                        .willReturn(
                                aResponse()
                                        .withStatus(status)
                                        .withHeader("Content-Type", contentType)
                                        .withBody(body)));
    }

    private AsyncHttpTableLookupFunction openAsyncFunction() throws Exception {
        Map<String, String> options = new LinkedHashMap<>();
        options.put("connector", "http");
        options.put("format", "json");
        options.put("lookup-method", "POST");
        options.put("url", "http://127.0.0.1:" + SERVER_PORT + ENDPOINT);
        options.put("async-polling", "true");
        options.put("http.source.lookup.query-creator", "http-generic-json-query");
        options.put("http.source.lookup.header.Content-Type", "application/json");
        options.put("http.source.lookup.continue-on-error", "true");
        options.put("lookup.max-retries", "0");
        // bare-integer milliseconds, production convention
        options.put("http.source.lookup.request.timeout", "30000");

        HttpLookupTableSource tableSource =
                (HttpLookupTableSource) FactoryMocks.createTableSource(LOOKUP_SCHEMA, options);
        // mimic what the planner does for declared (VIRTUAL) metadata columns: hand the metadata
        // keys to the source before the runtime provider is created. FactoryMocks alone does not
        // call applyReadableMetadata — without this the converters stay empty and the test would
        // measure the wrong thing.
        tableSource.applyReadableMetadata(
                java.util.List.of(
                        "error-string",
                        "http-status-code",
                        "http-headers",
                        "http-completion-state"),
                LOOKUP_SCHEMA.toSourceRowDataType());
        LookupTableSource.LookupRuntimeProvider provider =
                tableSource.getLookupRuntimeProvider(
                        new LookupRuntimeProviderContext(new int[][] {{0}}, false));
        AsyncHttpTableLookupFunction function =
                (AsyncHttpTableLookupFunction)
                        ((AsyncLookupFunctionProvider) provider).createAsyncLookupFunction();

        FunctionContext context = mock(FunctionContext.class);
        when(context.getMetricGroup()).thenReturn(new UnregisteredMetricsGroup());
        function.open(context);
        return function;
    }

    private static RowData keyRow(String id) {
        return org.apache.flink.table.data.GenericRowData.of(
                org.apache.flink.table.data.StringData.fromString(id));
    }

    private static String field(RowData row, int pos) {
        Object value =
                row instanceof org.apache.flink.table.data.GenericRowData
                        ? ((org.apache.flink.table.data.GenericRowData) row).getField(pos)
                        : null;
        return value == null ? null : value.toString();
    }
}
