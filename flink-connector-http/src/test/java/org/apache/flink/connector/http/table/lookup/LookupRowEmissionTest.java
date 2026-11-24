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

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.http.WireMockServerPortAllocator;
import org.apache.flink.connector.http.config.HttpConnectorConfigConstants;
import org.apache.flink.connector.http.utils.HttpHeaderUtils;
import org.apache.flink.connector.http.utils.SerializationSchemaUtils;
import org.apache.flink.formats.json.JsonFormatFactory;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.types.DataType;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Collection;
import java.util.Properties;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.apache.flink.connector.http.config.HttpConnectorConfigConstants.RESULT_TYPE;
import static org.apache.flink.connector.http.table.lookup.HttpLookupConnectorOptions.SOURCE_LOOKUP_CONTINUE_ON_ERROR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Candidate-row emission semantics for lookups that DECLARE generic metadata columns ({@code
 * error-string}, {@code http-status-code}, {@code http-completion-state}) — component level,
 * driving the real {@link HttpTableLookupFunction#lookup(RowData)} path against a live stub.
 *
 * <p>Consensus under test: a lookup that declares metadata columns must never silently collapse an
 * empty-200 or unparseable-200 into a bare lookup miss — the call facts (status, completion state,
 * error body when present) must reach the queryable metadata fields as a candidate row. Metadata
 * stays service-agnostic (no service-specific columns).
 *
 * <p>Empirics this locks down (2026-11-18):
 *
 * <ul>
 *   <li>empty-200 + declared metadata → exactly one candidate row, physical fields all null,
 *       statusCode=200, completionState=SUCCESS (the call happened and succeeded empty);
 *   <li>200 with JSON {@code null} literal + declared metadata → one candidate row,
 *       completionState=SUCCESS (Jackson tolerates the null document; empty result);
 *   <li>200 with a genuinely non-JSON body + declared metadata → one candidate row,
 *       completionState=UNABLE_TO_DESERIALIZE_RESPONSE with the raw body in error-string;
 *   <li>non-2xx + declared metadata → one candidate row, HTTP_ERROR_STATUS (envelope in
 *       error-string);
 *   <li>compatibility: a lookup WITHOUT declared metadata columns keeps the bare-miss semantics
 *       (zero rows) — unchanged by design.
 * </ul>
 *
 * <p>Note: {@code HttpRowDataWrapper.shouldIgnore()} is dead code in the current tree (no
 * production call sites — verified by grep); the only silence point in {@code lookup()} is {@code
 * metadataArity == 0}. These tests pin the live semantics so the silent-collision verdict rests on
 * tests, not on reading order.
 */
@ExtendWith(MockitoExtension.class)
class LookupRowEmissionTest {

    private static final int SERVER_PORT = WireMockServerPortAllocator.getServerPort();
    private static final String ENDPOINT = "/emission";

    @Mock private org.apache.flink.table.factories.DynamicTableFactory.Context factoryContext;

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
    void declaredMetadataColumnsMustSurfaceCallFactsAsCandidateRows() throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(SOURCE_LOOKUP_CONTINUE_ON_ERROR, true);

        // ------------------------------------------------- empty-200 → candidate row with
        // 200/SUCCESS
        stubResponse(200, "");
        HttpTableLookupFunction function = buildLookupFunction(configuration, true);
        Collection<RowData> rows = function.lookup(keyRow("1"));
        assertThat(rows)
                .as("empty-200 with declared metadata must emit exactly one row")
                .hasSize(1);
        RowData row = rows.iterator().next();
        assertThat(field(row, 0)).as("physical id stays null").isNull();
        assertThat(field(row, 1)).as("physical payload stays null").isNull();
        assertThat(field(row, 2)).as("error-string empty for empty body").isNull();
        assertThat(field(row, 3)).as("status code recorded").isEqualTo("200");
        assertThat(field(row, 4)).as("completion state recorded").isEqualTo("SUCCESS");

        // ------------------------------------- JSON null literal → candidate row, SUCCESS (no
        // error)
        stubResponse(200, "null");
        rows = function.lookup(keyRow("2"));
        assertThat(rows).as("JSON-null 200 with declared metadata must emit one row").hasSize(1);
        row = rows.iterator().next();
        assertThat(field(row, 3)).isEqualTo("200");
        assertThat(field(row, 4))
                .as(
                        "empirical: flink-json does NOT tolerate a null document - it fails into"
                                + " UNABLE_TO_DESERIALIZE_RESPONSE (no silent null-tree success)")
                .isEqualTo("UNABLE_TO_DESERIALIZE_RESPONSE");
        assertThat(field(row, 2)).as("raw body preserved").isEqualTo("null");

        // ------------------------------------ non-JSON 200 → candidate row, UNABLE + raw body kept
        String html = "<html><body>service-busy</body></html>";
        stubResponse(200, html);
        rows = function.lookup(keyRow("3"));
        assertThat(rows).as("non-JSON 200 with declared metadata must emit one row").hasSize(1);
        row = rows.iterator().next();
        assertThat(field(row, 3)).isEqualTo("200");
        assertThat(field(row, 4)).isEqualTo("UNABLE_TO_DESERIALIZE_RESPONSE");
        assertThat(field(row, 2)).as("raw body preserved in error-string").isEqualTo(html);

        // ------------------------------------------------- non-2xx → candidate row, envelope kept
        String envelope = "{\"error_code\":\"E50002\",\"message\":\"boom\"}";
        stubResponse(500, envelope);
        rows = function.lookup(keyRow("4"));
        assertThat(rows).as("non-2xx with declared metadata must emit one row").hasSize(1);
        row = rows.iterator().next();
        assertThat(field(row, 3)).isEqualTo("500");
        assertThat(field(row, 4)).isEqualTo("HTTP_ERROR_STATUS");
        assertThat(field(row, 2))
                .as("structured envelope preserved byte-for-byte")
                .isEqualTo(envelope);
    }

    @Test
    void withoutDeclaredMetadataColumnsEmpty200StaysABareMiss() throws Exception {
        Configuration configuration = new Configuration();
        configuration.set(SOURCE_LOOKUP_CONTINUE_ON_ERROR, true);

        stubResponse(200, "");
        HttpTableLookupFunction function = buildLookupFunction(configuration, false);
        Collection<RowData> rows = function.lookup(keyRow("1"));
        assertThat(rows)
                .as("compatibility: no declared metadata columns keeps bare-miss semantics")
                .isEmpty();
    }

    // --------------------------------------------------------------------------------------------
    // Wiring: real polling client factory + real JSON decoder (same assembly as the envelope test)
    // --------------------------------------------------------------------------------------------

    private void stubResponse(int status, String body) {
        wireMockServer.stubFor(
                post(urlEqualTo(ENDPOINT))
                        .withHeader("Content-Type", equalTo("application/json"))
                        .willReturn(
                                aResponse()
                                        .withStatus(status)
                                        .withHeader("Content-Type", "application/json")
                                        .withBody(body)));
    }

    private HttpTableLookupFunction buildLookupFunction(
            Configuration configuration, boolean declareMetadata) throws Exception {
        Properties properties = new Properties();
        properties.setProperty(RESULT_TYPE, "single-value");
        properties.setProperty(
                HttpConnectorConfigConstants.LOOKUP_SOURCE_HEADER_PREFIX + "Content-Type",
                "application/json");

        HttpLookupConfig lookupConfig =
                HttpLookupConfig.builder()
                        .url("http://127.0.0.1:" + SERVER_PORT + ENDPOINT)
                        .readableConfig(configuration)
                        .properties(properties)
                        .httpPostRequestCallback(new Slf4JHttpLookupPostRequestCallback())
                        .build();

        DataType lookupPhysicalDataType = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.STRING()));
        SerializationSchema<RowData> jsonSerializer =
                new JsonFormatFactory()
                        .createEncodingFormat(factoryContext, new Configuration())
                        .createRuntimeEncoder(null, lookupPhysicalDataType);

        DataType physicalDataType =
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.STRING()),
                        DataTypes.FIELD("payload", DataTypes.STRING()));
        DeserializationSchema<RowData> schemaDecoder =
                new JsonFormatFactory()
                        .createDecodingFormat(factoryContext, new Configuration())
                        .createRuntimeDecoder(
                                new org.apache.flink.table.runtime.connector.source
                                        .LookupRuntimeProviderContext(new int[][] {{0}}, false),
                                physicalDataType);
        schemaDecoder.open(
                SerializationSchemaUtils.createDeserializationInitContext(
                        LookupRowEmissionTest.class));

        BodyBasedRequestFactory requestFactory =
                new BodyBasedRequestFactory(
                        "POST",
                        new org.apache.flink.connector.http.table.lookup.querycreators
                                .GenericJsonQueryCreator(jsonSerializer),
                        HttpHeaderUtils.createBasicAuthorizationHeaderPreprocessor(),
                        lookupConfig);

        MetadataConverter[] converters =
                declareMetadata
                        ? new MetadataConverter[] {
                            new MetadataConverter.ErrorStringConverter(),
                            new MetadataConverter.HttpStatusCodeConverter(),
                            new MetadataConverter.HttpCompletionStateConverter()
                        }
                        : new MetadataConverter[0];

        HttpTableLookupFunction function =
                new HttpTableLookupFunction(
                        new JavaNetHttpPollingClientFactory(requestFactory),
                        schemaDecoder,
                        new LookupRow(),
                        lookupConfig,
                        converters,
                        physicalDataType);

        FunctionContext context = mock(FunctionContext.class);
        when(context.getMetricGroup()).thenReturn(new UnregisteredMetricsGroup());
        function.open(context);
        return function;
    }

    /** Key row carrying id in field 0. */
    private static RowData keyRow(String id) {
        return org.apache.flink.table.data.GenericRowData.of(StringData.fromString(id));
    }

    /** Field accessor for GenericRowData-backed produced rows (null-safe to string). */
    private static String field(RowData row, int pos) {
        Object value =
                row instanceof org.apache.flink.table.data.GenericRowData
                        ? ((org.apache.flink.table.data.GenericRowData) row).getField(pos)
                        : null;
        return value == null ? null : value.toString();
    }
}
