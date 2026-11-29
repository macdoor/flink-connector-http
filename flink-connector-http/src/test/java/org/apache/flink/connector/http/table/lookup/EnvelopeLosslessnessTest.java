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
import org.apache.flink.connector.http.table.lookup.querycreators.GenericJsonQueryCreator;
import org.apache.flink.connector.http.utils.HttpHeaderUtils;
import org.apache.flink.connector.http.utils.HttpJsonUtils;
import org.apache.flink.connector.http.utils.SerializationSchemaUtils;
import org.apache.flink.formats.json.JsonFormatFactory;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.connector.source.LookupRuntimeProviderContext;
import org.apache.flink.table.types.DataType;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.net.http.HttpClient;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.apache.flink.connector.http.config.HttpConnectorConfigConstants.RESULT_TYPE;
import static org.apache.flink.connector.http.table.lookup.HttpLookupConnectorOptions.SOURCE_LOOKUP_CONTINUE_ON_ERROR;
import static org.apache.flink.connector.http.table.lookup.HttpLookupConnectorOptions.SOURCE_LOOKUP_HTTP_IGNORED_RESPONSE_CODES;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Envelope losslessness for structured service errors on the generic lookup metadata fields
 * (component level; drives the real {@link JavaNetHttpPollingClient#pull(RowData)} path against a
 * live stub server).
 *
 * <p>Consensus under test: expand/extract-style services return structured error envelopes; the
 * connector must preserve them losslessly in the EXISTING generic metadata fields ({@code
 * error-string}, {@code http-status-code}, {@code http-headers}, {@code http-completion-state}) —
 * no service-specific columns — and a failed call must never be represented as a successful
 * completion.
 *
 * <p>Phases:
 *
 * <ul>
 *   <li><b>non-2xx + structured envelope</b> (100 KB): completionState=HTTP_ERROR_STATUS,
 *       statusCode echoed, error-string keeps the leading 4 KB with a truncation marker, custom
 *       response header preserved, zero data rows.
 *   <li><b>non-2xx + empty body</b>: HTTP_ERROR_STATUS with empty error-string — nothing is
 *       fabricated.
 *   <li><b>2xx + non-JSON body</b> (100 KB): UNABLE_TO_DESERIALIZE_RESPONSE with error-string
 *       keeping the leading 4 KB of the raw body plus a truncation marker.
 *   <li><b>ignored status code</b> (404 configured): IGNORE_STATUS_CODE with zero data rows — the
 *       lookup layer produces no fake-success row (envelope body is deliberately not surfaced for
 *       ignored codes: by design an ignored code is a miss; statusCode still recorded).
 *   <li><b>2xx + valid JSON</b> (contrast): SUCCESS with the payload decoded.
 * </ul>
 *
 * <p>Boundary note (ledger, not a defect): with format option {@code json.ignore-parse-errors=true}
 * a 2xx + non-JSON body is tolerated at the FORMAT layer and collapses to an empty success result —
 * the raw body then never reaches the wrapper. Callers who need the envelope must keep the default
 * (false); the connector-side failure path tested here is the default configuration.
 */
@ExtendWith(MockitoExtension.class)
class EnvelopeLosslessnessTest {

    private static final int SERVER_PORT = WireMockServerPortAllocator.getServerPort();
    private static final String ENDPOINT = "/envelope";
    private static final String TRACE_HEADER = "X-Envelope-Trace";
    private static final String TRACE_VALUE = "trace-42";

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
    void structuredEnvelopeMustSurviveIntoGenericMetadata() throws Exception {
        // ---------------------------------------------------------- phase 1: non-2xx + big
        // envelope
        String envelope = buildEnvelope(100 * 1024);
        stubResponse(500, envelope);
        JavaNetHttpPollingClient client = buildClient(new Configuration());
        HttpRowDataWrapper wrapper = client.pull(keyRow("7"));

        assertThat(wrapper.getData()).as("failed call must produce zero data rows").isEmpty();
        assertThat(wrapper.getHttpCompletionState())
                .as("failure must not be represented as a successful completion")
                .isEqualTo(HttpCompletionState.HTTP_ERROR_STATUS)
                .isNotEqualTo(HttpCompletionState.SUCCESS);
        assertThat(wrapper.getHttpStatusCode()).isEqualTo(500);
        assertThat(wrapper.getErrorMessage())
                .as(
                        "structured error envelope must reach error-string (capped at 4 KB, truncation marked)")
                .startsWith(envelope.substring(0, HttpJsonUtils.MAX_ERROR_MESSAGE_LENGTH))
                .contains("truncated, original length " + envelope.length() + " chars");
        assertThat(headerValues(wrapper, TRACE_HEADER))
                .as("response headers must be preserved in http-headers")
                .containsExactly(TRACE_VALUE);

        // ---------------------------------------------------------- phase 2: non-2xx + empty body
        stubResponse(503, "");
        wrapper = client.pull(keyRow("8"));
        assertThat(wrapper.getData()).isEmpty();
        assertThat(wrapper.getHttpCompletionState())
                .isEqualTo(HttpCompletionState.HTTP_ERROR_STATUS);
        assertThat(wrapper.getHttpStatusCode()).isEqualTo(503);
        assertThat(wrapper.getErrorMessage())
                .as("empty body stays empty; nothing fabricated")
                .isEmpty();

        // ---------------------------------------------------------- phase 3: 2xx + non-JSON body
        String html = "<html><body>" + "x".repeat(100 * 1024) + "</body></html>";
        stubResponse(200, html);
        wrapper = client.pull(keyRow("9"));
        assertThat(wrapper.getData()).isEmpty();
        assertThat(wrapper.getHttpCompletionState())
                .isEqualTo(HttpCompletionState.UNABLE_TO_DESERIALIZE_RESPONSE);
        assertThat(wrapper.getHttpStatusCode()).isEqualTo(200);
        assertThat(wrapper.getErrorMessage())
                .as("raw non-JSON body must reach error-string (capped at 4 KB, truncation marked)")
                .startsWith(html.substring(0, HttpJsonUtils.MAX_ERROR_MESSAGE_LENGTH))
                .contains("truncated, original length " + html.length() + " chars");

        // ---------------------------------------------------------- phase 5: 2xx + valid JSON
        // (contrast)
        stubResponse(200, "{\"id\":\"7\",\"payload\":\"p-ok\"}");
        wrapper = client.pull(keyRow("7"));
        assertThat(wrapper.getHttpCompletionState())
                .as("healthy response must stay SUCCESS")
                .isEqualTo(HttpCompletionState.SUCCESS);
        assertThat(wrapper.getErrorMessage()).isNull();
        assertThat(wrapper.getData()).hasSize(1);
    }

    @Test
    void ignoredStatusCodeMustNotProduceAFakeSuccessRow() throws Exception {
        String envelope = "{\"error_code\":\"E40401\",\"message\":\"not found\"}";
        stubResponse(404, envelope);

        Configuration configuration = new Configuration();
        configuration.set(SOURCE_LOOKUP_HTTP_IGNORED_RESPONSE_CODES, "404");
        JavaNetHttpPollingClient client = buildClient(configuration);
        HttpRowDataWrapper wrapper = client.pull(keyRow("404"));

        assertThat(wrapper.getData())
                .as("ignored code must yield zero data rows at the lookup layer")
                .isEmpty();
        assertThat(wrapper.getHttpCompletionState())
                .as("ignored code must surface as IGNORE_STATUS_CODE, never SUCCESS-with-data")
                .isEqualTo(HttpCompletionState.IGNORE_STATUS_CODE);
        assertThat(wrapper.getHttpStatusCode()).isEqualTo(404);
    }

    // --------------------------------------------------------------------------------------------
    // Wiring: real polling client against the live stub (same assembly as JavaNetHttpPollingClient
    // ConnectionTest): JDK HttpClient + real JSON decoder + BodyBasedRequestFactory(POST).
    // --------------------------------------------------------------------------------------------

    private static String buildEnvelope(int sizeChars) {
        String head =
                "{\"error_code\":\"E50001\",\"message\":\"structured envelope\",\"details\":[";
        String item = "[1,\"payload-padding-note\"],";
        StringBuilder sb = new StringBuilder(head);
        while (sb.length() < sizeChars) {
            sb.append(item);
        }
        sb.append("],\"trace_id\":\"").append(TRACE_VALUE).append("\"}");
        return sb.toString();
    }

    private void stubResponse(int status, String body) {
        wireMockServer.stubFor(
                post(urlEqualTo(ENDPOINT))
                        .withHeader("Content-Type", equalTo("application/json"))
                        .willReturn(
                                aResponse()
                                        .withStatus(status)
                                        .withHeader("Content-Type", "application/json")
                                        .withHeader(TRACE_HEADER, TRACE_VALUE)
                                        .withBody(body)));
    }

    private JavaNetHttpPollingClient buildClient(Configuration configuration) throws Exception {
        configuration.set(SOURCE_LOOKUP_CONTINUE_ON_ERROR, true);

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

        // request body schema: {"id": ...}; response body schema: {id, payload}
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
                                new LookupRuntimeProviderContext(new int[][] {{0}}, false),
                                physicalDataType);
        schemaDecoder.open(
                SerializationSchemaUtils.createDeserializationInitContext(
                        EnvelopeLosslessnessTest.class));

        BodyBasedRequestFactory requestFactory =
                new BodyBasedRequestFactory(
                        "POST",
                        new GenericJsonQueryCreator(jsonSerializer),
                        HttpHeaderUtils.createBasicAuthorizationHeaderPreprocessor(),
                        lookupConfig);

        return new JavaNetHttpPollingClient(
                HttpClient.newHttpClient(), schemaDecoder, lookupConfig, requestFactory);
    }

    /** Key row carrying id in field 0. */
    private static RowData keyRow(String id) {
        return GenericRowData.of(StringData.fromString(id));
    }

    /** Case-insensitive header lookup on the wrapper's headers map. */
    private static List<String> headerValues(HttpRowDataWrapper wrapper, String name) {
        Map<String, List<String>> headers = wrapper.getHttpHeadersMap();
        if (headers == null) {
            return Collections.emptyList();
        }
        return headers.entrySet().stream()
                .filter(e -> e.getKey() != null && e.getKey().equalsIgnoreCase(name))
                .map(Map.Entry::getValue)
                .findFirst()
                .orElse(Collections.emptyList());
    }
}
