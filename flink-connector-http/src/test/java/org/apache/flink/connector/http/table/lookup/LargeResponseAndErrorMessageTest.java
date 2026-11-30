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
import org.apache.flink.connector.http.table.lookup.querycreators.ObjectMapperAdapter;
import org.apache.flink.connector.http.utils.HttpHeaderUtils;
import org.apache.flink.connector.http.utils.HttpJsonUtils;
import org.apache.flink.connector.http.utils.SerializationSchemaUtils;
import org.apache.flink.formats.json.JsonFormatFactory;
import org.apache.flink.formats.json.JsonParseException;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.connector.source.LookupRuntimeProviderContext;
import org.apache.flink.table.types.DataType;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.apache.flink.connector.http.config.HttpConnectorConfigConstants.RESULT_TYPE;
import static org.apache.flink.connector.http.table.lookup.HttpLookupConnectorOptions.SOURCE_LOOKUP_CONTINUE_ON_ERROR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Guards the two size limits that keep multi-megabyte lookup responses from breaking the pipeline.
 *
 * <p>Background (production incident): OCR lookups return image bytes as base64. A 17-27 MB image
 * becomes 22.8-36.5 MB of base64 text, which exceeds Jackson's default {@code
 * StreamReadConstraints.maxStringLength} (20,000,000 chars) — the call fails deserialization even
 * though HTTP succeeded. The failure path then copied the whole response body into {@code
 * error-string}, producing rows of tens of megabytes, oversized downstream write batches (a 157 MB
 * request frame rejected by Fluss with {@code TooLongFrameException}) and failed jobs.
 *
 * <p>Contract under test:
 *
 * <ul>
 *   <li>a JSON string value of 36 MB (the worst observed base64 size) fails with Jackson's default
 *       constraints and parses successfully after {@link
 *       HttpJsonUtils#applyStreamReadConstraints(DeserializationSchema)};
 *   <li>{@code error-string} is capped at {@link HttpJsonUtils#MAX_ERROR_MESSAGE_LENGTH} characters
 *       on both failure paths (non-2xx body and undeserializable 2xx body), with a marker recording
 *       the original length;
 *   <li>short error messages stay byte-for-byte unchanged.
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
class LargeResponseAndErrorMessageTest {

    private static final int SERVER_PORT = WireMockServerPortAllocator.getServerPort();
    private static final String ENDPOINT = "/large";

    /** Worst observed base64 payload (27 MB binary -> ~36 MB of base64 text). */
    private static final int LARGE_STRING_CHARS = 36 * 1024 * 1024;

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

    // ---------------------------------------------------------------------------------------
    // 1. Jackson max string length
    // ---------------------------------------------------------------------------------------

    @Test
    void largeStringValueFailsWithDefaultConstraintsAndParsesAfterInjection() throws Exception {
        DeserializationSchema<RowData> decoder = openJsonDecoder();

        String json =
                "{\"id\":\"big\",\"payload\":\"" + "A".repeat(LARGE_STRING_CHARS) + "\"}";
        byte[] payload = json.getBytes(StandardCharsets.UTF_8);

        // the decoder's live mapper starts at Jackson's default limit
        ObjectMapper mapper = (ObjectMapper) HttpJsonUtils.findObjectMapper(decoder);
        assertThat(mapper).as("JSON decoder must expose an ObjectMapper").isNotNull();
        assertThat(mapper.getFactory().streamReadConstraints().getMaxStringLength())
                .as("Jackson default max string length")
                .isEqualTo(20_000_000);

        // the 36 MB string value is rejected at the format layer (Flink wraps it and drops the
        // underlying StreamConstraintsException, so the observable symptom is the parse failure)
        assertThatThrownBy(() -> decoder.deserialize(payload))
                .as("36 MB string value must exceed Jackson's default max string length")
                .isInstanceOf(IOException.class)
                .hasCauseInstanceOf(JsonParseException.class);

        // raising the constraint on the same live mapper makes the identical payload parse
        assertThat(HttpJsonUtils.applyStreamReadConstraints(decoder))
                .as("JSON decoder must expose an ObjectMapper to constrain")
                .isTrue();
        assertThat(mapper.getFactory().streamReadConstraints().getMaxStringLength())
                .as("constraint must be raised on the decoder's own mapper")
                .isEqualTo(HttpJsonUtils.MAX_STRING_LENGTH);

        RowData row = decoder.deserialize(payload);
        assertThat(row).isNotNull();
        assertThat(row.getString(1).toString())
                .as("payload must be decoded in full, not truncated")
                .hasSize(LARGE_STRING_CHARS);
    }

    @Test
    void nonJsonDecoderIsReportedInsteadOfThrowing() {
        DeserializationSchema<RowData> plainDecoder =
                new DeserializationSchema<>() {
                    @Override
                    public RowData deserialize(byte[] message) {
                        return null;
                    }

                    @Override
                    public boolean isEndOfStream(RowData nextElement) {
                        return false;
                    }

                    @Override
                    public org.apache.flink.api.common.typeinfo.TypeInformation<RowData>
                            getProducedType() {
                        return org.apache.flink.table.runtime.typeutils.InternalTypeInfo.of(
                                DataTypes.ROW(DataTypes.FIELD("id", DataTypes.STRING()))
                                        .getLogicalType());
                    }
                };

        assertThat(HttpJsonUtils.applyStreamReadConstraints(plainDecoder))
                .as("no ObjectMapper on the decoder -> reported, not thrown")
                .isFalse();
    }

    @Test
    void requestMapperAcceptsLargeStringValue() throws Exception {
        // The request path re-parses the serialized lookup row with the shared adapter mapper
        // (GenericJsonAndUrlQueryCreator.createLookupQuery -> ObjectMapperAdapter.instance()
        // .readTree). It must carry the same relaxed limit as the response path, otherwise a
        // lookup row carrying a 36 MB base64 value fails before any HTTP call is made.
        ObjectMapper requestMapper = ObjectMapperAdapter.instance();
        assertThat(requestMapper.getFactory().streamReadConstraints().getMaxStringLength())
                .as("request-side mapper must carry the raised max string length")
                .isEqualTo(HttpJsonUtils.MAX_STRING_LENGTH);

        String json = "{\"image_uri\":\"" + "B".repeat(LARGE_STRING_CHARS) + "\"}";
        JsonNode node = requestMapper.readTree(json.getBytes(StandardCharsets.UTF_8));
        assertThat(node.get("image_uri").asText())
                .as("36 MB string value must survive request-side parsing in full")
                .hasSize(LARGE_STRING_CHARS);
    }

    // ---------------------------------------------------------------------------------------
    // 2. error-string truncation
    // ---------------------------------------------------------------------------------------

    @Test
    void errorMessageIsTruncatedOnHttpErrorStatus() throws Exception {
        String body = "E".repeat(10 * 1024 * 1024);
        stubResponse(500, body);

        HttpRowDataWrapper wrapper = buildClient(new Configuration()).pull(keyRow("7"));

        assertThat(wrapper.getHttpCompletionState())
                .isEqualTo(HttpCompletionState.HTTP_ERROR_STATUS);
        assertThat(wrapper.getErrorMessage())
                .as("error-string must be capped at 4 KB")
                .hasSizeLessThanOrEqualTo(
                        HttpJsonUtils.MAX_ERROR_MESSAGE_LENGTH + 64)
                .startsWith(body.substring(0, HttpJsonUtils.MAX_ERROR_MESSAGE_LENGTH))
                .contains("truncated, original length " + body.length() + " chars");
    }

    @Test
    void errorMessageIsTruncatedOnDeserializeFailure() throws Exception {
        String body = "not-json ".repeat(1024 * 1024); // ~10 MB of non-JSON text
        stubResponse(200, body);

        HttpRowDataWrapper wrapper = buildClient(new Configuration()).pull(keyRow("8"));

        assertThat(wrapper.getHttpCompletionState())
                .isEqualTo(HttpCompletionState.UNABLE_TO_DESERIALIZE_RESPONSE);
        assertThat(wrapper.getErrorMessage())
                .as("error-string must be capped at 4 KB")
                .hasSizeLessThanOrEqualTo(
                        HttpJsonUtils.MAX_ERROR_MESSAGE_LENGTH + 64)
                .startsWith(body.substring(0, HttpJsonUtils.MAX_ERROR_MESSAGE_LENGTH))
                .contains("truncated, original length " + body.length() + " chars");
    }

    @Test
    void shortErrorMessageStaysByteForByte() throws Exception {
        String envelope = "{\"error_code\":\"E50001\",\"message\":\"structured envelope\"}";
        stubResponse(500, envelope);

        HttpRowDataWrapper wrapper = buildClient(new Configuration()).pull(keyRow("9"));

        assertThat(wrapper.getErrorMessage())
                .as("small envelopes must not be altered")
                .isEqualTo(envelope);
    }

    @Test
    void truncateErrorMessageHandlesNullAndBoundary() {
        assertThat(HttpJsonUtils.truncateErrorMessage(null)).isNull();
        assertThat(HttpJsonUtils.truncateErrorMessage("")).isEmpty();

        String exactlyAtLimit = "x".repeat(HttpJsonUtils.MAX_ERROR_MESSAGE_LENGTH);
        assertThat(HttpJsonUtils.truncateErrorMessage(exactlyAtLimit)).isEqualTo(exactlyAtLimit);

        String oneOverLimit = "x".repeat(HttpJsonUtils.MAX_ERROR_MESSAGE_LENGTH + 1);
        String truncated = HttpJsonUtils.truncateErrorMessage(oneOverLimit);
        assertThat(truncated)
                .startsWith(exactlyAtLimit)
                .contains("truncated, original length " + oneOverLimit.length() + " chars");
    }

    // ---------------------------------------------------------------------------------------
    // wiring
    // ---------------------------------------------------------------------------------------

    private DeserializationSchema<RowData> openJsonDecoder() throws Exception {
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
                        LargeResponseAndErrorMessageTest.class));
        return schemaDecoder;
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

        DataType lookupPhysicalDataType = DataTypes.ROW(DataTypes.FIELD("id", DataTypes.STRING()));
        SerializationSchema<RowData> jsonSerializer =
                new JsonFormatFactory()
                        .createEncodingFormat(factoryContext, new Configuration())
                        .createRuntimeEncoder(null, lookupPhysicalDataType);

        DeserializationSchema<RowData> schemaDecoder = openJsonDecoder();

        BodyBasedRequestFactory requestFactory =
                new BodyBasedRequestFactory(
                        "POST",
                        new GenericJsonQueryCreator(jsonSerializer),
                        HttpHeaderUtils.createBasicAuthorizationHeaderPreprocessor(),
                        lookupConfig);

        return new JavaNetHttpPollingClient(
                HttpClient.newHttpClient(), schemaDecoder, lookupConfig, requestFactory);
    }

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

    private static RowData keyRow(String id) {
        return GenericRowData.of(StringData.fromString(id));
    }
}
