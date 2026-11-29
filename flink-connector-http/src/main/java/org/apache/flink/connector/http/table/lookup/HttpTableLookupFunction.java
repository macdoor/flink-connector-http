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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.connector.http.LookupArg;
import org.apache.flink.connector.http.clients.PollingClient;
import org.apache.flink.connector.http.clients.PollingClientFactory;
import org.apache.flink.connector.http.utils.HttpJsonUtils;
import org.apache.flink.connector.http.utils.SerializationSchemaUtils;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.RowKind;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** lookup function. */
@Slf4j
public class HttpTableLookupFunction extends LookupFunction {

    private final PollingClientFactory pollingClientFactory;

    private final DeserializationSchema<RowData> responseSchemaDecoder;

    @VisibleForTesting
    @Getter(AccessLevel.PACKAGE)
    private final LookupRow lookupRow;

    @VisibleForTesting
    @Getter(AccessLevel.PACKAGE)
    private final HttpLookupConfig options;

    private transient AtomicInteger localHttpCallCounter;
    private final DataType physicalRowDataType;
    private transient PollingClient client;
    private final MetadataConverter[] metadataConverters;

    public HttpTableLookupFunction(
            PollingClientFactory pollingClientFactory,
            DeserializationSchema<RowData> responseSchemaDecoder,
            LookupRow lookupRow,
            HttpLookupConfig options,
            MetadataConverter[] metadataConverters,
            DataType physicalRowDataType) {

        this.pollingClientFactory = pollingClientFactory;
        this.responseSchemaDecoder = responseSchemaDecoder;
        this.lookupRow = lookupRow;
        this.options = options;
        this.metadataConverters = metadataConverters;
        this.physicalRowDataType = physicalRowDataType;
    }

    @Override
    public void open(FunctionContext context) throws Exception {
        this.responseSchemaDecoder.open(
                SerializationSchemaUtils.createDeserializationInitContext(
                        HttpTableLookupFunction.class));

        // Flink's JSON decoder creates its ObjectMapper in open() with Jackson's default
        // StreamReadConstraints (max string length 20,000,000 chars), which rejects lookup
        // responses carrying multi-megabyte base64 values (e.g. a 27 MB image -> ~36.5 MB of
        // base64). The format exposes no option for this, so raise the limit on the live mapper.
        if (!HttpJsonUtils.applyStreamReadConstraints(this.responseSchemaDecoder)) {
            log.warn(
                    "No JSON ObjectMapper found on {}; the relaxed max string length ({} chars) could not be applied, so very large JSON string values may fail to deserialize.",
                    responseSchemaDecoder.getClass().getName(),
                    HttpJsonUtils.MAX_STRING_LENGTH);
        }

        this.localHttpCallCounter = new AtomicInteger(0);
        this.client = pollingClientFactory.createPollClient(options, responseSchemaDecoder);

        context.getMetricGroup()
                .gauge("http-table-lookup-call-counter", () -> localHttpCallCounter.intValue());

        client.open(context);
    }

    @Override
    public Collection<RowData> lookup(RowData keyRow) {
        localHttpCallCounter.incrementAndGet();
        return lookup(keyRow, client.pull(keyRow));
    }

    /** Shared row-building path: builds output rows from a pre-fetched HTTP result wrapper. */
    private Collection<RowData> lookup(RowData keyRow, HttpRowDataWrapper httpRowDataWrapper) {
        List<RowData> outputList = new ArrayList<>();
        final int metadataArity = metadataConverters.length;

        Collection<RowData> httpCollector = httpRowDataWrapper.getData();

        if (httpCollector.isEmpty() && metadataArity == 0) {
            // A response without data is a lookup miss unless the row carries metadata columns.
            return Collections.emptyList();
        }
        int physicalArity = -1;

        List<String> physicalFieldNames =
                TableSourceHelper.getFieldNames(physicalRowDataType.getLogicalType());
        Map<String, Object> joinKeyValues = new HashMap<>();
        for (LookupSchemaEntry<RowData> entry : lookupRow.getLookupEntries()) {
            // Only handle top-level single value entries (not nested RowTypeLookupSchemaEntry)
            if (entry instanceof RowDataSingleValueLookupSchemaEntry) {
                RowDataSingleValueLookupSchemaEntry singleEntry =
                        (RowDataSingleValueLookupSchemaEntry) entry;
                try {
                    // Get the typed value directly from keyRow using fieldGetter
                    Object typedValue = singleEntry.fieldGetter.getFieldOrNull(keyRow);
                    if (typedValue != null) {
                        // Get the lookup table field name from LookupArg
                        List<LookupArg> lookupArgs = entry.convertToLookupArg(keyRow);
                        for (LookupArg lookupArg : lookupArgs) {
                            // Map lookup table field name to typed value
                            joinKeyValues.put(lookupArg.getArgName(), typedValue);
                        }
                    }
                } catch (Exception e) {
                    log.warn(
                            "Failed to extract join key value for field: {}",
                            entry.getFieldName(),
                            e);
                }
            }
        }

        // Emit EVERY row the service returned (array fan-out). The client layer already parses
        // 'result-type'='array' responses into one RowData per element (deserializeArray), but
        // FLINK-38465's metadata rewrite (8c36d97) regressed this path to first-row-only via
        // iterator().next() — every element after the first was silently dropped. Restore the
        // pass-through the donation (330d0b4) had: one produced row per collected row.
        for (RowData collected : httpCollector) {
            GenericRowData physicalRow = (GenericRowData) collected;
            physicalArity = physicalRow.getArity();
            GenericRowData producedRow =
                    new GenericRowData(physicalRow.getRowKind(), physicalArity + metadataArity);

            // Copy fields from physicalRow to producedRow, populating null join keys
            for (int pos = 0; pos < physicalArity; pos++) {
                Object value = physicalRow.getField(pos);
                String fieldName = physicalFieldNames.get(pos);
                // If field is null and it's a join key, populate from keyRow
                if (value == null && !joinKeyValues.isEmpty() && pos < physicalFieldNames.size()) {
                    if (joinKeyValues.containsKey(fieldName)) {
                        value = joinKeyValues.get(fieldName);
                        if (log.isDebugEnabled()) {
                            log.debug(
                                    "Lookup processing found a value null for join key {}, replacing value with the {}",
                                    fieldName,
                                    value.toString());
                        }
                    }
                }
                producedRow.setField(pos, value);
            }
            // add any metadata (per-call values: identical for every row of this response)
            for (int metadataPos = 0; metadataPos < metadataArity; metadataPos++) {
                producedRow.setField(
                        physicalArity + metadataPos,
                        metadataConverters[metadataPos].read(httpRowDataWrapper));
            }
            outputList.add(producedRow);
        }
        // if there was no data, create an empty producedRow
        if (outputList.isEmpty()) {
            physicalArity = physicalRowDataType.getChildren().size();
            GenericRowData producedRow =
                    new GenericRowData(RowKind.INSERT, physicalArity + metadataArity);
            // Backfill the join-key values into the candidate row (same semantics as the
            // with-data path above). Without this, the candidate row carries NULL keys and the
            // join condition re-validation (a.k1 = l.k1 on NULL -> UNKNOWN) silently filters it
            // out whenever the planner keeps the key predicate in the join condition — observed
            // with BIGINT key columns (STRING keys happened to pass because the planner pruned
            // the key predicate in those plans). Empty-200/failed calls then collapsed into a
            // bare lookup miss despite declared metadata columns.
            for (LookupSchemaEntry<RowData> entry : lookupRow.getLookupEntries()) {
                if (entry instanceof RowDataSingleValueLookupSchemaEntry) {
                    RowDataSingleValueLookupSchemaEntry singleEntry =
                            (RowDataSingleValueLookupSchemaEntry) entry;
                    try {
                        Object typedValue = singleEntry.fieldGetter.getFieldOrNull(keyRow);
                        if (typedValue != null) {
                            int keyPos = physicalFieldNames.indexOf(entry.getFieldName());
                            if (keyPos >= 0 && keyPos < physicalArity) {
                                producedRow.setField(keyPos, typedValue);
                            }
                        }
                    } catch (Exception e) {
                        log.warn(
                                "Failed to backfill join key value for field: {}",
                                entry.getFieldName(),
                                e);
                    }
                }
            }
            // add any metadata
            for (int metadataPos = 0; metadataPos < metadataArity; metadataPos++) {
                producedRow.setField(
                        physicalArity + metadataPos,
                        metadataConverters[metadataPos].read(httpRowDataWrapper));
            }
            outputList.add(producedRow);
        }
        return outputList;
    }

    /**
     * Builds an error result row for a lookup call that never produced an HTTP response (e.g.
     * the orphan-watchdog fired on a request that exceeded the request timeout). Reuses the
     * empty-data error-row path of {@link #lookup(RowData)} so the emitted row carries the same
     * join-key backfill and metadata columns (call_error_string / call_completion_state) as any
     * other failed call — the calling job can then record the timeout in its sink instead of
     * failing the whole task.
     *
     * @param keyRow the lookup key row
     * @param errorMessage human-readable reason (goes into the error-string metadata column)
     * @return single error row (or empty list when the table declares no metadata columns)
     */
    public Collection<RowData> lookupError(RowData keyRow, String errorMessage) {
        HttpRowDataWrapper errorWrapper =
                HttpRowDataWrapper.builder()
                        .data(Collections.emptyList())
                        .errorMessage(errorMessage)
                        .httpCompletionState(HttpCompletionState.EXCEPTION)
                        .build();
        return lookup(keyRow, errorWrapper);
    }
}
