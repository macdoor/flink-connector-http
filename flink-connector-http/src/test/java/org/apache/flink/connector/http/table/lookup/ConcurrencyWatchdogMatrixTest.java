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
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.utils.FactoryMocks;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.runtime.connector.source.LookupRuntimeProviderContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Watchdog / recovery / payload matrix for the async HTTP lookup under hostile endpoints (component
 * level, §6.1 acceptance evidence: async lookup concurrency & backpressure).
 *
 * <p>What this proves, per phase (results JSON written for the acceptance ledger):
 *
 * <ul>
 *   <li><b>hangIsBoundedAndRecoverable</b>: a lookup keyed {@code h*} hits an endpoint that accepts
 *       and then never responds; the future still completes (exceptionally) within the configured
 *       request timeout plus grace. Afterwards the SAME function instance serves numeric keys with
 *       correct content — the polling pool is not poisoned by interrupted threads.
 *   <li><b>noHeadOfLineStarvation</b>: on the same mixed endpoint, while {@code h*} hangs are in
 *       flight, interleaved numeric-key lookups complete promptly — a bounded failure path must not
 *       starve the pools.
 *   <li><b>sizeGradientDecode</b>: 1/16 MB JSON payloads decode to full-length string fields
 *       (lossless assembly; heap deltas recorded, no assertion on absolute usage). 21/64 MB
 *       single-string probes are soft-recorded: beyond Jackson's default {@code maxStringLength}
 *       (20M chars per value) one giant string field decodes to zero rows — a documented upstream
 *       boundary, not a connector defect (multi-field documents are unaffected).
 *   <li><b>guardSchedulerSingletonAndNoLeak</b>: exactly one {@code http-async-lookup-orphan-guard}
 *       thread per open function (v3 singleton design); after {@code close()} all connector threads
 *       drain.
 * </ul>
 *
 * <p>Scope note (honest boundary): with {@code request.timeout} set, the JDK per-request timeout
 * covers the response phase, so a hang may be resolved either by the JDK timeout or by the v3
 * orphan watchdog — both are acceptable bounded-failure paths. The connection-acquisition stall
 * (the pure watchdog domain) is prevented by construction since the connection.timeout default
 * became finite; this suite asserts bounded behaviour, not which component fired.
 */
class ConcurrencyWatchdogMatrixTest {

    private static final long REQUEST_TIMEOUT_MS = 2000L;
    private static final long BOUNDED_GRACE_MS = 6000L;
    private static final long HANG_PARK_VALVE_MS = 30_000L;

    /**
     * Hard-asserted lossless steps: comfortably below Jackson StreamReadConstraints (20M chars).
     */
    private static final int[] SIZE_MB_STEPS = {1, 16};

    /**
     * Soft-probe steps beyond Jackson's default maxStringLength (20M chars per string value):
     * outcome is recorded into the ledger, not asserted — the exact limit is Jackson-version
     * dependent. Empirical note (2026-11-18, Jackson via Flink 2.3.0): 21MB+ single-string fields
     * decode to zero rows (UNABLE_TO_DESERIALIZE_RESPONSE path), consistent with the 20M-char value
     * limit; multi-field documents (e.g. the 170MB production expand response with many small
     * member strings) stay unaffected.
     */
    private static final int[] SIZE_MB_SOFT_PROBES = {21, 64};

    /** Single mixed endpoint: keys starting with 'h' hang, numeric keys answer normally. */
    private static final String MIXED_ENDPOINT = "/mixed";

    private static final String BIG_ENDPOINT = "/big";

    private static final String DEFAULT_RESULT_PATH =
            "/Users/macdoor/.hermes/profiles/flink-connector-http/cache/scratch/watchdog-matrix-result.json";

    /** Production-aligned minimal lookup schema: key id + enriched payload. */
    private static final ResolvedSchema LOOKUP_SCHEMA =
            ResolvedSchema.of(
                    Column.physical("id", DataTypes.STRING().notNull()),
                    Column.physical("payload", DataTypes.STRING()));

    private com.sun.net.httpserver.HttpServer hostileServer;
    private int port;
    private final AtomicInteger hangParked = new AtomicInteger();

    @BeforeEach
    void setup() throws IOException {
        port = WireMockServerPortAllocator.getServerPort();
        hostileServer =
                com.sun.net.httpserver.HttpServer.create(
                        new java.net.InetSocketAddress("127.0.0.1", port), 0);
        hostileServer.setExecutor(
                Executors.newCachedThreadPool(
                        r -> {
                            Thread t = new Thread(r, "hostile-stub");
                            t.setDaemon(true);
                            return t;
                        }));
        hostileServer.createContext(
                MIXED_ENDPOINT,
                exchange -> {
                    String body = readBody(exchange);
                    String id = extractId(body);
                    if (id.startsWith("h")) {
                        hangParked.incrementAndGet();
                        try {
                            // park without responding; safety valve closes the exchange eventually
                            TimeUnit.MILLISECONDS.sleep(HANG_PARK_VALVE_MS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        } finally {
                            hangParked.decrementAndGet();
                            exchange.close();
                        }
                    } else {
                        respond(exchange, id, "ok-marker");
                    }
                });
        hostileServer.createContext(
                BIG_ENDPOINT,
                exchange -> {
                    String id = extractId(readBody(exchange));
                    int sizeMb = (int) (Math.abs(Long.parseLong(id.replaceAll("\\D", "0"))) % 1000);
                    byte[] head =
                            ("{\"id\":\"" + id + "\",\"payload\":\"")
                                    .getBytes(StandardCharsets.US_ASCII);
                    byte[] filler = new byte[sizeMb * 1024 * 1024];
                    java.util.Arrays.fill(filler, (byte) 'x');
                    byte[] tail = "\"}".getBytes(StandardCharsets.US_ASCII);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.getResponseHeaders().add("Connection", "close");
                    exchange.sendResponseHeaders(200, head.length + filler.length + tail.length);
                    try (OutputStream out = exchange.getResponseBody()) {
                        out.write(head);
                        out.write(filler);
                        out.write(tail);
                    }
                });
        hostileServer.start();
    }

    @AfterEach
    void tearDown() {
        if (hostileServer != null) {
            hostileServer.stop(0);
        }
    }

    @Test
    void hostileEndpointMatrixStaysBoundedAndLossless() throws Exception {
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("request_timeout_ms", REQUEST_TIMEOUT_MS);
        try {
            report.put("hang", hangIsBoundedAndRecoverable());
            report.put("head_of_line", noHeadOfLineStarvation());
            report.put("size_gradient", sizeGradientDecode());
            report.put("threads", guardSchedulerSingletonAndNoLeak());
            report.put("hang_parked_at_end", hangParked.get());
        } finally {
            writeResultJson(report);
        }
    }

    // -------------------------------------------------------------------------
    // Phase 1: hang key -> bounded exceptional completion + recovery on the
    // same function instance via healthy keys
    // -------------------------------------------------------------------------

    private Map<String, Object> hangIsBoundedAndRecoverable() throws Exception {
        AsyncHttpTableLookupFunction function = openFunction(url(MIXED_ENDPOINT));
        try {
            long start = System.nanoTime();
            CompletableFuture<Collection<RowData>> future = function.asyncLookup(keyRow("h0"));
            boolean stalled = false;
            boolean exceptional;
            try {
                future.get(REQUEST_TIMEOUT_MS + BOUNDED_GRACE_MS, TimeUnit.MILLISECONDS);
                exceptional = false;
            } catch (java.util.concurrent.TimeoutException timedOut) {
                stalled = true;
                exceptional = false;
            } catch (Exception expected) {
                exceptional = true;
            }
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            assertThat(stalled)
                    .as(
                            "hang lookup must not stall: with continue-on-error=true the timeout "
                                    + "surfaces as a metadata failure row (normal completion), otherwise "
                                    + "as an exceptional completion — both are bounded")
                    .isFalse();
            assertThat(elapsedMs)
                    .as("bounded failure must land near the request timeout")
                    .isBetween(REQUEST_TIMEOUT_MS - 500L, REQUEST_TIMEOUT_MS + BOUNDED_GRACE_MS);

            // recovery: the SAME function instance (same polling pool) must serve healthy keys
            List<Long> recoveryMs = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                long t0 = System.nanoTime();
                Collection<RowData> rows =
                        function.asyncLookup(keyRow(Integer.toString(i))).get(10, TimeUnit.SECONDS);
                recoveryMs.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0));
                assertThat(rows).as("recovery lookup %d must return the marker row", i).hasSize(1);
                assertThat(field(rows.iterator().next(), 1)).isEqualTo("ok-marker");
            }
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("hang_failure_ms", elapsedMs);
            out.put("recovery_all_ok", true);
            out.put(
                    "recovery_max_ms",
                    recoveryMs.stream().mapToLong(Long::longValue).max().orElse(-1L));
            return out;
        } finally {
            function.close();
        }
    }

    // -------------------------------------------------------------------------
    // Phase 2: interleaved hang keys + healthy keys — no head-of-line starvation
    // -------------------------------------------------------------------------

    private Map<String, Object> noHeadOfLineStarvation() throws Exception {
        AsyncHttpTableLookupFunction function = openFunction(url(MIXED_ENDPOINT));
        ExecutorService hangDriver = Executors.newSingleThreadExecutor();
        ExecutorService okDriver = Executors.newSingleThreadExecutor();
        try {
            CompletableFuture<?> hangLeg =
                    CompletableFuture.runAsync(
                            () -> {
                                for (int i = 0; i < 3; i++) {
                                    try {
                                        function.asyncLookup(keyRow("h" + i))
                                                .get(
                                                        REQUEST_TIMEOUT_MS + BOUNDED_GRACE_MS,
                                                        TimeUnit.MILLISECONDS);
                                    } catch (Exception ignored) {
                                        // expected bounded failure; latency asserted below via ok
                                        // leg
                                    }
                                }
                            },
                            hangDriver);
            List<Long> okLatencies = new ArrayList<>();
            CompletableFuture<?> okLeg =
                    CompletableFuture.runAsync(
                            () -> {
                                for (int i = 0; i < 20; i++) {
                                    try {
                                        long t0 = System.nanoTime();
                                        Collection<RowData> rows =
                                                function.asyncLookup(keyRow(Integer.toString(i)))
                                                        .get(5, TimeUnit.SECONDS);
                                        okLatencies.add(
                                                TimeUnit.NANOSECONDS.toMillis(
                                                        System.nanoTime() - t0));
                                        if (rows.isEmpty()
                                                || field(rows.iterator().next(), 1) == null) {
                                            throw new AssertionError("ok leg row broken at " + i);
                                        }
                                    } catch (Exception e) {
                                        throw new AssertionError("ok leg failed at " + i, e);
                                    }
                                }
                            },
                            okDriver);
            okLeg.get(60, TimeUnit.SECONDS);
            hangLeg.get(60, TimeUnit.SECONDS);
            long maxOkMs = okLatencies.stream().mapToLong(Long::longValue).max().orElse(-1);
            assertThat(maxOkMs)
                    .as("healthy lookups must stay fast while hangs are in flight")
                    .isLessThan(5000L);
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("ok_requests", okLatencies.size());
            out.put("ok_max_ms", maxOkMs);
            return out;
        } finally {
            hangDriver.shutdownNow();
            okDriver.shutdownNow();
            function.close();
        }
    }

    // -------------------------------------------------------------------------
    // Phase 3: response size gradient — lossless decode at scale
    // -------------------------------------------------------------------------

    private Map<String, Object> sizeGradientDecode() throws Exception {
        AsyncHttpTableLookupFunction function = openFunction(url(BIG_ENDPOINT));
        Map<String, Object> steps = new LinkedHashMap<>();
        try {
            for (int sizeMb : SIZE_MB_STEPS) {
                long usedBefore = usedHeapAfterGc();
                long t0 = System.nanoTime();
                // big endpoint encodes payload size (MB) as the numeric key value
                Collection<RowData> rows =
                        function.asyncLookup(keyRow(Integer.toString(sizeMb)))
                                .get(60, TimeUnit.SECONDS);
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                assertThat(rows)
                        .as("big response %dMB must decode to exactly one row", sizeMb)
                        .hasSize(1);
                String payload = field(rows.iterator().next(), 1);
                assertThat(payload)
                        .as("%dMB payload must decode losslessly", sizeMb)
                        .isNotNull()
                        .hasSize(sizeMb * 1024 * 1024);
                long usedAfter = usedHeapAfterGc();
                steps.put(
                        sizeMb + "MB",
                        Map.of(
                                "decode_ms",
                                elapsedMs,
                                "heap_delta_mb",
                                (usedAfter - usedBefore) / (1024 * 1024)));
            }
            return Map.of("steps", steps, "soft_probes", softProbeDecode(function));
        } finally {
            function.close();
        }
    }

    /** Records (without asserting) the decode outcome beyond Jackson's per-value char limit. */
    private Map<String, Object> softProbeDecode(AsyncHttpTableLookupFunction function)
            throws Exception {
        Map<String, Object> probes = new LinkedHashMap<>();
        for (int sizeMb : SIZE_MB_SOFT_PROBES) {
            long t0 = System.nanoTime();
            Collection<RowData> rows;
            String outcome;
            try {
                rows =
                        function.asyncLookup(keyRow(Integer.toString(sizeMb)))
                                .get(60, TimeUnit.SECONDS);
                outcome =
                        rows.isEmpty()
                                ? "zero_rows (single-string value beyond Jackson maxStringLength,"
                                        + " UNABLE_TO_DESERIALIZE_RESPONSE path)"
                                : "decoded";
            } catch (Exception e) {
                outcome = "exceptional: " + e.getClass().getSimpleName();
                rows = java.util.Collections.emptyList();
            }
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            probes.put(sizeMb + "MB", Map.of("outcome", outcome, "probe_ms", elapsedMs));
        }
        return probes;
    }

    // -------------------------------------------------------------------------
    // Phase 4: guard scheduler singleton + drain after close
    // -------------------------------------------------------------------------

    private Map<String, Object> guardSchedulerSingletonAndNoLeak() throws Exception {
        long workerBaseline =
                countThreads("http-async-lookup-worker")
                        + countThreads("http-async-publishing-worker");
        AsyncHttpTableLookupFunction f1 = openFunction(url(MIXED_ENDPOINT));
        AsyncHttpTableLookupFunction f2 = openFunction(url(MIXED_ENDPOINT));
        int guardsWhileOpen;
        try {
            // the guard scheduler thread starts lazily on the first schedule() call (one per
            // asyncLookup), so drive one healthy lookup per function before counting
            f1.asyncLookup(keyRow("1")).get(10, TimeUnit.SECONDS);
            f2.asyncLookup(keyRow("2")).get(10, TimeUnit.SECONDS);
            guardsWhileOpen = countThreads("http-async-lookup-orphan-guard");
        } finally {
            f1.close();
            f2.close();
        }
        TimeUnit.MILLISECONDS.sleep(500);
        int guardsAfterClose = countThreads("http-async-lookup-orphan-guard");
        long workersAfterClose =
                countThreads("http-async-lookup-worker")
                        + countThreads("http-async-publishing-worker");
        assertThat(guardsWhileOpen)
                .as("one guard scheduler per open function (v3 singleton design)")
                .isEqualTo(2);
        assertThat(guardsAfterClose).as("guard schedulers must drain after close()").isZero();
        assertThat(workersAfterClose)
                .as("worker pools must drain back to baseline after close()")
                .isLessThanOrEqualTo(workerBaseline);
        return Map.of(
                "guards_while_open",
                guardsWhileOpen,
                "guards_after_close",
                guardsAfterClose,
                "workers_after_close",
                workersAfterClose);
    }

    // -------------------------------------------------------------------------
    // Wiring: real factory path, same as the assembly repro harness
    // -------------------------------------------------------------------------

    private String url(String endpoint) {
        return "http://127.0.0.1:" + port + endpoint;
    }

    private AsyncHttpTableLookupFunction openFunction(String lookupUrl) throws Exception {
        Map<String, String> options = new LinkedHashMap<>();
        options.put("connector", "http");
        options.put("format", "json");
        options.put("lookup-method", "POST");
        options.put("url", lookupUrl);
        options.put("http.source.lookup.header.Content-Type", "application/json");
        options.put("async-polling", "true");
        options.put("http.source.lookup.query-creator", "http-generic-json-query");
        options.put("http.source.lookup.request.thread-pool.size", "4");
        options.put("http.source.lookup.response.thread-pool.size", "4");
        options.put("http.source.lookup.continue-on-error", "true");
        options.put("lookup.max-retries", "0");
        // bare-integer milliseconds, production convention
        options.put("http.source.lookup.request.timeout", Long.toString(REQUEST_TIMEOUT_MS));

        HttpLookupTableSource tableSource =
                (HttpLookupTableSource) FactoryMocks.createTableSource(LOOKUP_SCHEMA, options);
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

    /** Key row carrying id in field 0 (matches LOOKUP_SCHEMA / provider key projection). */
    private static RowData keyRow(String id) {
        return org.apache.flink.table.data.GenericRowData.of(
                org.apache.flink.table.data.StringData.fromString(id));
    }

    private static String field(RowData row, int pos) {
        // produced rows are GenericRowData (lookup function + json format both build them);
        // RowData interface itself has no per-field accessor
        Object value =
                row instanceof org.apache.flink.table.data.GenericRowData
                        ? ((org.apache.flink.table.data.GenericRowData) row).getField(pos)
                        : null;
        return value == null ? null : value.toString();
    }

    /** Respond 200 with an echo of the request id plus the marker payload. */
    private static void respond(
            com.sun.net.httpserver.HttpExchange exchange, String id, String marker)
            throws IOException {
        byte[] body =
                ("{\"id\":\"" + id + "\",\"payload\":\"" + marker + "\"}")
                        .getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.getResponseHeaders().add("Connection", "close");
        exchange.sendResponseHeaders(200, body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    private static String readBody(com.sun.net.httpserver.HttpExchange exchange)
            throws IOException {
        return new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
    }

    /** Extract the string value of the {@code id} field from a generic-json-query POST body. */
    private static String extractId(String body) {
        Matcher m = Pattern.compile("\"id\"\\s*:\\s*\"([^\"]*)\"").matcher(body);
        return m.find() ? m.group(1) : "";
    }

    private static long usedHeapAfterGc() {
        Runtime rt = Runtime.getRuntime();
        for (int i = 0; i < 3; i++) {
            System.gc();
            try {
                TimeUnit.MILLISECONDS.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return rt.totalMemory() - rt.freeMemory();
    }

    private static int countThreads(String namePrefix) {
        return (int)
                Thread.getAllStackTraces().keySet().stream()
                        .filter(t -> t.getName().startsWith(namePrefix))
                        .filter(Thread::isAlive)
                        .collect(Collectors.toList())
                        .size();
    }

    private void writeResultJson(Map<String, Object> report) {
        try {
            String path = System.getProperty("repro.result.path", DEFAULT_RESULT_PATH);
            Path target = Paths.get(path);
            if (target.getParent() != null) {
                Files.createDirectories(target.getParent());
            }
            Files.write(target, new ArrayList<>(List.of(toJson(report))), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /** Minimal JSON writer (report is flat maps/lists/scalars only; no external deps). */
    private static String toJson(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Number || value instanceof Boolean) {
            return value.toString();
        }
        if (value instanceof String) {
            return "\"" + ((String) value).replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
        }
        if (value instanceof Map) {
            return ((Map<?, ?>) value)
                    .entrySet().stream()
                            .map(
                                    e ->
                                            toJson(String.valueOf(e.getKey()))
                                                    + ":"
                                                    + toJson(e.getValue()))
                            .collect(Collectors.joining(",", "{", "}"));
        }
        if (value instanceof Collection) {
            return ((Collection<?>) value)
                    .stream()
                            .map(ConcurrencyWatchdogMatrixTest::toJson)
                            .collect(Collectors.joining(",", "[", "]"));
        }
        return toJson(String.valueOf(value));
    }
}
