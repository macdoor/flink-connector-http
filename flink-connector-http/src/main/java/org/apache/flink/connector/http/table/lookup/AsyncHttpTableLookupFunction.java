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

import org.apache.flink.connector.http.config.HttpConnectorConfigConstants;
import org.apache.flink.connector.http.utils.ThreadUtils;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.AsyncLookupFunction;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.util.concurrent.ExecutorThreadFactory;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Async Lookup function. */
@Slf4j
@RequiredArgsConstructor
public class AsyncHttpTableLookupFunction extends AsyncLookupFunction {

    private static final String PULLING_THREAD_POOL_SIZE = "8";

    private static final String PUBLISHING_THREAD_POOL_SIZE = "4";

    /**
     * The {@link org.apache.flink.table.functions.TableFunction} we want to decorate with async
     * framework.
     */
    private final HttpTableLookupFunction decorate;

    /** Thread pool for polling data from Http endpoint. */
    private transient ExecutorService pullingThreadPool;

    /** Thread pool for publishing data to Flink. */
    private transient ExecutorService publishingThreadPool;

    /** Singleton scheduler for orphan-future guard timers (one per TM slot, not per request). */
    private transient java.util.concurrent.ScheduledExecutorService orphanGuardScheduler;

    @Override
    public void open(FunctionContext context) throws Exception {
        super.open(context);
        decorate.open(context);

        int pullingThreadPoolSize =
                Integer.parseInt(
                        decorate.getOptions()
                                .getProperties()
                                .getProperty(
                                        HttpConnectorConfigConstants
                                                .LOOKUP_HTTP_POLLING_THREAD_POOL_SIZE,
                                        PULLING_THREAD_POOL_SIZE));

        int publishingThreadPoolSize =
                Integer.parseInt(
                        decorate.getOptions()
                                .getProperties()
                                .getProperty(
                                        HttpConnectorConfigConstants
                                                .LOOKUP_HTTP_RESPONSE_THREAD_POOL_SIZE,
                                        PUBLISHING_THREAD_POOL_SIZE));

        pullingThreadPool =
                Executors.newFixedThreadPool(
                        pullingThreadPoolSize,
                        new ExecutorThreadFactory(
                                "http-async-lookup-worker", ThreadUtils.LOGGING_EXCEPTION_HANDLER));

        publishingThreadPool =
                Executors.newFixedThreadPool(
                        publishingThreadPoolSize,
                        new ExecutorThreadFactory(
                                "http-async-publishing-worker",
                                ThreadUtils.LOGGING_EXCEPTION_HANDLER));

        // v3: single shared scheduler for all orphan-guard timers; never leaks threads.
        orphanGuardScheduler =
                java.util.concurrent.Executors.newSingleThreadScheduledExecutor(
                        new org.apache.flink.util.concurrent.ExecutorThreadFactory(
                                "http-async-lookup-orphan-guard"));
    }

    @Override
    public CompletableFuture<Collection<RowData>> asyncLookup(RowData keyRow) {
        CompletableFuture<Collection<RowData>> future = new CompletableFuture<>();

        // v3: run the polling task under a hard watchdog. The JDK HttpClient can block
        // indefinitely while acquiring/reusing pooled connections (per-request timeout does
        // not cover the connection-acquisition phase), which starves the whole pulling pool
        // and stalls the ordered async wait queue while the job still looks RUNNING.
        // Future.cancel(true) interrupts the blocked send() so the thread returns to the pool.
        java.time.Duration timeout = getRequestTimeout();
        if (!java.time.Duration.ZERO.equals(timeout)) {
            java.util.concurrent.atomic.AtomicReference<java.util.concurrent.Future<?>> running =
                    new java.util.concurrent.atomic.AtomicReference<>();
            try {
                running.set(
                        pullingThreadPool.submit(
                                () -> {
                                    try {
                                        future.complete(decorate.lookup(keyRow));
                                    } catch (Throwable t) {
                                        future.completeExceptionally(t);
                                    }
                                }));
            } catch (java.util.concurrent.RejectedExecutionException e) {
                future.completeExceptionally(e);
            }
            orphanGuardScheduler.schedule(
                    () -> {
                        java.util.concurrent.Future<?> f = running.get();
                        if (f != null && !f.isDone()) {
                            log.error(
                                    "Http lookup polling task did not complete within request "
                                            + "timeout {}; interrupting the polling thread to keep "
                                            + "the pulling pool alive.",
                                    timeout);
                            f.cancel(true);
                            java.util.concurrent.TimeoutException timeoutException =
                                    new java.util.concurrent.TimeoutException(
                                            "Http async lookup orphaned beyond request timeout "
                                                    + timeout);
                            if (continueOnError()) {
                                // v4: surface the timeout as an error row (call_completion_state
                                // = EXCEPTION + error-string metadata) instead of failing the
                                // async operator — slow backends (e.g. LLM inference over very
                                // large prompts) then cost one recorded row, not a job restart.
                                try {
                                    java.util.Collection<RowData> errorRows =
                                            decorate.lookupError(
                                                    keyRow, timeoutException.getMessage());
                                    if (errorRows.isEmpty()) {
                                        // no metadata columns declared: cannot record the
                                        // timeout, keep the legacy fail-fast behaviour
                                        future.completeExceptionally(timeoutException);
                                    } else {
                                        future.complete(errorRows);
                                    }
                                } catch (Exception rowBuildFailure) {
                                    log.warn(
                                            "Failed to build timeout error row; failing the lookup",
                                            rowBuildFailure);
                                    future.completeExceptionally(timeoutException);
                                }
                            } else {
                                future.completeExceptionally(timeoutException);
                            }
                        }
                    },
                    timeout.toMillis(),
                    java.util.concurrent.TimeUnit.MILLISECONDS);
        } else {
            future.completeAsync(() -> decorate.lookup(keyRow), pullingThreadPool);
        }

        // We don't want to use ForkJoinPool at all. We are using a different thread pool
        // for publishing here intentionally to avoid thread starvation.
        CompletableFuture<Collection<RowData>> resultFuture = new CompletableFuture<>();
        future.whenCompleteAsync(
                (result, throwable) -> {
                    if (throwable != null) {
                        log.error("Exception while processing Http Async request", throwable);
                        resultFuture.completeExceptionally(
                                new RuntimeException(
                                        "Exception while processing Http Async request",
                                        throwable));
                    } else {
                        resultFuture.complete(result);
                    }
                },
                publishingThreadPool);
        return resultFuture;
    }

    /** Whether the lookup is configured to keep going on HTTP errors (continue-on-error). */
    private boolean continueOnError() {
        Object raw =
                decorate.getOptions()
                        .getProperties()
                        .get(org.apache.flink.connector.http.config.HttpConnectorConfigConstants.CONTINUE_ON_ERROR);
        return Boolean.parseBoolean(String.valueOf(raw));
    }

    private java.time.Duration getRequestTimeout() {
        try {
            org.apache.flink.configuration.ReadableConfig config =
                    decorate.getOptions().getReadableConfig();
            if (config == null) {
                return java.time.Duration.ZERO;
            }
            java.time.Duration d =
                    config.get(
                            org.apache.flink.connector.http.table.lookup.HttpLookupConnectorOptions
                                    .SOURCE_LOOKUP_REQUEST_TIMEOUT);
            return d == null ? java.time.Duration.ZERO : d;
        } catch (Exception e) {
            return java.time.Duration.ZERO;
        }
    }

    public LookupRow getLookupRow() {
        return decorate.getLookupRow();
    }

    public HttpLookupConfig getOptions() {
        return decorate.getOptions();
    }

    @Override
    public void close() throws Exception {
        // Guard against close-before-open: transient pools are only created in open().
        // Without this guard, a job cancelled during initialization fails the whole
        // TaskManager with an NPE in the exception handler (publishingThreadPool is null).
        if (publishingThreadPool != null) {
            publishingThreadPool.shutdownNow();
        }
        if (pullingThreadPool != null) {
            pullingThreadPool.shutdownNow();
        }
        if (orphanGuardScheduler != null) {
            orphanGuardScheduler.shutdownNow();
        }
        decorate.close();
        super.close();
    }
}
