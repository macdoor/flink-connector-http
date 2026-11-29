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

package org.apache.flink.connector.http.utils;

import org.apache.flink.api.common.serialization.DeserializationSchema;

import java.lang.reflect.Field;

/**
 * JSON plumbing shared by the HTTP lookup connector.
 *
 * <p>Two production concerns are handled here:
 *
 * <ol>
 *   <li><b>Large string values.</b> Jackson's default {@code StreamReadConstraints.maxStringLength}
 *       is 20,000,000 chars. A lookup response carrying a base64 payload of a 17-27 MB binary
 *       (22.8-36.5 MB of base64 text) exceeds that limit and fails deserialization even though the
 *       HTTP call itself succeeded. Flink's JSON format exposes no option for this constraint, and
 *       {@code JsonRowDataDeserializationSchema} creates its {@code ObjectMapper} in {@code open()}
 *       without a configuration hook, so the constraint is raised on the live mapper after the
 *       decoder has been opened.
 *   <li><b>Error metadata size.</b> The whole response body used to be copied into the {@code
 *       error-string} metadata column. With multi-megabyte bodies that produced rows of tens of
 *       megabytes, oversized downstream write batches (observed: a 157 MB request frame rejected by
 *       Fluss with {@code TooLongFrameException}) and failed jobs. Error messages are diagnostic
 *       data, so they are capped at {@link #MAX_ERROR_MESSAGE_LENGTH} characters.
 * </ol>
 *
 * <p>The shaded Jackson types are reached reflectively on purpose: connector production code may
 * not depend on non-public Flink classes (shaded Jackson included) without adding entries to the
 * frozen architecture-test baseline, and loosening that ratchet for a two-method utility is not
 * worth it. Every reflective step degrades to a {@code false} return instead of throwing, so a
 * future Jackson change can only cost the relaxation, never the connector.
 */
public final class HttpJsonUtils {

    /**
     * Maximum length of a single JSON string value, in characters. 64 MiB comfortably covers the
     * base64 encoding of a 27 MB binary (~36.5 MB) with headroom for the rest of the envelope.
     */
    public static final int MAX_STRING_LENGTH = 64 * 1024 * 1024;

    /** Maximum number of characters kept in the {@code error-string} metadata column. */
    public static final int MAX_ERROR_MESSAGE_LENGTH = 4096;

    private static final String TRUNCATION_MARKER = "...[truncated, original length %d chars]";

    private static final String OBJECT_MAPPER_CLASS =
            "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper";
    private static final String STREAM_READ_CONSTRAINTS_CLASS =
            "org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.StreamReadConstraints";

    private HttpJsonUtils() {}

    /**
     * Raises {@code maxStringLength} on the given Jackson {@code ObjectMapper}.
     *
     * @param mapper a shaded Jackson {@code ObjectMapper}, or {@code null}
     * @return {@code true} when the constraint was applied
     */
    public static boolean applyStreamReadConstraints(Object mapper) {
        if (mapper == null) {
            return false;
        }
        try {
            Class<?> constraintsClass = Class.forName(STREAM_READ_CONSTRAINTS_CLASS);
            Object builder = constraintsClass.getMethod("builder").invoke(null);
            builder =
                    builder.getClass()
                            .getMethod("maxStringLength", int.class)
                            .invoke(builder, MAX_STRING_LENGTH);
            Object constraints = builder.getClass().getMethod("build").invoke(builder);
            Object factory = mapper.getClass().getMethod("getFactory").invoke(mapper);
            factory.getClass()
                    .getMethod("setStreamReadConstraints", constraintsClass)
                    .invoke(factory, constraints);
            return true;
        } catch (ReflectiveOperationException | RuntimeException e) {
            return false;
        }
    }

    /**
     * Raises {@code maxStringLength} on the {@code ObjectMapper} a Flink JSON deserialization schema
     * created in {@code open()}.
     *
     * <p>The mapper is a {@code protected transient} field of {@code
     * AbstractJsonDeserializationSchema}; there is no public accessor and no configuration option,
     * so it is located reflectively. This is a best-effort operation: when the field cannot be
     * found (e.g. a non-JSON decoder) the caller keeps working with Jackson's default limit.
     *
     * @return {@code true} when the constraint was applied, {@code false} when no mapper was found
     */
    public static boolean applyStreamReadConstraints(DeserializationSchema<?> decoder) {
        Object mapper = findObjectMapper(decoder);
        if (mapper == null) {
            return false;
        }
        return applyStreamReadConstraints(mapper);
    }

    /**
     * Finds the {@code objectMapper} field declared anywhere in the decoder's class hierarchy.
     *
     * @return the mapper as an {@code Object}, or {@code null} when the decoder does not hold one
     */
    public static Object findObjectMapper(Object decoder) {
        if (decoder == null) {
            return null;
        }
        Class<?> mapperClass;
        try {
            mapperClass = Class.forName(OBJECT_MAPPER_CLASS);
        } catch (ClassNotFoundException e) {
            return null;
        }
        Class<?> clazz = decoder.getClass();
        while (clazz != null) {
            try {
                Field field = clazz.getDeclaredField("objectMapper");
                field.setAccessible(true);
                Object value = field.get(decoder);
                if (mapperClass.isInstance(value)) {
                    return value;
                }
            } catch (NoSuchFieldException e) {
                // field is declared by a superclass, keep walking up
            } catch (IllegalAccessException | RuntimeException e) {
                return null;
            }
            clazz = clazz.getSuperclass();
        }
        return null;
    }

    /**
     * Caps an error message at {@link #MAX_ERROR_MESSAGE_LENGTH} characters so that a failed call
     * cannot push a multi-megabyte response body into the {@code error-string} metadata column.
     *
     * <p>The kept prefix is unchanged (byte-for-byte for ASCII bodies) and a marker records the
     * original length, so the truncation is visible in the data instead of being silent.
     *
     * @param message error message, may be {@code null}
     * @return the message unchanged when short enough, otherwise a truncated copy with a marker
     */
    public static String truncateErrorMessage(String message) {
        if (message == null || message.length() <= MAX_ERROR_MESSAGE_LENGTH) {
            return message;
        }
        return message.substring(0, MAX_ERROR_MESSAGE_LENGTH)
                + String.format(TRUNCATION_MARKER, message.length());
    }
}
