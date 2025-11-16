/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.debugger.capture;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class MessageCaptureInterceptorTest {

    private MessageCaptureInterceptor interceptor;
    private Map<String, Object> config;

    @BeforeEach
    void setUp() {
        interceptor = new MessageCaptureInterceptor();
        config = new HashMap<>();
        config.put("debug.enabled", "true");
        config.put("application.id", "test-app");
        config.put("debug.storage.type", "memory");
        interceptor.configure(config);
    }

    @Test
    void testOnSendAddsDebugHeaders() {
        ProducerRecord<Object, Object> record = new ProducerRecord<>(
            "test-topic",
            "test-key",
            "test-value"
        );

        ProducerRecord<Object, Object> result = interceptor.onSend(record);

        assertNotNull(result);
        assertNotNull(result.headers().lastHeader("X-Debug-Message-Id"));
    }

    @Test
    void testOnSendPreservesOriginalRecord() {
        ProducerRecord<Object, Object> record = new ProducerRecord<>(
            "test-topic",
            0,
            "test-key",
            "test-value"
        );

        ProducerRecord<Object, Object> result = interceptor.onSend(record);

        assertEquals(record.topic(), result.topic());
        assertEquals(record.partition(), result.partition());
        assertEquals(record.key(), result.key());
        assertEquals(record.value(), result.value());
    }

    @Test
    void testDebugModeDisabled() {
        Map<String, Object> disabledConfig = new HashMap<>();
        disabledConfig.put("debug.enabled", "false");

        MessageCaptureInterceptor disabledInterceptor = new MessageCaptureInterceptor();
        disabledInterceptor.configure(disabledConfig);

        ProducerRecord<Object, Object> record = new ProducerRecord<>(
            "test-topic",
            "test-key",
            "test-value"
        );

        ProducerRecord<Object, Object> result = disabledInterceptor.onSend(record);

        assertNull(result.headers().lastHeader("X-Debug-Message-Id"));
    }
}
