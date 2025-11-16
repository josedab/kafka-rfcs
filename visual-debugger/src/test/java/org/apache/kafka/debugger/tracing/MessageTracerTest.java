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
package org.apache.kafka.debugger.tracing;

import org.apache.kafka.debugger.capture.DebugStorageEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class MessageTracerTest {

    @Mock
    private DebugStorageEngine storage;

    private MessageTracer tracer;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        Map<String, Object> config = new HashMap<>();
        config.put("storage.type", "memory");
        storage = new DebugStorageEngine(config);
        tracer = new MessageTracer(storage);
    }

    @Test
    void testTraceMessageCreation() {
        MessageTrace trace = tracer.traceMessage("test-message-id");

        assertNotNull(trace);
        assertEquals("test-message-id", trace.getMessageId());
        assertNotNull(trace.getSpans());
        assertNotNull(trace.getContext());
    }

    @Test
    void testTraceSpanAddition() {
        MessageTrace trace = new MessageTrace("test-message-id");
        TraceSpan span = new TraceSpan("span-1", "operation", "node-1", 1000L, 2000L);

        trace.addSpan(span);

        assertEquals(1, trace.getSpans().size());
        assertEquals(1000L, span.getDuration());
    }

    @Test
    void testTraceDuration() {
        MessageTrace trace = new MessageTrace("test-message-id");
        TraceSpan span1 = new TraceSpan("span-1", "op1", "node-1", 1000L, 2000L);
        TraceSpan span2 = new TraceSpan("span-2", "op2", "node-2", 2000L, 3000L);

        trace.addSpan(span1);
        trace.addSpan(span2);

        assertEquals(2000L, trace.getTotalDuration());
    }

    @Test
    void testTraceWithErrors() {
        MessageTrace trace = new MessageTrace("test-message-id");
        TraceSpan span = new TraceSpan("span-1", "operation", "node-1", 1000L, 2000L);
        span.setError("Test error");

        trace.addSpan(span);

        assertTrue(trace.hasErrors());
        assertEquals("Test error", trace.getContext().get("errorMessage"));
    }
}
