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
package org.apache.kafka.debugger.timetravel;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;

import static org.junit.jupiter.api.Assertions.*;

class ReplaySessionTest {

    private ReplaySession session;
    private ReplayRequest request;

    @BeforeEach
    void setUp() {
        request = new ReplayRequest("test-app", "test-topic", 1000L, 2000L, 1.0);
        session = new ReplaySession("test-session-id");
    }

    @Test
    void testSessionCreation() {
        assertNotNull(session.getSessionId());
        assertEquals(ReplaySession.ReplayState.CREATED, session.getState());
    }

    @Test
    void testStateTransitions() {
        session.setState(ReplaySession.ReplayState.RUNNING);
        assertEquals(ReplaySession.ReplayState.RUNNING, session.getState());

        session.setState(ReplaySession.ReplayState.PAUSED);
        assertEquals(ReplaySession.ReplayState.PAUSED, session.getState());

        session.setState(ReplaySession.ReplayState.COMPLETED);
        assertEquals(ReplaySession.ReplayState.COMPLETED, session.getState());
    }

    @Test
    void testGetReplayTopic() {
        String replayTopic = session.getReplayTopic("original-topic");
        assertTrue(replayTopic.contains(session.getSessionId()));
        assertTrue(replayTopic.contains("original-topic"));
    }

    @Test
    void testProgressCalculation() {
        ReplayPlan plan = new ReplayPlan(new ArrayList<>(), new ArrayList<>());
        session.setPlan(plan);

        assertEquals(0.0, session.getProgress(), 0.01);
    }
}
