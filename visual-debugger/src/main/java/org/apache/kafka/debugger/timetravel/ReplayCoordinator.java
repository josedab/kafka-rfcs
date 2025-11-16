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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Coordinates replay sessions
 */
public class ReplayCoordinator {
    private final Map<String, ReplaySession> activeSessions;

    public ReplayCoordinator() {
        this.activeSessions = new ConcurrentHashMap<>();
    }

    public void startReplay(ReplaySession session, ReplayPlan plan) {
        session.setState(ReplaySession.ReplayState.RUNNING);
        activeSessions.put(session.getSessionId(), session);
    }

    public void pause(ReplaySession session) {
        session.setState(ReplaySession.ReplayState.PAUSED);
    }

    public void resume(ReplaySession session) {
        session.setState(ReplaySession.ReplayState.RUNNING);
    }

    public void seekTo(ReplaySession session, long timestamp) {
        session.setCurrentTimestamp(timestamp);
    }

    public void stopReplay(String sessionId) {
        ReplaySession session = activeSessions.remove(sessionId);
        if (session != null) {
            session.setState(ReplaySession.ReplayState.COMPLETED);
        }
    }

    public ReplaySession getSession(String sessionId) {
        return activeSessions.get(sessionId);
    }
}
