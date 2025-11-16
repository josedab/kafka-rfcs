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
package org.apache.kafka.debugger.interactive;

import java.util.UUID;

/**
 * Represents an active debug session
 */
public class DebugSession {
    private final String sessionId;
    private final DebugRequest request;
    private DebugState state;
    private StepMode stepMode;
    private DebugContext currentContext;

    public DebugSession(DebugRequest request) {
        this.sessionId = UUID.randomUUID().toString();
        this.request = request;
        this.state = DebugState.CREATED;
        this.stepMode = StepMode.NONE;
    }

    public String getSessionId() {
        return sessionId;
    }

    public DebugRequest getRequest() {
        return request;
    }

    public DebugState getState() {
        return state;
    }

    public void setState(DebugState state) {
        this.state = state;
    }

    public StepMode getStepMode() {
        return stepMode;
    }

    public void setStepMode(StepMode stepMode) {
        this.stepMode = stepMode;
    }

    public DebugContext getCurrentContext() {
        return currentContext;
    }

    public void setCurrentContext(DebugContext currentContext) {
        this.currentContext = currentContext;
    }
}

enum DebugState {
    CREATED,
    RUNNING,
    PAUSED,
    STOPPED
}

enum StepMode {
    NONE,
    OVER,
    INTO,
    OUT
}
