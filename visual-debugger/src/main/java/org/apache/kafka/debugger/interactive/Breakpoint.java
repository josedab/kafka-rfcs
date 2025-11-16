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
 * Represents a debugger breakpoint
 */
public class Breakpoint {
    private final String id;
    private final BreakpointType type;
    private final String topic;
    private final String condition;
    private boolean enabled;

    public Breakpoint(BreakpointType type, String topic, String condition) {
        this.id = UUID.randomUUID().toString();
        this.type = type;
        this.topic = topic;
        this.condition = condition;
        this.enabled = true;
    }

    public String getId() {
        return id;
    }

    public BreakpointType getType() {
        return type;
    }

    public String getTopic() {
        return topic;
    }

    public String getCondition() {
        return condition;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean matches(DebugContext context) {
        if (!enabled) {
            return false;
        }

        switch (type) {
            case TOPIC:
                return topic != null && topic.equals(context.getTopic());
            case MESSAGE:
                return condition != null && evaluateMessageCondition(context);
            case CONDITION:
                return condition != null && evaluateCondition(context);
            default:
                return false;
        }
    }

    private boolean evaluateMessageCondition(DebugContext context) {
        // Simplified - would use expression evaluator
        return true;
    }

    private boolean evaluateCondition(DebugContext context) {
        // Simplified - would use expression evaluator
        return true;
    }
}

enum BreakpointType {
    MESSAGE,
    CONDITION,
    TOPIC
}
