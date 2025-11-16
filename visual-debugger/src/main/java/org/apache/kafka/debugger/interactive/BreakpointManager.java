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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages breakpoints for debugging
 */
public class BreakpointManager {
    private final Map<String, Breakpoint> breakpoints;

    public BreakpointManager() {
        this.breakpoints = new ConcurrentHashMap<>();
    }

    public void add(Breakpoint breakpoint) {
        breakpoints.put(breakpoint.getId(), breakpoint);
    }

    public void remove(String breakpointId) {
        breakpoints.remove(breakpointId);
    }

    public Breakpoint get(String breakpointId) {
        return breakpoints.get(breakpointId);
    }

    public List<Breakpoint> getAll() {
        return new ArrayList<>(breakpoints.values());
    }

    public boolean shouldBreak(DebugContext context) {
        for (Breakpoint breakpoint : breakpoints.values()) {
            if (breakpoint.isEnabled() && breakpoint.matches(context)) {
                return true;
            }
        }
        return false;
    }
}
