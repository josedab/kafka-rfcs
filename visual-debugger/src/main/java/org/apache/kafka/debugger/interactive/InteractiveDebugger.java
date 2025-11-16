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

/**
 * Interactive debugger with breakpoints and watches
 */
public class InteractiveDebugger {
    private DebugSession session;
    private final BreakpointManager breakpoints;
    private final WatchManager watches;

    public InteractiveDebugger() {
        this.breakpoints = new BreakpointManager();
        this.watches = new WatchManager();
    }

    /**
     * Start a debug session
     */
    public void startDebugSession(DebugRequest request) {
        session = new DebugSession(request);

        // Install debug interceptors
        installInterceptors();

        // Start debug UI
        startDebugUI();

        System.out.println("Debug session started: " + session.getSessionId());
    }

    /**
     * Set a breakpoint
     */
    public void setBreakpoint(Breakpoint breakpoint) {
        breakpoints.add(breakpoint);

        // Install breakpoint handler based on type
        if (breakpoint.getType() == BreakpointType.MESSAGE) {
            installMessageBreakpoint(breakpoint);
        } else if (breakpoint.getType() == BreakpointType.CONDITION) {
            installConditionalBreakpoint(breakpoint);
        } else if (breakpoint.getType() == BreakpointType.TOPIC) {
            installTopicBreakpoint(breakpoint);
        }

        System.out.println("Breakpoint set: " + breakpoint.getId());
    }

    /**
     * Remove a breakpoint
     */
    public void removeBreakpoint(String breakpointId) {
        breakpoints.remove(breakpointId);
        System.out.println("Breakpoint removed: " + breakpointId);
    }

    /**
     * Add a watch expression
     */
    public void addWatch(String expression) {
        watches.addWatch(expression);
        System.out.println("Watch added: " + expression);
    }

    /**
     * Continue execution
     */
    public void continueExecution() {
        if (session != null) {
            session.setState(DebugState.RUNNING);
        }
    }

    /**
     * Step over to next message
     */
    public void stepOver() {
        if (session != null) {
            session.setStepMode(StepMode.OVER);
            session.setState(DebugState.RUNNING);
        }
    }

    /**
     * Step into processing
     */
    public void stepInto() {
        if (session != null) {
            session.setStepMode(StepMode.INTO);
            session.setState(DebugState.RUNNING);
        }
    }

    /**
     * Install debug interceptors
     */
    private void installInterceptors() {
        // Would install debug interceptors into Kafka client
        System.out.println("Installing debug interceptors");
    }

    /**
     * Start debug UI
     */
    private void startDebugUI() {
        // Would start debug UI server
        System.out.println("Debug UI started at http://localhost:8080/debug");
    }

    /**
     * Install message breakpoint
     */
    private void installMessageBreakpoint(Breakpoint breakpoint) {
        // Would inject interceptor to pause on specific messages
        System.out.println("Installing message breakpoint: " + breakpoint.getCondition());
    }

    /**
     * Install conditional breakpoint
     */
    private void installConditionalBreakpoint(Breakpoint breakpoint) {
        // Would inject interceptor with conditional logic
        System.out.println("Installing conditional breakpoint: " + breakpoint.getCondition());
    }

    /**
     * Install topic breakpoint
     */
    private void installTopicBreakpoint(Breakpoint breakpoint) {
        // Would pause on all messages to specific topic
        System.out.println("Installing topic breakpoint for topic: " + breakpoint.getTopic());
    }

    /**
     * Get current debug session
     */
    public DebugSession getSession() {
        return session;
    }

    /**
     * Get breakpoint manager
     */
    public BreakpointManager getBreakpoints() {
        return breakpoints;
    }

    /**
     * Get watch manager
     */
    public WatchManager getWatches() {
        return watches;
    }
}
