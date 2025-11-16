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
package org.apache.kafka.wasm;

import org.apache.kafka.wasm.PluginLifecycleManager.PluginStatus;

/**
 * Represents the state of a deployed plugin
 */
public class PluginState {
    private final String pluginId;
    private final WasmPluginInstance instance;
    private final PluginDescriptor descriptor;
    private volatile PluginStatus status;
    private final long deploymentTimestamp;

    public PluginState(
            String pluginId,
            WasmPluginInstance instance,
            PluginDescriptor descriptor,
            PluginStatus status) {
        this.pluginId = pluginId;
        this.instance = instance;
        this.descriptor = descriptor;
        this.status = status;
        this.deploymentTimestamp = System.currentTimeMillis();
    }

    public String getPluginId() {
        return pluginId;
    }

    public WasmPluginInstance getInstance() {
        return instance;
    }

    public PluginDescriptor getDescriptor() {
        return descriptor;
    }

    public PluginStatus getStatus() {
        return status;
    }

    public void setStatus(PluginStatus status) {
        this.status = status;
    }

    public long getDeploymentTimestamp() {
        return deploymentTimestamp;
    }

    public int getActiveRequests() {
        return instance.getActiveRequests();
    }

    public long getUptime() {
        return System.currentTimeMillis() - deploymentTimestamp;
    }
}
