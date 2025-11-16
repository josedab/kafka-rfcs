/**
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
import React from 'react';

const Inspector = ({ selectedNode, onInspect }) => {
    if (!selectedNode) {
        return (
            <div className="inspector">
                <p>Select a node to inspect</p>
            </div>
        );
    }

    return (
        <div className="inspector">
            <h3>{selectedNode.name}</h3>
            <div className="node-details">
                <div className="detail-row">
                    <label>Type:</label>
                    <span>{selectedNode.type}</span>
                </div>
                <div className="detail-row">
                    <label>ID:</label>
                    <span>{selectedNode.id}</span>
                </div>
            </div>

            {selectedNode.metrics && (
                <div className="node-metrics">
                    <h4>Metrics</h4>
                    <div className="metric">
                        <label>Throughput:</label>
                        <span>{selectedNode.metrics.throughput} msg/s</span>
                    </div>
                    <div className="metric">
                        <label>P99 Latency:</label>
                        <span>{selectedNode.metrics.p99Latency} ms</span>
                    </div>
                    <div className="metric">
                        <label>Error Count:</label>
                        <span className={selectedNode.metrics.errorCount > 0 ? 'error' : ''}>
                            {selectedNode.metrics.errorCount}
                        </span>
                    </div>
                </div>
            )}

            <div className="inspector-actions">
                <button onClick={() => onInspect('state')}>Inspect State</button>
                <button onClick={() => onInspect('messages')}>View Messages</button>
                <button onClick={() => onInspect('trace')}>Trace Flow</button>
            </div>
        </div>
    );
};

export default Inspector;
