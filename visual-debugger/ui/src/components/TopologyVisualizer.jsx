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
import React, { Component } from 'react';
import * as d3 from 'd3';
import ControlPanel from './ControlPanel';
import Inspector from './Inspector';
import Timeline from './Timeline';
import './TopologyVisualizer.css';

class TopologyVisualizer extends Component {
    constructor(props) {
        super(props);
        this.state = {
            topology: null,
            selectedNode: null,
            timeRange: { start: null, end: null },
            playbackSpeed: 1.0,
            isPlaying: false,
            currentTime: null,
            timelineData: []
        };

        this.svgRef = React.createRef();
        this.simulation = null;
        this.container = null;
    }

    componentDidMount() {
        this.loadTopology();
        this.initializeD3();
    }

    componentWillUnmount() {
        if (this.simulation) {
            this.simulation.stop();
        }
    }

    loadTopology = async () => {
        try {
            // Query topology from GraphQL API
            const response = await fetch('/graphql', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    query: `
                        query GetTopology($applicationId: ID!) {
                            topology(applicationId: $applicationId) {
                                nodes {
                                    id
                                    name
                                    type
                                    metrics {
                                        throughput
                                        p99Latency
                                        errorCount
                                        throughputHistory
                                    }
                                }
                                edges {
                                    id
                                    source
                                    target
                                    throughput
                                    latency
                                }
                            }
                        }
                    `,
                    variables: { applicationId: this.props.applicationId }
                })
            });

            const { data } = await response.json();
            this.setState({ topology: data.topology });
            this.renderTopology(data.topology);
        } catch (error) {
            console.error('Failed to load topology:', error);
        }
    };

    initializeD3 = () => {
        const svg = d3.select(this.svgRef.current);
        const width = 1200;
        const height = 800;

        // Create force simulation for topology layout
        this.simulation = d3.forceSimulation()
            .force("link", d3.forceLink().id(d => d.id).distance(100))
            .force("charge", d3.forceManyBody().strength(-500))
            .force("center", d3.forceCenter(width / 2, height / 2))
            .force("collision", d3.forceCollide().radius(50));

        // Create zoom behavior
        const zoom = d3.zoom()
            .scaleExtent([0.1, 10])
            .on("zoom", (event) => {
                this.container.attr("transform", event.transform);
            });

        svg.call(zoom);

        // Create container groups
        this.container = svg.append("g");
        this.linksGroup = this.container.append("g").attr("class", "links");
        this.nodesGroup = this.container.append("g").attr("class", "nodes");
    };

    renderTopology = (topology) => {
        if (!topology || !topology.nodes) return;

        // Render links (data flow)
        const links = this.linksGroup
            .selectAll("line")
            .data(topology.edges);

        links.enter()
            .append("line")
            .attr("class", "link")
            .style("stroke", "#999")
            .style("stroke-width", d => Math.max(2, Math.sqrt(d.throughput / 100)))
            .style("stroke-opacity", 0.6)
            .merge(links);

        links.exit().remove();

        // Render nodes (topics, processors)
        const nodes = this.nodesGroup
            .selectAll("g")
            .data(topology.nodes);

        const nodeEnter = nodes.enter()
            .append("g")
            .attr("class", "node")
            .on("click", (event, d) => this.handleNodeClick(d))
            .call(d3.drag()
                .on("start", this.dragStarted)
                .on("drag", this.dragged)
                .on("end", this.dragEnded));

        // Add shapes based on node type
        nodeEnter.each(function(d) {
            const node = d3.select(this);

            if (d.type === "TOPIC") {
                // Rectangle for topics
                node.append("rect")
                    .attr("width", 120)
                    .attr("height", 40)
                    .attr("x", -60)
                    .attr("y", -20)
                    .attr("rx", 5)
                    .style("fill", "#4CAF50");
            } else if (d.type === "PROCESSOR") {
                // Circle for processors
                node.append("circle")
                    .attr("r", 30)
                    .style("fill", "#2196F3");
            } else if (d.type === "SINK") {
                // Diamond for sinks
                node.append("polygon")
                    .attr("points", "0,-30 30,0 0,30 -30,0")
                    .style("fill", "#FF9800");
            }

            // Add label
            node.append("text")
                .text(d.name)
                .attr("text-anchor", "middle")
                .attr("dy", ".35em")
                .style("fill", "white")
                .style("font-size", "12px")
                .style("pointer-events", "none");

            // Add metrics badge
            if (d.metrics) {
                node.append("circle")
                    .attr("cx", 40)
                    .attr("cy", -20)
                    .attr("r", 10)
                    .style("fill", d.metrics.errorCount > 0 ? "red" : "green");
            }
        });

        nodes.exit().remove();

        // Update simulation
        this.simulation
            .nodes(topology.nodes)
            .on("tick", () => this.ticked(topology));

        this.simulation
            .force("link")
            .links(topology.edges);

        this.simulation.alpha(1).restart();
    };

    ticked = (topology) => {
        this.linksGroup
            .selectAll("line")
            .attr("x1", d => {
                const source = topology.nodes.find(n => n.id === d.source.id || n.id === d.source);
                return source ? source.x : 0;
            })
            .attr("y1", d => {
                const source = topology.nodes.find(n => n.id === d.source.id || n.id === d.source);
                return source ? source.y : 0;
            })
            .attr("x2", d => {
                const target = topology.nodes.find(n => n.id === d.target.id || n.id === d.target);
                return target ? target.x : 0;
            })
            .attr("y2", d => {
                const target = topology.nodes.find(n => n.id === d.target.id || n.id === d.target);
                return target ? target.y : 0;
            });

        this.nodesGroup
            .selectAll("g.node")
            .attr("transform", d => `translate(${d.x},${d.y})`);
    };

    dragStarted = (event, d) => {
        if (!event.active) this.simulation.alphaTarget(0.3).restart();
        d.fx = d.x;
        d.fy = d.y;
    };

    dragged = (event, d) => {
        d.fx = event.x;
        d.fy = event.y;
    };

    dragEnded = (event, d) => {
        if (!event.active) this.simulation.alphaTarget(0);
        d.fx = null;
        d.fy = null;
    };

    handleNodeClick = (node) => {
        this.setState({ selectedNode: node });
    };

    handleTimeRangeChange = (timeRange) => {
        this.setState({ timeRange });
    };

    handlePlaybackControl = (command) => {
        switch (command) {
            case 'play':
                this.setState({ isPlaying: true });
                break;
            case 'pause':
                this.setState({ isPlaying: false });
                break;
            case 'stop':
                this.setState({ isPlaying: false, currentTime: null });
                break;
            default:
                break;
        }
    };

    handleSeek = (timestamp) => {
        this.setState({ currentTime: timestamp });
    };

    handleInspect = (target) => {
        console.log('Inspecting:', target);
    };

    render() {
        return (
            <div className="topology-visualizer">
                <ControlPanel
                    onTimeRangeChange={this.handleTimeRangeChange}
                    onPlaybackControl={this.handlePlaybackControl}
                    playbackSpeed={this.state.playbackSpeed}
                    isPlaying={this.state.isPlaying}
                />

                <svg
                    ref={this.svgRef}
                    width="1200"
                    height="800"
                    className="topology-canvas"
                />

                <Inspector
                    selectedNode={this.state.selectedNode}
                    onInspect={this.handleInspect}
                />

                <Timeline
                    data={this.state.timelineData}
                    onSeek={this.handleSeek}
                    currentTime={this.state.currentTime}
                />
            </div>
        );
    }
}

export default TopologyVisualizer;
