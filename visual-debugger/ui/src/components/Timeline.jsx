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
import React, { useEffect, useRef } from 'react';
import * as d3 from 'd3';

const Timeline = ({ data, onSeek, currentTime }) => {
    const svgRef = useRef();

    useEffect(() => {
        if (!data || data.length === 0) return;

        const svg = d3.select(svgRef.current);
        const margin = { top: 20, right: 30, bottom: 30, left: 50 };
        const width = 1200 - margin.left - margin.right;
        const height = 150 - margin.top - margin.bottom;

        svg.selectAll("*").remove();

        const g = svg.append("g")
            .attr("transform", `translate(${margin.left},${margin.top})`);

        // Create scales
        const x = d3.scaleTime()
            .domain(d3.extent(data, d => new Date(d.timestamp)))
            .range([0, width]);

        const y = d3.scaleLinear()
            .domain([0, d3.max(data, d => d.messageCount)])
            .range([height, 0]);

        // Create area
        const area = d3.area()
            .x(d => x(new Date(d.timestamp)))
            .y0(height)
            .y1(d => y(d.messageCount));

        // Add area path
        g.append("path")
            .datum(data)
            .attr("fill", "steelblue")
            .attr("opacity", 0.7)
            .attr("d", area);

        // Add axes
        g.append("g")
            .attr("transform", `translate(0,${height})`)
            .call(d3.axisBottom(x));

        g.append("g")
            .call(d3.axisLeft(y));

        // Add current time indicator
        if (currentTime) {
            g.append("line")
                .attr("x1", x(new Date(currentTime)))
                .attr("x2", x(new Date(currentTime)))
                .attr("y1", 0)
                .attr("y2", height)
                .attr("stroke", "red")
                .attr("stroke-width", 2);
        }

        // Add click handler for seeking
        svg.on("click", (event) => {
            const [mx] = d3.pointer(event);
            const timestamp = x.invert(mx - margin.left);
            onSeek(timestamp);
        });

    }, [data, currentTime, onSeek]);

    return (
        <div className="timeline">
            <h4>Message Timeline</h4>
            <svg ref={svgRef} width="1200" height="150"></svg>
        </div>
    );
};

export default Timeline;
