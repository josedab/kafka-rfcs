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
package org.apache.kafka.common.network;

import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.metrics.stats.Avg;
import org.apache.kafka.common.metrics.stats.Count;
import org.apache.kafka.common.metrics.stats.Max;
import org.apache.kafka.common.metrics.stats.Rate;

import java.util.Collections;
import java.util.Map;

/**
 * QUIC-specific metrics for monitoring connection performance.
 */
public class QUICMetrics {
    private static final String METRIC_GROUP = "quic-metrics";

    private final Metrics metrics;
    private final Map<String, String> tags;

    // Sensors
    private final Sensor zeroRTTConnections;
    private final Sensor migratedConnections;
    private final Sensor activeStreams;
    private final Sensor smoothedRTT;
    private final Sensor packetLossRate;
    private final Sensor congestionWindow;
    private final Sensor failedHandshakes;
    private final Sensor blockedAmplificationAttacks;

    public QUICMetrics(Metrics metrics) {
        this(metrics, Collections.emptyMap());
    }

    public QUICMetrics(Metrics metrics, Map<String, String> tags) {
        this.metrics = metrics;
        this.tags = tags;

        // Initialize sensors
        this.zeroRTTConnections = createZeroRTTConnectionsSensor();
        this.migratedConnections = createMigratedConnectionsSensor();
        this.activeStreams = createActiveStreamsSensor();
        this.smoothedRTT = createSmoothedRTTSensor();
        this.packetLossRate = createPacketLossRateSensor();
        this.congestionWindow = createCongestionWindowSensor();
        this.failedHandshakes = createFailedHandshakesSensor();
        this.blockedAmplificationAttacks = createBlockedAttacksSensor();
    }

    /**
     * Record a 0-RTT connection
     */
    public void record0RTTConnection() {
        zeroRTTConnections.record();
    }

    /**
     * Record a connection migration
     */
    public void recordConnectionMigration() {
        migratedConnections.record();
    }

    /**
     * Record active streams count
     */
    public void recordActiveStreams(int count) {
        activeStreams.record(count);
    }

    /**
     * Record smoothed RTT in milliseconds
     */
    public void recordSmoothedRTT(double rttMs) {
        smoothedRTT.record(rttMs);
    }

    /**
     * Record packet loss rate (percentage)
     */
    public void recordPacketLossRate(double lossRate) {
        packetLossRate.record(lossRate);
    }

    /**
     * Record congestion window size in bytes
     */
    public void recordCongestionWindow(long windowSize) {
        congestionWindow.record(windowSize);
    }

    /**
     * Record a failed handshake
     */
    public void recordFailedHandshake() {
        failedHandshakes.record();
    }

    /**
     * Record a blocked amplification attack
     */
    public void recordBlockedAmplificationAttack() {
        blockedAmplificationAttacks.record();
    }

    // Sensor creation methods

    private Sensor createZeroRTTConnectionsSensor() {
        Sensor sensor = metrics.sensor("quic-0rtt-connections");
        MetricName countName = new MetricName(
            "quic-connections-0rtt-total",
            METRIC_GROUP,
            "Total number of 0-RTT connections established",
            tags
        );
        MetricName rateName = new MetricName(
            "quic-connections-0rtt-rate",
            METRIC_GROUP,
            "Rate of 0-RTT connections per second",
            tags
        );
        sensor.add(countName, new Count());
        sensor.add(rateName, new Rate());
        return sensor;
    }

    private Sensor createMigratedConnectionsSensor() {
        Sensor sensor = metrics.sensor("quic-migrated-connections");
        MetricName countName = new MetricName(
            "quic-connections-migrated-total",
            METRIC_GROUP,
            "Total number of connection migrations",
            tags
        );
        MetricName rateName = new MetricName(
            "quic-connections-migrated-rate",
            METRIC_GROUP,
            "Rate of connection migrations per second",
            tags
        );
        sensor.add(countName, new Count());
        sensor.add(rateName, new Rate());
        return sensor;
    }

    private Sensor createActiveStreamsSensor() {
        Sensor sensor = metrics.sensor("quic-active-streams");
        MetricName avgName = new MetricName(
            "quic-streams-active-avg",
            METRIC_GROUP,
            "Average number of active QUIC streams",
            tags
        );
        MetricName maxName = new MetricName(
            "quic-streams-active-max",
            METRIC_GROUP,
            "Maximum number of active QUIC streams",
            tags
        );
        sensor.add(avgName, new Avg());
        sensor.add(maxName, new Max());
        return sensor;
    }

    private Sensor createSmoothedRTTSensor() {
        Sensor sensor = metrics.sensor("quic-smoothed-rtt");
        MetricName avgName = new MetricName(
            "quic-rtt-smoothed-avg",
            METRIC_GROUP,
            "Average smoothed RTT in milliseconds",
            tags
        );
        MetricName maxName = new MetricName(
            "quic-rtt-smoothed-max",
            METRIC_GROUP,
            "Maximum smoothed RTT in milliseconds",
            tags
        );
        sensor.add(avgName, new Avg());
        sensor.add(maxName, new Max());
        return sensor;
    }

    private Sensor createPacketLossRateSensor() {
        Sensor sensor = metrics.sensor("quic-packet-loss-rate");
        MetricName avgName = new MetricName(
            "quic-packets-lost-rate-avg",
            METRIC_GROUP,
            "Average packet loss rate (percentage)",
            tags
        );
        MetricName maxName = new MetricName(
            "quic-packets-lost-rate-max",
            METRIC_GROUP,
            "Maximum packet loss rate (percentage)",
            tags
        );
        sensor.add(avgName, new Avg());
        sensor.add(maxName, new Max());
        return sensor;
    }

    private Sensor createCongestionWindowSensor() {
        Sensor sensor = metrics.sensor("quic-congestion-window");
        MetricName avgName = new MetricName(
            "quic-congestion-window-avg",
            METRIC_GROUP,
            "Average congestion window size in bytes",
            tags
        );
        MetricName maxName = new MetricName(
            "quic-congestion-window-max",
            METRIC_GROUP,
            "Maximum congestion window size in bytes",
            tags
        );
        sensor.add(avgName, new Avg());
        sensor.add(maxName, new Max());
        return sensor;
    }

    private Sensor createFailedHandshakesSensor() {
        Sensor sensor = metrics.sensor("quic-failed-handshakes");
        MetricName countName = new MetricName(
            "quic-handshakes-failed-total",
            METRIC_GROUP,
            "Total number of failed QUIC handshakes",
            tags
        );
        MetricName rateName = new MetricName(
            "quic-handshakes-failed-rate",
            METRIC_GROUP,
            "Rate of failed handshakes per second",
            tags
        );
        sensor.add(countName, new Count());
        sensor.add(rateName, new Rate());
        return sensor;
    }

    private Sensor createBlockedAttacksSensor() {
        Sensor sensor = metrics.sensor("quic-blocked-attacks");
        MetricName countName = new MetricName(
            "quic-amplification-attacks-blocked-total",
            METRIC_GROUP,
            "Total number of blocked amplification attacks",
            tags
        );
        MetricName rateName = new MetricName(
            "quic-amplification-attacks-blocked-rate",
            METRIC_GROUP,
            "Rate of blocked attacks per second",
            tags
        );
        sensor.add(countName, new Count());
        sensor.add(rateName, new Rate());
        return sensor;
    }

    /**
     * Close and clean up metrics
     */
    public void close() {
        // Metrics are managed by the parent Metrics object
    }
}
