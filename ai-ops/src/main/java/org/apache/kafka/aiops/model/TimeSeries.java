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
package org.apache.kafka.aiops.model;

import java.util.ArrayList;
import java.util.List;

/**
 * Represents time series data for metrics.
 */
public class TimeSeries {
    private final MetricSeries cpuUsage;
    private final MetricSeries memoryUsage;
    private final MetricSeries networkThroughput;
    private final MetricSeries diskIO;
    private final MetricSeries produceLatency;
    private final MetricSeries fetchLatency;
    private final MetricSeries replicationLag;

    public TimeSeries() {
        this.cpuUsage = new MetricSeries();
        this.memoryUsage = new MetricSeries();
        this.networkThroughput = new MetricSeries();
        this.diskIO = new MetricSeries();
        this.produceLatency = new MetricSeries();
        this.fetchLatency = new MetricSeries();
        this.replicationLag = new MetricSeries();
    }

    public MetricSeries getCpuUsage() {
        return cpuUsage;
    }

    public MetricSeries getMemoryUsage() {
        return memoryUsage;
    }

    public MetricSeries getNetworkThroughput() {
        return networkThroughput;
    }

    public MetricSeries getDiskIO() {
        return diskIO;
    }

    public MetricSeries getProduceLatency() {
        return produceLatency;
    }

    public MetricSeries getFetchLatency() {
        return fetchLatency;
    }

    public MetricSeries getReplicationLag() {
        return replicationLag;
    }

    /**
     * Represents a single metric series.
     */
    public static class MetricSeries {
        private final List<Double> values;

        public MetricSeries() {
            this.values = new ArrayList<>();
        }

        public double getMean() {
            if (values.isEmpty()) return 0.0;
            return values.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
        }

        public double getStdDev() {
            if (values.isEmpty()) return 0.0;
            double mean = getMean();
            double variance = values.stream()
                .mapToDouble(v -> Math.pow(v - mean, 2))
                .average()
                .orElse(0.0);
            return Math.sqrt(variance);
        }

        public double getP99() {
            if (values.isEmpty()) return 0.0;
            List<Double> sorted = new ArrayList<>(values);
            sorted.sort(Double::compareTo);
            int index = (int) Math.ceil(0.99 * sorted.size()) - 1;
            return sorted.get(Math.max(0, index));
        }

        public double getMax() {
            return values.stream().mapToDouble(Double::doubleValue).max().orElse(0.0);
        }

        public void addValue(double value) {
            values.add(value);
        }

        public List<Double> getValues() {
            return values;
        }
    }
}
