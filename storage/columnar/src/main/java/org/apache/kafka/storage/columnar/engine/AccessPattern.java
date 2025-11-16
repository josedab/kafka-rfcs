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
package org.apache.kafka.storage.columnar.engine;

/**
 * Represents the access pattern for a topic partition
 */
public class AccessPattern {
    private final double analyticalRatio;
    private final double streamingRatio;

    public AccessPattern(double analyticalRatio, double streamingRatio) {
        this.analyticalRatio = analyticalRatio;
        this.streamingRatio = streamingRatio;
    }

    public boolean isAnalytical() {
        return analyticalRatio > 0.5;
    }

    public boolean isStreaming() {
        return streamingRatio > 0.5;
    }

    public double getAnalyticalRatio() {
        return analyticalRatio;
    }

    public double getStreamingRatio() {
        return streamingRatio;
    }
}
