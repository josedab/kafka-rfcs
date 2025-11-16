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
package org.apache.kafka.aiops.scaling;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Predictive scaler that uses ML to forecast load and scale proactively.
 */
public class PredictiveScaler {
    private final LoadPredictor loadPredictor;
    private final CapacityPlanner capacityPlanner;
    private final ScalingExecutor scalingExecutor;

    public PredictiveScaler() {
        this.loadPredictor = new LoadPredictor();
        this.capacityPlanner = new CapacityPlanner();
        this.scalingExecutor = new ScalingExecutor();
    }

    /**
     * Run predictive scaling based on load forecasts.
     */
    public void runPredictiveScaling() {
        // Predict future load using Prophet model
        LoadForecast forecast = loadPredictor.forecast(
            Duration.ofHours(24),  // Horizon
            Duration.ofMinutes(5)   // Granularity
        );

        // Identify scaling needs
        List<ScalingDecision> decisions = new ArrayList<>();

        for (ForecastPoint point : forecast.getPoints()) {
            double predictedLoad = point.getLoad();
            double currentCapacity = getCurrentCapacity();

            if (predictedLoad > currentCapacity * 0.8) {
                // Scale up needed
                int additionalBrokers = calculateBrokersNeeded(
                    predictedLoad,
                    currentCapacity
                );

                decisions.add(new ScalingDecision(
                    point.getTimestamp(),
                    ScalingAction.SCALE_UP,
                    additionalBrokers
                ));
            } else if (predictedLoad < currentCapacity * 0.3) {
                // Scale down possible
                int brokersToRemove = calculateBrokersToRemove(
                    predictedLoad,
                    currentCapacity
                );

                decisions.add(new ScalingDecision(
                    point.getTimestamp(),
                    ScalingAction.SCALE_DOWN,
                    brokersToRemove
                ));
            }
        }

        // Execute scaling decisions
        for (ScalingDecision decision : decisions) {
            scheduleScaling(decision);
        }
    }

    private double getCurrentCapacity() {
        // Get current cluster capacity
        return 100.0;
    }

    private int calculateBrokersNeeded(double predictedLoad, double currentCapacity) {
        // Calculate how many brokers needed to handle predicted load
        return (int) Math.ceil((predictedLoad - currentCapacity * 0.8) / 10.0);
    }

    private int calculateBrokersToRemove(double predictedLoad, double currentCapacity) {
        // Calculate how many brokers can be safely removed
        return (int) Math.floor((currentCapacity * 0.3 - predictedLoad) / 10.0);
    }

    private void scheduleScaling(ScalingDecision decision) {
        // Schedule scaling action
        scalingExecutor.schedule(decision);
    }
}
