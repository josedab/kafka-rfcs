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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Manages watch expressions for debugging
 */
public class WatchManager {
    private final List<WatchExpression> watches;

    public WatchManager() {
        this.watches = new ArrayList<>();
    }

    public void addWatch(String expression) {
        WatchExpression watch = new WatchExpression(expression);
        watches.add(watch);
    }

    public void removeWatch(String expression) {
        watches.removeIf(w -> w.getExpression().equals(expression));
    }

    public List<WatchExpression> getWatches() {
        return watches;
    }

    public Map<String, Object> evaluateWatches(DebugContext context) {
        Map<String, Object> results = new HashMap<>();

        for (WatchExpression watch : watches) {
            try {
                Object result = watch.evaluate(context);
                results.put(watch.getExpression(), result);
            } catch (Exception e) {
                results.put(watch.getExpression(), "Error: " + e.getMessage());
            }
        }

        return results;
    }
}
