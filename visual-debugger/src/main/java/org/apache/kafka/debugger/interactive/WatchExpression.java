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
 * Represents a watch expression that evaluates at breakpoints
 */
public class WatchExpression {
    private final String expression;

    public WatchExpression(String expression) {
        this.expression = expression;
    }

    public String getExpression() {
        return expression;
    }

    public Object evaluate(DebugContext context) {
        // Simplified evaluation - would use JavaScript engine or similar
        // Example: "message.key", "headers['content-type']", "state.count > 100"

        if (expression.equals("message.key")) {
            return context.getMessage() != null ? context.getMessage().toString() : null;
        } else if (expression.equals("message.topic")) {
            return context.getTopic();
        } else if (expression.startsWith("headers['")) {
            String headerKey = expression.substring(9, expression.length() - 2);
            return context.getHeaders() != null ? context.getHeaders().get(headerKey) : null;
        }

        return "Not implemented";
    }
}
