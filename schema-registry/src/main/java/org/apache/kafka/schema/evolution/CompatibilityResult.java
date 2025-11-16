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
package org.apache.kafka.schema.evolution;

/**
 * Result of schema compatibility check.
 */
public class CompatibilityResult {
    private final boolean compatible;
    private final String reason;
    private final boolean requiresMigration;

    private CompatibilityResult(boolean compatible, String reason, boolean requiresMigration) {
        this.compatible = compatible;
        this.reason = reason;
        this.requiresMigration = requiresMigration;
    }

    public static CompatibilityResult compatible() {
        return new CompatibilityResult(true, null, false);
    }

    public static CompatibilityResult compatibleWithMigration() {
        return new CompatibilityResult(true, null, true);
    }

    public static CompatibilityResult incompatible(String reason) {
        return new CompatibilityResult(false, reason, false);
    }

    public boolean isCompatible() {
        return compatible;
    }

    public String getReason() {
        return reason;
    }

    public boolean requiresMigration() {
        return requiresMigration;
    }

    @Override
    public String toString() {
        return compatible ?
                "CompatibilityResult{compatible=true, requiresMigration=" + requiresMigration + "}" :
                "CompatibilityResult{compatible=false, reason='" + reason + "'}";
    }
}
