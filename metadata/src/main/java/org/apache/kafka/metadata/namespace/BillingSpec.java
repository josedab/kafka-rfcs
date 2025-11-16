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
package org.apache.kafka.metadata.namespace;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * Billing specifications for a namespace including plan, cost center, and tags.
 */
public class BillingSpec {
    private final String plan;
    private final String costCenter;
    private final Map<String, String> tags;

    public BillingSpec(String plan, String costCenter, Map<String, String> tags) {
        this.plan = Objects.requireNonNull(plan, "plan cannot be null");
        this.costCenter = costCenter;
        this.tags = tags != null ? tags : Collections.emptyMap();
    }

    public String getPlan() {
        return plan;
    }

    public String getCostCenter() {
        return costCenter;
    }

    public Map<String, String> getTags() {
        return tags;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        BillingSpec that = (BillingSpec) o;
        return Objects.equals(plan, that.plan) &&
               Objects.equals(costCenter, that.costCenter) &&
               Objects.equals(tags, that.tags);
    }

    @Override
    public int hashCode() {
        return Objects.hash(plan, costCenter, tags);
    }

    @Override
    public String toString() {
        return "BillingSpec{" +
               "plan='" + plan + '\'' +
               ", costCenter='" + costCenter + '\'' +
               ", tags=" + tags +
               '}';
    }
}
