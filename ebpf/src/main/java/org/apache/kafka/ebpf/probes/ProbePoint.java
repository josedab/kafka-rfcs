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
package org.apache.kafka.ebpf.probes;

import java.util.Objects;

/**
 * Represents a specific point where an eBPF probe can be attached.
 */
public class ProbePoint {
    private final ProbeType type;
    private final String programFile;
    private final String symbol;
    private final long offset;
    private final String kernelFunction;
    private final String category;
    private final String name;
    private final String interfaceName;
    private final int perfType;
    private final long perfConfig;
    private final long samplePeriod;

    private ProbePoint(Builder builder) {
        this.type = builder.type;
        this.programFile = builder.programFile;
        this.symbol = builder.symbol;
        this.offset = builder.offset;
        this.kernelFunction = builder.kernelFunction;
        this.category = builder.category;
        this.name = builder.name;
        this.interfaceName = builder.interfaceName;
        this.perfType = builder.perfType;
        this.perfConfig = builder.perfConfig;
        this.samplePeriod = builder.samplePeriod;
    }

    public ProbeType getType() {
        return type;
    }

    public String getProgramFile() {
        return programFile;
    }

    public String getSymbol() {
        return symbol;
    }

    public long getOffset() {
        return offset;
    }

    public String getKernelFunction() {
        return kernelFunction;
    }

    public String getCategory() {
        return category;
    }

    public String getName() {
        return name;
    }

    public String getInterfaceName() {
        return interfaceName;
    }

    public int getPerfType() {
        return perfType;
    }

    public long getPerfConfig() {
        return perfConfig;
    }

    public long getSamplePeriod() {
        return samplePeriod;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ProbePoint that = (ProbePoint) o;
        return offset == that.offset &&
               type == that.type &&
               Objects.equals(symbol, that.symbol) &&
               Objects.equals(kernelFunction, that.kernelFunction) &&
               Objects.equals(category, that.category) &&
               Objects.equals(name, that.name);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, symbol, offset, kernelFunction, category, name);
    }

    @Override
    public String toString() {
        return "ProbePoint{" +
               "type=" + type +
               ", programFile='" + programFile + '\'' +
               ", symbol='" + symbol + '\'' +
               ", kernelFunction='" + kernelFunction + '\'' +
               ", name='" + name + '\'' +
               '}';
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private ProbeType type;
        private String programFile;
        private String symbol;
        private long offset;
        private String kernelFunction;
        private String category;
        private String name;
        private String interfaceName;
        private int perfType;
        private long perfConfig;
        private long samplePeriod = 1;

        public Builder type(ProbeType type) {
            this.type = type;
            return this;
        }

        public Builder programFile(String programFile) {
            this.programFile = programFile;
            return this;
        }

        public Builder symbol(String symbol) {
            this.symbol = symbol;
            return this;
        }

        public Builder offset(long offset) {
            this.offset = offset;
            return this;
        }

        public Builder kernelFunction(String kernelFunction) {
            this.kernelFunction = kernelFunction;
            return this;
        }

        public Builder category(String category) {
            this.category = category;
            return this;
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder interfaceName(String interfaceName) {
            this.interfaceName = interfaceName;
            return this;
        }

        public Builder perfType(int perfType) {
            this.perfType = perfType;
            return this;
        }

        public Builder perfConfig(long perfConfig) {
            this.perfConfig = perfConfig;
            return this;
        }

        public Builder samplePeriod(long samplePeriod) {
            this.samplePeriod = samplePeriod;
            return this;
        }

        public ProbePoint build() {
            Objects.requireNonNull(type, "Probe type must be specified");
            Objects.requireNonNull(programFile, "Program file must be specified");
            return new ProbePoint(this);
        }
    }
}
