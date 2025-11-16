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

package org.apache.kafka.common.compress.adaptive;

import java.util.Objects;

/**
 * Statistics about compression performance for a dictionary.
 */
public class CompressionStats {

    private final double compressionRatio;
    private final long totalBytesCompressed;
    private final long totalBytesUncompressed;
    private final double averageCompressionTimeMs;
    private final double averageDecompressionTimeMs;

    public CompressionStats(double compressionRatio, long totalBytesCompressed,
                          long totalBytesUncompressed, double averageCompressionTimeMs,
                          double averageDecompressionTimeMs) {
        this.compressionRatio = compressionRatio;
        this.totalBytesCompressed = totalBytesCompressed;
        this.totalBytesUncompressed = totalBytesUncompressed;
        this.averageCompressionTimeMs = averageCompressionTimeMs;
        this.averageDecompressionTimeMs = averageDecompressionTimeMs;
    }

    public double getCompressionRatio() {
        return compressionRatio;
    }

    public long getTotalBytesCompressed() {
        return totalBytesCompressed;
    }

    public long getTotalBytesUncompressed() {
        return totalBytesUncompressed;
    }

    public double getAverageCompressionTimeMs() {
        return averageCompressionTimeMs;
    }

    public double getAverageDecompressionTimeMs() {
        return averageDecompressionTimeMs;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CompressionStats that = (CompressionStats) o;
        return Double.compare(that.compressionRatio, compressionRatio) == 0 &&
               totalBytesCompressed == that.totalBytesCompressed &&
               totalBytesUncompressed == that.totalBytesUncompressed &&
               Double.compare(that.averageCompressionTimeMs, averageCompressionTimeMs) == 0 &&
               Double.compare(that.averageDecompressionTimeMs, averageDecompressionTimeMs) == 0;
    }

    @Override
    public int hashCode() {
        return Objects.hash(compressionRatio, totalBytesCompressed, totalBytesUncompressed,
                          averageCompressionTimeMs, averageDecompressionTimeMs);
    }

    @Override
    public String toString() {
        return "CompressionStats{" +
               "compressionRatio=" + compressionRatio +
               ", totalBytesCompressed=" + totalBytesCompressed +
               ", totalBytesUncompressed=" + totalBytesUncompressed +
               ", averageCompressionTimeMs=" + averageCompressionTimeMs +
               ", averageDecompressionTimeMs=" + averageDecompressionTimeMs +
               '}';
    }
}
