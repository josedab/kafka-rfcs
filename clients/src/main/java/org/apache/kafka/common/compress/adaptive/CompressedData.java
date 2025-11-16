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

/**
 * Represents compressed data with metadata.
 */
public class CompressedData {

    private final byte[] data;
    private final String dictionaryId;
    private final String compressionType;

    public CompressedData(byte[] data, String dictionaryId, String compressionType) {
        this.data = data;
        this.dictionaryId = dictionaryId;
        this.compressionType = compressionType;
    }

    public byte[] getData() {
        return data;
    }

    public String getDictionaryId() {
        return dictionaryId;
    }

    public String getCompressionType() {
        return compressionType;
    }
}
