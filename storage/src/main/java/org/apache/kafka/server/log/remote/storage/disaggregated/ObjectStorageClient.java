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
package org.apache.kafka.server.log.remote.storage.disaggregated;

import java.util.concurrent.CompletableFuture;

/**
 * Interface for interacting with object storage (S3, GCS, Azure Blob Storage).
 * Implementations should handle authentication, retries, and connection pooling.
 */
public interface ObjectStorageClient {

    /**
     * Uploads an object to storage.
     *
     * @param key The object key
     * @param data The data to upload
     * @return A future that completes when the upload is done
     */
    CompletableFuture<Void> putObjectAsync(String key, byte[] data);

    /**
     * Downloads an object from storage.
     *
     * @param key The object key
     * @return A future containing the object data
     */
    CompletableFuture<byte[]> getObjectAsync(String key);

    /**
     * Deletes an object from storage.
     *
     * @param key The object key
     * @return A future that completes when the deletion is done
     */
    CompletableFuture<Void> deleteObjectAsync(String key);

    /**
     * Checks if an object exists in storage.
     *
     * @param key The object key
     * @return A future containing true if the object exists
     */
    CompletableFuture<Boolean> objectExistsAsync(String key);

    /**
     * Initiates a multipart upload.
     *
     * @param key The object key
     * @return A future containing the upload ID
     */
    CompletableFuture<String> initiateMultipartUpload(String key);

    /**
     * Uploads a part of a multipart upload.
     *
     * @param key The object key
     * @param uploadId The upload ID
     * @param partNumber The part number (starting from 1)
     * @param data The part data
     * @return A future containing the part ETag
     */
    CompletableFuture<String> uploadPart(String key, String uploadId, int partNumber, byte[] data);

    /**
     * Completes a multipart upload.
     *
     * @param key The object key
     * @param uploadId The upload ID
     * @param partETags The ETags of all uploaded parts
     * @return A future that completes when the upload is done
     */
    CompletableFuture<Void> completeMultipartUpload(String key, String uploadId, String[] partETags);

    /**
     * Closes the client and releases resources.
     */
    void close();
}
