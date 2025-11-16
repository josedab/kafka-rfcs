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
package org.apache.kafka.wasm;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;

/**
 * Registry for discovering and downloading WASM plugins
 */
public class PluginRegistry {
    private static final Logger log = LoggerFactory.getLogger(PluginRegistry.class);
    private static final int DOWNLOAD_TIMEOUT_MS = 30000; // 30 seconds
    private static final int MAX_PLUGIN_SIZE = 100 * 1024 * 1024; // 100MB

    /**
     * Download a plugin from its binary URL
     *
     * @param descriptor Plugin descriptor
     * @return WASM module bytes
     * @throws IOException if download fails
     */
    public byte[] downloadPlugin(PluginDescriptor descriptor) throws IOException {
        String binaryUrl = descriptor.getBinaryUrl();
        log.info("Downloading plugin from: {}", binaryUrl);

        URL url = new URL(binaryUrl);
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        connection.setConnectTimeout(DOWNLOAD_TIMEOUT_MS);
        connection.setReadTimeout(DOWNLOAD_TIMEOUT_MS);
        connection.setRequestMethod("GET");

        try {
            int responseCode = connection.getResponseCode();
            if (responseCode != HttpURLConnection.HTTP_OK) {
                throw new IOException("Failed to download plugin: HTTP " + responseCode);
            }

            int contentLength = connection.getContentLength();
            if (contentLength > MAX_PLUGIN_SIZE) {
                throw new IOException("Plugin size exceeds maximum: " + contentLength + " > " + MAX_PLUGIN_SIZE);
            }

            try (InputStream input = connection.getInputStream();
                 ByteArrayOutputStream output = new ByteArrayOutputStream()) {

                byte[] buffer = new byte[8192];
                int bytesRead;
                int totalRead = 0;

                while ((bytesRead = input.read(buffer)) != -1) {
                    output.write(buffer, 0, bytesRead);
                    totalRead += bytesRead;

                    if (totalRead > MAX_PLUGIN_SIZE) {
                        throw new IOException("Plugin size exceeds maximum during download");
                    }
                }

                byte[] result = output.toByteArray();
                log.info("Downloaded plugin: {} bytes", result.length);
                return result;
            }
        } finally {
            connection.disconnect();
        }
    }
}
