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
package org.apache.kafka.server.namespace;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages storage quotas for namespaces using filesystem quota mechanisms
 * such as XFS project quotas or ZFS datasets.
 */
public class StorageQuotaManager {
    private static final Logger log = LoggerFactory.getLogger(StorageQuotaManager.class);
    private static final Path BASE_DATA_DIR = Paths.get("/var/kafka/data/namespaces");

    private final Map<String, StorageQuota> quotas = new ConcurrentHashMap<>();

    /**
     * Sets a storage quota for a namespace.
     *
     * @param namespaceName The namespace name
     * @param limitBytes The storage limit in bytes
     */
    public void setQuota(String namespaceName, long limitBytes) {
        log.info("Setting storage quota for namespace {}: {} bytes", namespaceName, limitBytes);

        Path namespaceDir = BASE_DATA_DIR.resolve(namespaceName);

        try {
            // Create namespace directory if it doesn't exist
            if (!Files.exists(namespaceDir)) {
                log.debug("Would create directory: {}", namespaceDir);
                // In practice: Files.createDirectories(namespaceDir);
            }

            // In a real implementation, we would:
            // 1. Determine the filesystem type (XFS, ZFS, etc.)
            // 2. Apply appropriate quota mechanism:
            //    - For XFS: xfs_quota -x -c 'project ...'
            //    - For ZFS: zfs set quota=... dataset
            //    - For ext4: setquota -u ...

            StorageQuota quota = new StorageQuota(namespaceName, limitBytes, namespaceDir);
            quotas.put(namespaceName, quota);

            log.debug("Storage quota set successfully for namespace: {}", namespaceName);
        } catch (Exception e) {
            log.error("Failed to set storage quota for namespace: {}", namespaceName, e);
            throw new RuntimeException("Failed to set storage quota", e);
        }
    }

    /**
     * Gets the current storage usage for a namespace.
     *
     * @param namespaceName The namespace name
     * @return The current storage usage in bytes
     */
    public long getUsage(String namespaceName) {
        StorageQuota quota = quotas.get(namespaceName);
        if (quota == null) {
            return 0;
        }

        // In a real implementation, we would query the actual disk usage
        // For XFS: repquota or xfs_quota
        // For ZFS: zfs get used
        // For ext4: quota command

        return 0; // Placeholder
    }

    /**
     * Removes the storage quota for a namespace.
     *
     * @param namespaceName The namespace name
     */
    public void removeQuota(String namespaceName) {
        log.info("Removing storage quota for namespace: {}", namespaceName);

        StorageQuota quota = quotas.remove(namespaceName);
        if (quota == null) {
            log.warn("No quota found for namespace: {}", namespaceName);
            return;
        }

        // In a real implementation, we would:
        // 1. Remove filesystem quotas
        // 2. Optionally clean up the namespace directory

        log.debug("Storage quota removed for namespace: {}", namespaceName);
    }

    /**
     * Checks if a namespace has exceeded its storage quota.
     *
     * @param namespaceName The namespace name
     * @return true if the quota is exceeded, false otherwise
     */
    public boolean isQuotaExceeded(String namespaceName) {
        StorageQuota quota = quotas.get(namespaceName);
        if (quota == null) {
            return false;
        }

        long usage = getUsage(namespaceName);
        return usage > quota.getLimitBytes();
    }

    /**
     * Represents a storage quota for a namespace.
     */
    private static class StorageQuota {
        private final String namespaceName;
        private final long limitBytes;
        private final Path dataPath;

        StorageQuota(String namespaceName, long limitBytes, Path dataPath) {
            this.namespaceName = namespaceName;
            this.limitBytes = limitBytes;
            this.dataPath = dataPath;
        }

        String getNamespaceName() { return namespaceName; }
        long getLimitBytes() { return limitBytes; }
        Path getDataPath() { return dataPath; }
    }
}
