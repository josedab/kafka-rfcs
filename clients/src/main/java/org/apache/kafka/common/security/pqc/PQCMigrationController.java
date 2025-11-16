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
package org.apache.kafka.common.security.pqc;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Map;

/**
 * Controls the phased migration to post-quantum cryptography.
 *
 * <p>This controller implements a five-phase migration strategy to gradually
 * transition from classical to quantum-resistant cryptography while maintaining
 * backward compatibility and allowing time for client upgrades.</p>
 *
 * <h3>Migration Phases:</h3>
 * <ol>
 *   <li><b>Awareness</b>: Log PQC capabilities, use classical crypto</li>
 *   <li><b>Optional</b>: Support PQC but don't require it</li>
 *   <li><b>Preferred</b>: Prefer PQC when available, warn about classical</li>
 *   <li><b>Required</b>: Require PQC for new connections</li>
 *   <li><b>Exclusive</b>: PQC only, reject classical connections</li>
 * </ol>
 *
 * <h3>Configuration:</h3>
 * <pre>{@code
 * pqc.migration.start.date=2025-01-01
 * pqc.migration.enforcement.date=2026-01-01
 * pqc.legacy.algorithm.sunset=2027-01-01
 * }</pre>
 */
public class PQCMigrationController {

    private static final Logger log = LoggerFactory.getLogger(PQCMigrationController.class);

    /**
     * The five phases of PQC migration.
     */
    public enum MigrationPhase {
        /**
         * Phase 1: Awareness
         * <p>PQC support is logged and monitored but not used.
         * All connections use classical cryptography.</p>
         */
        PHASE_1_AWARENESS("awareness", 1),

        /**
         * Phase 2: Optional
         * <p>PQC is supported but not required. Clients that support
         * PQC will use hybrid mode, others use classical.</p>
         */
        PHASE_2_OPTIONAL("optional", 2),

        /**
         * Phase 3: Preferred
         * <p>PQC is preferred when available. Clients without PQC
         * support receive warnings in logs.</p>
         */
        PHASE_3_PREFERRED("preferred", 3),

        /**
         * Phase 4: Required
         * <p>PQC is required for all new connections. Connections
         * without PQC support are rejected.</p>
         */
        PHASE_4_REQUIRED("required", 4),

        /**
         * Phase 5: Exclusive
         * <p>PQC-only mode. All classical crypto is disabled.
         * Only quantum-resistant algorithms are accepted.</p>
         */
        PHASE_5_EXCLUSIVE("exclusive", 5);

        private final String name;
        private final int level;

        MigrationPhase(String name, int level) {
            this.name = name;
            this.level = level;
        }

        public String phaseName() {
            return name;
        }

        public int level() {
            return level;
        }

        public static MigrationPhase fromString(String name) {
            for (MigrationPhase phase : values()) {
                if (phase.name.equalsIgnoreCase(name)) {
                    return phase;
                }
            }
            throw new IllegalArgumentException("Unknown migration phase: " + name);
        }
    }

    private final MigrationConfig config;
    private volatile MigrationPhase currentPhase;

    /**
     * Creates a new migration controller with the given configuration.
     *
     * @param config the migration configuration
     */
    public PQCMigrationController(MigrationConfig config) {
        this.config = config;
        this.currentPhase = determineCurrentPhase();
    }

    /**
     * Creates a migration controller from configuration properties.
     *
     * @param configs the configuration map
     * @return a new migration controller
     */
    public static PQCMigrationController fromConfig(Map<String, ?> configs) {
        MigrationConfig migrationConfig = MigrationConfig.fromMap(configs);
        return new PQCMigrationController(migrationConfig);
    }

    /**
     * Handles a client connection based on the current migration phase.
     *
     * @param conn the client connection
     * @throws ConnectionRejectedException if the connection is rejected
     */
    public void handleConnection(ClientConnection conn) throws ConnectionRejectedException {
        MigrationPhase phase = getCurrentPhase();

        switch (phase) {
            case PHASE_1_AWARENESS:
                handlePhase1Awareness(conn);
                break;

            case PHASE_2_OPTIONAL:
                handlePhase2Optional(conn);
                break;

            case PHASE_3_PREFERRED:
                handlePhase3Preferred(conn);
                break;

            case PHASE_4_REQUIRED:
                handlePhase4Required(conn);
                break;

            case PHASE_5_EXCLUSIVE:
                handlePhase5Exclusive(conn);
                break;

            default:
                throw new IllegalStateException("Unknown migration phase: " + phase);
        }
    }

    /**
     * Phase 1: Log PQC capabilities and use classical crypto.
     */
    private void handlePhase1Awareness(ClientConnection conn) {
        logPQCCapabilities(conn);
        conn.useCryptographyMode(CryptoMode.CLASSICAL);
        log.info("Connection from {} using classical crypto (Phase 1: Awareness)",
                conn.remoteAddress());
    }

    /**
     * Phase 2: Use hybrid if supported, otherwise classical.
     */
    private void handlePhase2Optional(ClientConnection conn) {
        if (conn.supportsPQC()) {
            conn.useCryptographyMode(CryptoMode.HYBRID);
            log.info("Connection from {} using hybrid crypto (classical + PQC)",
                    conn.remoteAddress());
        } else {
            conn.useCryptographyMode(CryptoMode.CLASSICAL);
            log.info("Connection from {} using classical crypto (PQC not supported)",
                    conn.remoteAddress());
        }
    }

    /**
     * Phase 3: Prefer PQC, warn about classical.
     */
    private void handlePhase3Preferred(ClientConnection conn) {
        if (conn.supportsPQC()) {
            conn.useCryptographyMode(CryptoMode.PQC_ONLY);
            log.info("Connection from {} using PQC-only mode", conn.remoteAddress());
        } else {
            conn.useCryptographyMode(CryptoMode.CLASSICAL);
            log.warn("Connection from {} using classical crypto. " +
                    "PQC will be required in phase 4. Please upgrade client.",
                    conn.remoteAddress());
        }
    }

    /**
     * Phase 4: Require PQC for all connections.
     */
    private void handlePhase4Required(ClientConnection conn) throws ConnectionRejectedException {
        if (!conn.supportsPQC()) {
            log.error("Rejecting connection from {} - PQC support required",
                    conn.remoteAddress());
            throw new ConnectionRejectedException("PQC support required in phase 4");
        }
        conn.useCryptographyMode(CryptoMode.PQC_ONLY);
        log.info("Connection from {} using PQC-only mode", conn.remoteAddress());
    }

    /**
     * Phase 5: PQC exclusive, reject any classical crypto.
     */
    private void handlePhase5Exclusive(ClientConnection conn) throws ConnectionRejectedException {
        if (!conn.supportsPQC() || conn.supportsClassicalOnly()) {
            log.error("Rejecting connection from {} - PQC-only mode enforced",
                    conn.remoteAddress());
            throw new ConnectionRejectedException("PQC-only mode enforced in phase 5");
        }
        conn.useCryptographyMode(CryptoMode.PQC_ONLY);
        log.debug("Connection from {} using PQC-only mode", conn.remoteAddress());
    }

    /**
     * Logs the PQC capabilities of a connection.
     */
    private void logPQCCapabilities(ClientConnection conn) {
        log.info("Client {} PQC capabilities: supported={}, algorithms={}",
                conn.remoteAddress(),
                conn.supportsPQC(),
                conn.supportedPQCAlgorithms());
    }

    /**
     * Determines the current migration phase based on dates.
     *
     * @return the current migration phase
     */
    private MigrationPhase determineCurrentPhase() {
        if (config.manualPhase() != null) {
            return config.manualPhase();
        }

        LocalDate now = LocalDate.now();
        LocalDate startDate = config.migrationStartDate();
        LocalDate enforcementDate = config.enforcementDate();
        LocalDate sunsetDate = config.sunsetDate();

        if (now.isBefore(startDate)) {
            return MigrationPhase.PHASE_1_AWARENESS;
        } else if (now.isBefore(startDate.plusMonths(3))) {
            return MigrationPhase.PHASE_2_OPTIONAL;
        } else if (now.isBefore(enforcementDate)) {
            return MigrationPhase.PHASE_3_PREFERRED;
        } else if (now.isBefore(sunsetDate)) {
            return MigrationPhase.PHASE_4_REQUIRED;
        } else {
            return MigrationPhase.PHASE_5_EXCLUSIVE;
        }
    }

    /**
     * Gets the current migration phase.
     *
     * @return the current phase
     */
    public MigrationPhase getCurrentPhase() {
        return currentPhase;
    }

    /**
     * Manually sets the migration phase (for testing or manual control).
     *
     * @param phase the phase to set
     */
    public void setPhase(MigrationPhase phase) {
        this.currentPhase = phase;
        log.info("Migration phase manually set to: {}", phase);
    }

    /**
     * Cryptography modes supported during migration.
     */
    public enum CryptoMode {
        CLASSICAL,  // Classical algorithms only
        HYBRID,     // Classical + PQC
        PQC_ONLY    // PQC algorithms only
    }

    /**
     * Represents a client connection with PQC capability information.
     */
    public interface ClientConnection {
        String remoteAddress();
        boolean supportsPQC();
        boolean supportsClassicalOnly();
        String supportedPQCAlgorithms();
        void useCryptographyMode(CryptoMode mode);
    }

    /**
     * Exception thrown when a connection is rejected due to migration policy.
     */
    public static class ConnectionRejectedException extends Exception {
        public ConnectionRejectedException(String message) {
            super(message);
        }
    }

    /**
     * Configuration for PQC migration.
     */
    public static class MigrationConfig {
        private final LocalDate migrationStartDate;
        private final LocalDate enforcementDate;
        private final LocalDate sunsetDate;
        private final MigrationPhase manualPhase;

        public MigrationConfig(LocalDate migrationStartDate,
                              LocalDate enforcementDate,
                              LocalDate sunsetDate,
                              MigrationPhase manualPhase) {
            this.migrationStartDate = migrationStartDate;
            this.enforcementDate = enforcementDate;
            this.sunsetDate = sunsetDate;
            this.manualPhase = manualPhase;
        }

        public LocalDate migrationStartDate() {
            return migrationStartDate;
        }

        public LocalDate enforcementDate() {
            return enforcementDate;
        }

        public LocalDate sunsetDate() {
            return sunsetDate;
        }

        public MigrationPhase manualPhase() {
            return manualPhase;
        }

        public static MigrationConfig fromMap(Map<String, ?> configs) {
            DateTimeFormatter formatter = DateTimeFormatter.ISO_LOCAL_DATE;

            LocalDate startDate = LocalDate.parse(
                (String) configs.getOrDefault("pqc.migration.start.date", "2025-01-01"),
                formatter
            );
            LocalDate enforcementDate = LocalDate.parse(
                (String) configs.getOrDefault("pqc.migration.enforcement.date", "2026-01-01"),
                formatter
            );
            LocalDate sunsetDate = LocalDate.parse(
                (String) configs.getOrDefault("pqc.legacy.algorithm.sunset", "2027-01-01"),
                formatter
            );

            String manualPhaseStr = (String) configs.get("pqc.migration.phase.manual");
            MigrationPhase manualPhase = manualPhaseStr != null ?
                MigrationPhase.fromString(manualPhaseStr) : null;

            return new MigrationConfig(startDate, enforcementDate, sunsetDate, manualPhase);
        }
    }
}
