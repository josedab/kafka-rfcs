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
package org.apache.kafka.sql.compiler;

import org.apache.kafka.sql.KafkaSqlEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for SqlToStreamsCompiler.
 */
public class SqlToStreamsCompilerTest {

    private KafkaSqlEngine sqlEngine;
    private SqlToStreamsCompiler compiler;

    @BeforeEach
    public void setUp() {
        sqlEngine = new KafkaSqlEngine();
        compiler = new SqlToStreamsCompiler(sqlEngine);
    }

    @AfterEach
    public void tearDown() {
        if (sqlEngine != null) {
            sqlEngine.close();
        }
    }

    @Test
    public void testCompileSimpleSelect() throws Exception {
        String sql = "SELECT * FROM purchases";
        String topology = compiler.compile(sql);

        assertNotNull(topology);
        assertTrue(topology.contains("Kafka Streams Topology"));
        assertTrue(topology.contains("purchases"));
    }

    @Test
    public void testCompileWithFilter() throws Exception {
        String sql = "SELECT * FROM purchases WHERE amount > 100";
        String topology = compiler.compile(sql);

        assertNotNull(topology);
        assertTrue(topology.contains("Filter"));
    }

    @Test
    public void testCompileWithAggregation() throws Exception {
        String sql = "SELECT user_id, COUNT(*) FROM purchases GROUP BY user_id";
        String topology = compiler.compile(sql);

        assertNotNull(topology);
        assertTrue(topology.contains("Aggregate"));
    }
}
