/*
 * Copyright 2018 Feedzai
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.feedzai.commons.sql.abstraction.engine;

import com.feedzai.commons.sql.abstraction.ddl.DbEntity;
import com.feedzai.commons.sql.abstraction.engine.testconfig.DatabaseConfiguration;
import com.feedzai.commons.sql.abstraction.engine.testconfig.DatabaseTestUtil;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.mockito.stubbing.Answer;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Properties;

import static com.feedzai.commons.sql.abstraction.engine.EngineTestUtils.buildEntity;
import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.ENGINE;
import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.JDBC;
import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.PASSWORD;
import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.SCHEMA_POLICY;
import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.USERNAME;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * Tests closing a {@link DatabaseEngine} to make sure all resources are cleaned up correctly.
 * <p>
 * It tests with each schema policy.
 *
 * @author David Fialho (david.fialho@feedzai.com)
 * @since 2.1.13
 */
@RunWith(Parameterized.class)
public class EngineCloseTest {

    protected DatabaseEngine engine;
    protected Properties properties;

    // Parameters
    protected DatabaseConfiguration config;
    protected String schemaPolicy;

    @Parameterized.Parameters
    public static Collection<Object[]> data() throws Exception {

        final Collection<DatabaseConfiguration> configurations = DatabaseTestUtil.loadConfigurations();
        final Collection<String> schemaPolicies = Arrays.asList(
                "drop-create",
                "create-drop",
                "create",
                "none"
        );

        final ArrayList<Object[]> data = new ArrayList<>();
        for (final DatabaseConfiguration configuration : configurations) {
            for (final String schemaPolicy : schemaPolicies) {
                data.add(new Object[]{configuration, schemaPolicy});
            }
        }

        return data;
    }

    public EngineCloseTest(final DatabaseConfiguration config, final String schemaPolicy) {
        this.config = config;
        this.schemaPolicy = schemaPolicy;
    }

    @Before
    public void setUp() throws DatabaseFactoryException {
        properties = new Properties() {{
            setProperty(JDBC, config.jdbc);
            setProperty(USERNAME, config.username);
            setProperty(PASSWORD, config.password);
            setProperty(ENGINE, config.engine);
            setProperty(SCHEMA_POLICY, schemaPolicy);
        }};

        engine = DatabaseFactory.getConnection(properties);
    }

    /**
     * Test that closing a database engine with multiple entities closes all insert statements associated with each
     * entity, regardless of the schema policy used.
     * <p>
     * Each entity is associated with 3 prepared statements. This test ensures that 3 PSs per entity are closed.
     *
     * @throws Exception If anything goes wrong in the test.
     * @since 2.1.13
     */
    @Test
    public void closingAnEngineShouldFlushAndCloseInsertPSsAndCloseCachedPSs() throws Exception {

        // Spy the engine and its connection so that every PreparedStatement created through the
        // connection can be captured and inspected (replaces jMockit's @Capturing Statement).
        final Connection testConnection = spy(this.engine.getConnection());
        ((AbstractDatabaseEngine) this.engine).conn = testConnection;
        this.engine = spy(this.engine);

        // Capture every PreparedStatement created by the connection. Each is a Mockito mock (not a
        // spy over a real statement) so no SQL is actually executed against the database - this
        // mirrors jMockit's @Capturing Statement, which fully mocked every Statement instance - and
        // its close()/executeBatch() invocations can be counted afterwards.
        final List<PreparedStatement> preparedStatements = new ArrayList<>();
        final Answer<PreparedStatement> preparedStatementAnswer = invocation -> {
            final PreparedStatement ps = mock(PreparedStatement.class);
            preparedStatements.add(ps);
            return ps;
        };

        doAnswer(preparedStatementAnswer).when(testConnection).prepareStatement(anyString());
        doAnswer(preparedStatementAnswer).when(testConnection).prepareStatement(anyString(), anyInt());
        doAnswer(preparedStatementAnswer).when(testConnection).prepareStatement(anyString(), anyInt(), anyInt());
        doAnswer(preparedStatementAnswer).when(testConnection).prepareStatement(anyString(), anyInt(), anyInt(), anyInt());
        doAnswer(preparedStatementAnswer).when(testConnection).prepareStatement(anyString(), any(int[].class));
        doAnswer(preparedStatementAnswer).when(testConnection).prepareStatement(anyString(), any(String[].class));

        engine.addEntity(buildEntity("ENTITY-1"));
        engine.addEntity(buildEntity("ENTITY-2"));

        final List<PreparedStatement> entityPSs = new ArrayList<>(preparedStatements);

        engine.createPreparedStatement("PS-1", "SELECT * FROM ENTITY-1");
        engine.createPreparedStatement("PS-2", "SELECT * FROM ENTITY-2");

        // Prevent the temporary statements, created while dropping entities, from affecting the
        // number of close() invocations
        doNothing()
                .when(this.engine)
                .dropEntity(any(DbEntity.class));

        engine.close();

        assertEquals("Expected 3 PS per entity (2 entities).", 6, entityPSs.size());
        assertEquals("Expected 2 explicit PSs.", 2, preparedStatements.size() - entityPSs.size());

        for (final PreparedStatement ps : entityPSs) {
            verify(ps, times(1).description("All insert PSs should be flushed via executeBatch")).executeBatch();
        }

        for (final PreparedStatement ps : preparedStatements) {
            verify(ps, times(1).description("All insert PSs and cached PSs should be closed")).close();
        }
    }
}
