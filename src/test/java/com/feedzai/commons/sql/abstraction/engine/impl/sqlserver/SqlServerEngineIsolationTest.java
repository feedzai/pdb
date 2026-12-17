/*
 * Copyright 2019 Feedzai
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

package com.feedzai.commons.sql.abstraction.engine.impl.sqlserver;

import com.feedzai.commons.sql.abstraction.engine.DatabaseFactory;
import com.feedzai.commons.sql.abstraction.engine.DatabaseFactoryException;
import com.feedzai.commons.sql.abstraction.engine.testconfig.DatabaseConfiguration;
import com.feedzai.commons.sql.abstraction.engine.testconfig.DatabaseConfigurationSource;
import com.microsoft.sqlserver.jdbc.SQLServerConnection;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;

import java.util.Objects;
import java.util.Properties;

import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.ISOLATION_LEVEL;
import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.SCHEMA_POLICY;

/**
 * Additional isolation tests for SQL Server.
 *
 * @author José Fidalgo (jose.fidalgo@feedzai.com)
 * @since 2.4.7
 */
@ParameterizedClass(allowZeroInvocations = true)
@DatabaseConfigurationSource(vendors = "sqlserver")
public class SqlServerEngineIsolationTest {

    private Properties properties;

    @Parameter
    public DatabaseConfiguration config;

    @BeforeEach
    public void init() throws Exception {
        this.properties = this.config.toProperties();
        properties.setProperty(SCHEMA_POLICY, "create");
        properties.setProperty(ISOLATION_LEVEL, Objects.toString(SQLServerConnection.TRANSACTION_SNAPSHOT));
    }

    /**
     * Tests support for the custom isolation level "transaction snapshot" available in SQL Server (which has the same
     * behavior as "serializable" in other DB engines like PostgreSQL and Oracle).
     *
     * @throws DatabaseFactoryException if something goes wrong in the test.
     */
    @Test
    public void snapshotTest() throws DatabaseFactoryException {
        this.properties.setProperty(ISOLATION_LEVEL, Objects.toString(SQLServerConnection.TRANSACTION_SNAPSHOT));
        DatabaseFactory.getConnection(properties);
    }

}
