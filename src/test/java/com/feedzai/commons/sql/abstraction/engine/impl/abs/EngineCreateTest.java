/*
 * Copyright 2014 Feedzai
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
package com.feedzai.commons.sql.abstraction.engine.impl.abs;

import com.feedzai.commons.sql.abstraction.ddl.DbEntity;
import com.feedzai.commons.sql.abstraction.dml.result.ResultColumn;
import com.feedzai.commons.sql.abstraction.engine.DatabaseEngine;
import com.feedzai.commons.sql.abstraction.engine.DatabaseEngineException;
import com.feedzai.commons.sql.abstraction.engine.DatabaseFactory;
import com.feedzai.commons.sql.abstraction.engine.DatabaseFactoryException;
import com.feedzai.commons.sql.abstraction.engine.DuplicateEngineException;
import com.feedzai.commons.sql.abstraction.engine.handler.OperationFault;
import com.feedzai.commons.sql.abstraction.engine.testconfig.DatabaseConfiguration;
import com.feedzai.commons.sql.abstraction.engine.testconfig.DatabaseConfigurationSource;
import com.feedzai.commons.sql.abstraction.entry.EntityEntry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;

import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static com.feedzai.commons.sql.abstraction.ddl.DbColumnType.INT;
import static com.feedzai.commons.sql.abstraction.dml.dialect.SqlBuilder.all;
import static com.feedzai.commons.sql.abstraction.dml.dialect.SqlBuilder.dbEntity;
import static com.feedzai.commons.sql.abstraction.dml.dialect.SqlBuilder.dbFk;
import static com.feedzai.commons.sql.abstraction.dml.dialect.SqlBuilder.select;
import static com.feedzai.commons.sql.abstraction.dml.dialect.SqlBuilder.table;
import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.RETRY_INTERVAL;
import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.SCHEMA_POLICY;
import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.TRANSLATOR;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * Tests engine creation.
 *
 * @author Rui Vilao (rui.vilao@feedzai.com)
 * @since 2.0.0
 */
@ParameterizedClass
@DatabaseConfigurationSource
public class EngineCreateTest {

    protected Properties properties;

    @Parameter
    public DatabaseConfiguration config;

    @BeforeEach
    public void init() {
        this.properties = this.config.toProperties();
        this.properties.setProperty(SCHEMA_POLICY, "create");
        this.properties.setProperty(RETRY_INTERVAL, "1000");
    }

    @Test
    public void addEntityWithSchemaAlreadyCreated2Test() throws DatabaseEngineException, DatabaseFactoryException {
        DatabaseEngine engine = DatabaseFactory.getConnection(properties);

        try {
            engine.dropEntity(dbEntity().name("TEST2").build());
            engine.dropEntity(dbEntity().name("TEST1").build());
        } catch (final DatabaseEngineException e) {
        }

        DbEntity entity1 = dbEntity()
                .name("TEST1")
                .addColumn("COL1", INT)
                .pkFields("COL1")
                .build();

        engine.addEntity(entity1);

        DbEntity entity2 = dbEntity()
                .name("TEST2")
                .addColumn("COL1", INT)
                .addColumn("COL2", INT)
                .pkFields("COL1")
                .addFk(
                        dbFk()
                                .addColumn("COL2")
                                .referencedTable("TEST1")
                                .addReferencedColumn("COL1")
                                .build()
                )
                .build();

        engine.addEntity(entity2);

        engine.close();

        engine = DatabaseFactory.getConnection(properties);

        engine.addEntity(entity1);
        engine.addEntity(entity2);

        engine.close();
    }

    @Test
    public void duplicationFailsTest() throws DatabaseFactoryException {
        try (final DatabaseEngine engine = DatabaseFactory.getConnection(properties)) {
            final Properties prop = new Properties();
            prop.setProperty(SCHEMA_POLICY, "drop-create");
            assertThatThrownBy(() -> engine.duplicate(prop, false))
                    .isExactlyInstanceOf(DuplicateEngineException.class)
                    .hasMessage("Duplicate can only be called if pdb.policy is set to 'create' or 'none'");
        }
    }

    @Test
    public void duplicationGoesOkTest() throws DatabaseFactoryException, DuplicateEngineException {
        DatabaseEngine engine = DatabaseFactory.getConnection(properties);


        engine.duplicate(properties, false);
    }

    @Test
    public void testWithFaultyTranslatorAndFailsTest() {
        properties.setProperty(TRANSLATOR, "java.lang.Object");
        assertThatThrownBy(() -> DatabaseFactory.getConnection(properties))
                .isExactlyInstanceOf(DatabaseFactoryException.class)
                .hasMessage("Provided translator does extend from AbstractTranslator.");
    }

    @Test
    public void testWithCustomTranslatorAndGoesOkTest() throws DatabaseFactoryException {
        properties.setProperty(TRANSLATOR, "com.feedzai.commons.sql.abstraction.engine.testconfig.CustomTranslator");
        DatabaseFactory.getConnection(properties);
    }

    @Test
    public void stopsWhenTableAlreadyExistsTest() throws Exception {
        final DatabaseEngine conn = DatabaseFactory.getConnection(properties);
        DatabaseEngine conn2 = conn.duplicate(new Properties(), false);

        conn2.setExceptionHandler((op, e) -> OperationFault.Type.TABLE_ALREADY_EXISTS != op.getType());

        DbEntity entity = dbEntity()
                .name("TEST")
                .addColumn("COL1", INT).build();

        conn.addEntity(entity);

        assertThatThrownBy(() -> conn2.addEntity(entity))
                .isExactlyInstanceOf(DatabaseEngineException.class)
                .hasMessageContaining("An error occurred performing an operation on entity '%s'; cause: ", entity.getName());
    }

    /**
     * Tests the error thrown when an entity is loaded and it doesn't exist in the database.
     *
     * @throws Exception If something goes wrong with the test.
     * @since 2.1.2
     */
    @Test
    public void testLoadEntityTableDoesNotExist() throws Exception {
        try (DatabaseEngine engine = DatabaseFactory.getConnection(properties)) {

            // make sure that entity doesn't exist
            silentTableDrop(engine, "TEST");

            DbEntity entity = dbEntity()
                    .name("TEST")
                    .addColumn("COL1", INT)
                    .pkFields("COL1")
                    .build();

            assertThatThrownBy(() -> {
                // some of the databases will throw the error on loadEntity, the others only on persist
                engine.loadEntity(entity);
                engine.persist(entity.getName(), new EntityEntry.Builder().set("COL1", 1).build());
            })
                    .isExactlyInstanceOf(DatabaseEngineException.class)
                    .extracting(Throwable::getMessage)
                    .isIn(
                            "Something went wrong persisting the entity",
                            "Something went wrong handling statement",
                            "Error while mapping variables to database"
                    );
        }
    }

    /**
     * Tests a normal usage of loadEntity on a database that already has the table defined.
     * <p>
     * Also validates that calling loadEntity multiple times is allowed.
     *
     * @throws Exception If something goes wrong with the test.
     * @since 2.1.2
     */
    @Test
    public void testLoadEntity() throws Exception {
        DbEntity entity = dbEntity()
                .name("TEST")
                .addColumn("COL1", INT)
                .pkFields("COL1")
                .build();

        // make sure that entity doesn't exist and then create it from scratch
        try (final DatabaseEngine engine = DatabaseFactory.getConnection(properties)) {
            silentTableDrop(engine, "TEST");
            engine.addEntity(entity);
        }

        try (final DatabaseEngine engine = DatabaseFactory.getConnection(properties)) {
            engine.loadEntity(entity);
            engine.persist(entity.getName(), new EntityEntry.Builder().set("COL1", 1).build());

            // make sure that calling loadEntity twice doesn't have any impact.
            engine.loadEntity(entity);
            engine.persist(entity.getName(), new EntityEntry.Builder().set("COL1", 2).build());

            List<Map<String, ResultColumn>> results = engine.query(select(all()).from(table(entity.getName())));

            assertEquals(2, results.size(), "Check that two lines are returned");
            assertEquals(1, results.get(0).get("COL1").toInt(), "Check that first result is correct");
            assertEquals(2, results.get(1).get("COL1").toInt(), "Check that second result is correct");
        }
    }

    /**
     * Tests that loadEntity method validates the entities.
     *
     * @throws Exception If something goes wrong with the test.
     * @since 2.1.2
     */
    @Test
    public void testLoadEntityInvalidTable() throws Exception {
        DbEntity entity = dbEntity()
                .addColumn("COL1", INT)
                .pkFields("COL1")
                .build();

        try (final DatabaseEngine engine = DatabaseFactory.getConnection(properties)) {
            assertThatThrownBy(() -> engine.loadEntity(entity))
                    .isExactlyInstanceOf(DatabaseEngineException.class)
                    .hasMessage("You have to define the entity name");
        }
    }

    /**
     * Tests that an entity that was loaded ny loadEntity is recovered with success on a database connection failure.
     *
     * @throws Exception If something goes wrong with the test.
     * @since 2.1.2
     */
    @Test
    public void testLoadAndRecoverEntity() throws Exception {
        DbEntity entity = dbEntity()
                .name("TEST")
                .addColumn("COL1", INT)
                .pkFields("COL1")
                .build();

        // make sure that entity doesn't exist and then create it from scratch
        try (final DatabaseEngine engine = DatabaseFactory.getConnection(properties)) {
            silentTableDrop(engine, "TEST");
            engine.addEntity(entity);
        }

        try (final DatabaseEngine engine = DatabaseFactory.getConnection(properties)) {

            engine.loadEntity(entity);

            // save the current connection to check if is not the same being used after the failure
            Connection oldConnection = engine.getConnection();

            // before persist force the connection to be closed in order to force a recover
            try {
                engine.getConnection().close();
            } catch (final Exception e) {
            }

            engine.persist(entity.getName(), new EntityEntry.Builder().set("COL1", 1).build());

            assertNotEquals(oldConnection, engine.getConnection(), "Check that old and new connections are not the same");

            // make sure that calling loadEntity twice doesn't have any impact.
            engine.loadEntity(entity);
            engine.loadEntity(entity);
            engine.persist(entity.getName(), new EntityEntry.Builder().set("COL1", 2).build());

            List<Map<String, ResultColumn>> results = engine.query(select(all()).from(table(entity.getName())));

            assertEquals(2, results.size(), "Check that two lines are returned");
            assertEquals(1, results.get(0).get("COL1").toInt(), "Check that first result is correct");
            assertEquals(2, results.get(1).get("COL1").toInt(), "Check that second result is correct");
        }
    }

    /**
     * Silently drops a table using a provided connection.
     *
     * @param engine    The database connection.
     * @param tableName The name of the table to drop.
     * @since 2.1.2
     */
    private void silentTableDrop(DatabaseEngine engine, String tableName) {
        try {
            engine.dropEntity(new DbEntity.Builder().name(tableName).build());
        } catch (final Exception ignored) {
        }
    }
}
