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
package com.feedzai.commons.sql.abstraction.engine;

import com.feedzai.commons.sql.abstraction.engine.testconfig.DatabaseConfiguration;
import com.feedzai.commons.sql.abstraction.engine.testconfig.DatabaseConfigurationSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;

import java.util.Properties;

import static com.feedzai.commons.sql.abstraction.engine.configuration.PdbProperties.SCHEMA_POLICY;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * @author Rui Vilao (rui.vilao@feedzai.com)
 * @since 2.0.0
 */
@ParameterizedClass
@DatabaseConfigurationSource
public class DatabaseFactoryTest {

    @Parameter
    public DatabaseConfiguration config;

    @Test
    public void getEngineTest() throws DatabaseFactoryException, ClassNotFoundException {
        final Properties properties = this.config.toProperties();
        properties.setProperty(SCHEMA_POLICY, "create");

        DatabaseEngine de = DatabaseFactory.getConnection(properties);

        assertEquals(Class.forName(config.engine), de.getClass(), "class ok?");
    }
}
