/*
 * Copyright 2026 Feedzai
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

package com.feedzai.commons.sql.abstraction.engine.testconfig;

import org.junit.jupiter.params.provider.ArgumentsSource;

import java.lang.annotation.ElementType;
import java.lang.annotation.Inherited;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * JUnit 5 {@link ArgumentsSource} annotation that supplies {@link DatabaseConfiguration} instances to a
 * parameterized test (or to all the parameterized tests of the annotated class).
 * <p>
 * The configurations come from {@link DatabaseTestUtil#loadConfigurations(String...)}, i.e. only the database
 * instances enabled for the current test run are provided. If none match, the test is aborted (skipped).
 * Each configuration is presented as an argument set named after its vendor.
 *
 * @author José Fidalgo (jose.fidalgo@feedzai.com)
 * @see DatabaseConfigurationProvider
 */
@Target({ElementType.METHOD, ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
@Inherited
@ArgumentsSource(DatabaseConfigurationProvider.class)
public @interface DatabaseConfigurationSource {

    /**
     * The vendors to provide configurations for.
     * <p>
     * A configuration is selected when its vendor name starts with any of the given values, e.g. {@code "h2"}
     * matches {@code h2}, {@code h2remote}, {@code h2v2} and {@code h2v2remote}.
     * <p>
     * If empty (the default), no filtering is performed and all the available configurations are provided.
     *
     * @return The vendor name prefixes used to filter the configurations.
     */
    String[] vendors() default {};
}
