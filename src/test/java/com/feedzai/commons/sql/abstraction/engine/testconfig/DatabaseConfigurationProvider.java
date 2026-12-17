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

import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.params.provider.AnnotationBasedArgumentsProvider;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.support.ParameterDeclarations;
import org.junit.platform.commons.JUnitException;

import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assumptions.abort;

/**
 * {@link AnnotationBasedArgumentsProvider} backing {@link DatabaseConfigurationSource}.
 * <p>
 * Loads the {@link DatabaseConfiguration}s of the vendors requested in the annotation and provides each one as an
 * {@link Arguments} set named after its vendor. If no configuration is available, the test is aborted.
 *
 * @author José Fidalgo (jose.fidalgo@feedzai.com)
 * @see DatabaseConfigurationSource
 * @see DatabaseTestUtil#loadConfigurations(String...)
 */
public class DatabaseConfigurationProvider extends AnnotationBasedArgumentsProvider<DatabaseConfigurationSource> {

    @Override
    protected Stream<? extends Arguments> provideArguments(final ParameterDeclarations parameters,
                                                           final ExtensionContext context,
                                                           final DatabaseConfigurationSource annotation) {
        final Set<DatabaseConfiguration> databaseConfigurations;

        try {
            databaseConfigurations = DatabaseTestUtil.loadConfigurations(annotation.vendors());
        } catch (final Exception e) {
            throw new JUnitException("Error loading DB configurations.", e);
        }

        if (databaseConfigurations.isEmpty()) {
            abort("DatabaseConfigurations empty ─ skipping tests.");
        }

        return databaseConfigurations
                .stream()
                .map(db -> Arguments.argumentSet(db.vendor, db));
    }
}
