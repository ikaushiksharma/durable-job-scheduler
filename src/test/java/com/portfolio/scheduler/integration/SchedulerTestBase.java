package com.portfolio.scheduler.integration;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Real Postgres.
 *
 * <p>Non-negotiable here: the entire design rests on {@code SELECT ... FOR UPDATE SKIP LOCKED},
 * partial indexes, and partial unique indexes. H2 supports none of them faithfully, so a test
 * against it would be exercising a completely different concurrency model — and would pass.
 */
public abstract class SchedulerTestBase {

    protected static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("scheduler")
                    .withUsername("scheduler")
                    .withPassword("scheduler");

    static {
        POSTGRES.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }
}
