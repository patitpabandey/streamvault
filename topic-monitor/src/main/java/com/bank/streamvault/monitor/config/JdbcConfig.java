package com.bank.streamvault.monitor.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

import javax.sql.DataSource;

/**
 * The DataSource itself is auto-configured by Spring Boot from
 * spring.datasource.* (driver-class-name=net.snowflake.client.jdbc.SnowflakeDriver,
 * url/username/password sourced from env vars populated by the Secrets
 * Manager CSI driver at pod start — see application.yml and k8s/deployment.yaml).
 * This class only adds the NamedParameterJdbcTemplate used throughout
 * consumer/manifest/recon for the MONITOR schema MERGE/UPDATE/INSERT statements.
 */
@Configuration
public class JdbcConfig {

    @Bean
    public NamedParameterJdbcTemplate namedParameterJdbcTemplate(DataSource dataSource) {
        return new NamedParameterJdbcTemplate(dataSource);
    }

    @Bean
    public JdbcTemplate jdbcTemplate(DataSource dataSource) {
        return new JdbcTemplate(dataSource);
    }
}
