package dev.responsive.kafka.api.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Map;
import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;

class ResponsiveConfigTest {
  @Test
  public void shouldRejectRemovedRs3Backend() {
    assertThrows(ConfigException.class, () -> ResponsiveConfig.responsiveConfig(
        Map.of(ResponsiveConfig.STORAGE_BACKEND_TYPE_CONFIG, "RS3")));
  }

  @Test
  public void shouldRejectRemovedMongoBackend() {
    for (final String backend : new String[] {"MONGO_DB", "mongo_db"}) {
      final var error = assertThrows(ConfigException.class, () -> ResponsiveConfig.responsiveConfig(
          Map.of(ResponsiveConfig.STORAGE_BACKEND_TYPE_CONFIG, backend)));
      assertTrue(error.getMessage().contains(ResponsiveConfig.STORAGE_BACKEND_TYPE_CONFIG));
      assertTrue(error.getMessage().contains(backend));
    }
  }

  @Test
  public void shouldParseLegacyUsageReportingOptions() {
    final var config = ResponsiveConfig.responsiveConfig(Map.of(
        "responsive.license.server", "https://example.invalid",
        "responsive.origin.event.report.interval.ms", "1234"));
    assertEquals("https://example.invalid", config.getString("responsive.license.server"));
    assertEquals(1234L, config.getLong("responsive.origin.event.report.interval.ms"));
  }

  @Test
  public void shouldIgnoreLegacyBackendOptions() {
    final var config = ResponsiveConfig.responsiveConfig(Map.of(
        "responsive.mongo.connection.string", "not-a-mongo-uri",
        "responsive.mongo.collection.sharding.chunks", "not-an-integer",
        "responsive.rs3.port", "not-an-integer"));
    assertEquals("CASSANDRA", config.getString(ResponsiveConfig.STORAGE_BACKEND_TYPE_CONFIG));
    assertTrue(config.unused().contains("responsive.mongo.connection.string"));
    assertTrue(config.unused().contains("responsive.mongo.collection.sharding.chunks"));
    assertTrue(config.unused().contains("responsive.rs3.port"));
  }

  @Test
  public void shouldDefaultToCassandra() {
    final var config = ResponsiveConfig.responsiveConfig(Map.of());
    assertEquals("CASSANDRA", config.getString(ResponsiveConfig.STORAGE_BACKEND_TYPE_CONFIG));
  }
}
