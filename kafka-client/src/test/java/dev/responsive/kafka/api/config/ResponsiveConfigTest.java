package dev.responsive.kafka.api.config;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
  public void shouldDefaultToCassandra() {
    final var config = ResponsiveConfig.responsiveConfig(Map.of());
    assertEquals("CASSANDRA", config.getString(ResponsiveConfig.STORAGE_BACKEND_TYPE_CONFIG));
  }
}
