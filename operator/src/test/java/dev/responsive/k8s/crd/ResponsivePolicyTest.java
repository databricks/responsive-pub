/*
 * Copyright 2024 Responsive Computing, Inc.
 *
 * This source code is licensed under the Responsive Business Source License Agreement v1.0
 * available at:
 *
 * https://www.responsive.dev/legal/responsive-bsl-10
 *
 * This software requires a valid Commercial License Key for production use. Trial and commercial
 * licenses can be obtained at https://www.responsive.dev
 */

package dev.responsive.k8s.crd;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.responsive.k8s.crd.ResponsivePolicySpec.PolicyType;
import dev.responsive.k8s.crd.kafkastreams.DemoPolicySpec;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import responsive.controller.v1.controller.proto.ControllerOuterClass.PolicyStatus;

class ResponsivePolicyTest {

  @Test
  public void shouldAcceptPolicyTargetingOwnNamespaceWithDefaultId() {
    assertDoesNotThrow(policy("tenant-a", "my-policy", spec("tenant-a", "app", null))::validate);
  }

  @Test
  public void shouldAcceptApplicationIdNamespacedUnderOwnNamespace() {
    assertDoesNotThrow(
        policy("tenant-a", "my-policy", spec("tenant-a", "app", "tenant-a/custom"))::validate);
  }

  @Test
  public void shouldRejectPolicyTargetingOtherNamespace() {
    // given:
    final var policy = policy("tenant-a", "my-policy", spec("victim-prod", "app", null));

    // when/then:
    assertThrows(IllegalArgumentException.class, policy::validate);
  }

  @Test
  public void shouldRejectApplicationIdOfOtherNamespace() {
    // given:
    final var policy = policy("tenant-a", "p", spec("tenant-a", "app", "victim-ns/victim-app"));

    // when/then:
    assertThrows(IllegalArgumentException.class, policy::validate);
  }

  @Test
  public void shouldRejectApplicationIdWithoutNamespace() {
    // given:
    final var policy = policy("tenant-a", "p", spec("tenant-a", "app", "victim-app"));

    // when/then:
    assertThrows(IllegalArgumentException.class, policy::validate);
  }

  @Test
  public void shouldRejectApplicationIdWithExtraSegments() {
    // given:
    final var policy = policy("tenant-a", "p", spec("tenant-a", "app", "tenant-a/a/b"));

    // when/then:
    assertThrows(IllegalArgumentException.class, policy::validate);
  }

  @Test
  public void shouldRejectApplicationIdWithEmptyName() {
    // given:
    final var policy = policy("tenant-a", "p", spec("tenant-a", "app", "tenant-a/"));

    // when/then:
    assertThrows(IllegalArgumentException.class, policy::validate);
  }

  @Test
  public void shouldRejectApplicationIdWithDotSegment() {
    // given:
    final var policy = policy("tenant-a", "p", spec("tenant-a", "app", "tenant-a/.."));

    // when/then:
    assertThrows(IllegalArgumentException.class, policy::validate);
  }

  @Test
  public void shouldRejectPolicyWithoutNamespace() {
    // given:
    final var policy = policy(null, "p", spec("tenant-a", "app", null));

    // when/then:
    assertThrows(NullPointerException.class, policy::validate);
  }

  private static ResponsivePolicy policy(
      final String namespace,
      final String name,
      final ResponsivePolicySpec spec
  ) {
    final var policy = new ResponsivePolicy();
    policy.setMetadata(new ObjectMeta());
    policy.getMetadata().setNamespace(namespace);
    policy.getMetadata().setName(name);
    policy.setSpec(spec);
    return policy;
  }

  private static ResponsivePolicySpec spec(
      final String appNamespace,
      final String appName,
      final String appId
  ) {
    return new ResponsivePolicySpec(
        appNamespace,
        appName,
        appId,
        PolicyStatus.POLICY_STATUS_MANAGED,
        PolicyType.DEMO,
        Optional.of(new DemoPolicySpec(10, 1, 1, Optional.empty(), Optional.empty())),
        Optional.empty()
    );
  }
}
