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

package dev.responsive.k8s.operator.reconciler;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.responsive.k8s.crd.ResponsivePolicy;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * These checks must hold on a JVM with assertions disabled, so they throw instead of asserting.
 */
class ManagedApplicationTest {

  @Test
  public void shouldAcceptWorkloadLabeledForThisPolicy() {
    assertDoesNotThrow(() -> ManagedApplication.validateLabels(
        deployment("ns", labels("policy", "ns")), policy("ns", "policy")));
  }

  @Test
  public void shouldRejectWorkloadLabeledForAnotherPolicyName() {
    assertThrows(PolicyBindingException.class, () -> ManagedApplication.validateLabels(
        deployment("ns", labels("other", "ns")), policy("ns", "policy")));
  }

  @Test
  public void shouldRejectWorkloadLabeledForPolicyInAnotherNamespace() {
    assertThrows(PolicyBindingException.class, () -> ManagedApplication.validateLabels(
        deployment("ns", labels("policy", "other-ns")), policy("ns", "policy")));
  }

  @Test
  public void shouldRejectUnlabeledWorkload() {
    assertThrows(PolicyBindingException.class, () -> ManagedApplication.validateLabels(
        deployment("ns", Map.of()), policy("ns", "policy")));
  }

  @Test
  public void shouldRejectWorkloadWithNullLabels() {
    assertThrows(PolicyBindingException.class, () -> ManagedApplication.validateLabels(
        deployment("ns", null), policy("ns", "policy")));
  }

  @Test
  public void shouldRejectWorkloadInAnotherNamespace() {
    assertThrows(PolicyBindingException.class, () -> ManagedApplication.validateLabels(
        deployment("victim-ns", labels("policy", "ns")), policy("ns", "policy")));
  }

  @Test
  public void shouldAllowClaimingUnlabeledWorkload() {
    assertDoesNotThrow(() -> ManagedApplication.validateClaimable(
        deployment("ns", Map.of()), policy("ns", "policy")));
  }

  @Test
  public void shouldAllowClaimingWorkloadWithNullLabels() {
    assertDoesNotThrow(() -> ManagedApplication.validateClaimable(
        deployment("ns", null), policy("ns", "policy")));
  }

  @Test
  public void shouldNotAllowClaimingWorkloadOwnedByAnotherPolicy() {
    assertThrows(PolicyBindingException.class, () -> ManagedApplication.validateClaimable(
        deployment("ns", labels("other", "ns")), policy("ns", "policy")));
  }

  @Test
  public void shouldNotAllowClaimingWorkloadInAnotherNamespace() {
    assertThrows(PolicyBindingException.class, () -> ManagedApplication.validateClaimable(
        deployment("victim-ns", Map.of()), policy("ns", "policy")));
  }

  private static Map<String, String> labels(final String policyName, final String policyNs) {
    return Map.of(
        ResponsivePolicyReconciler.NAME_LABEL, policyName,
        ResponsivePolicyReconciler.NAMESPACE_LABEL, policyNs
    );
  }

  private static Deployment deployment(final String namespace, final Map<String, String> labels) {
    final var deployment = new Deployment();
    deployment.setMetadata(new ObjectMeta());
    deployment.getMetadata().setName("app");
    deployment.getMetadata().setNamespace(namespace);
    deployment.getMetadata().setLabels(labels);
    return deployment;
  }

  private static ResponsivePolicy policy(final String namespace, final String name) {
    final var policy = new ResponsivePolicy();
    policy.setMetadata(new ObjectMeta());
    policy.getMetadata().setNamespace(namespace);
    policy.getMetadata().setName(name);
    return policy;
  }
}
