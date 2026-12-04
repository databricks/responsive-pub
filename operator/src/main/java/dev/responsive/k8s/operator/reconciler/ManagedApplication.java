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

import dev.responsive.k8s.crd.ResponsivePolicy;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.LabelSelector;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.StatefulSet;
import io.fabric8.kubernetes.client.ResourceNotFoundException;
import io.fabric8.kubernetes.client.dsl.AppsAPIGroupDSL;
import io.fabric8.kubernetes.client.dsl.PodResource;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import java.util.Map;
import java.util.Optional;

public abstract class ManagedApplication {
  public abstract int getReplicas();

  public abstract void setReplicas(final Integer targetReplicas,
                                   final Context<ResponsivePolicy> context);

  public abstract void restartPod(final String podId, final Context<ResponsivePolicy> context);

  public abstract String appType();

  public abstract String getResourceVersion();

  public abstract void maybeAddResponsiveLabel(Context<ResponsivePolicy> ctx,
                                               ResponsivePolicy policy);

  PodResource findPod(
      final String podId,
      final Context<ResponsivePolicy> context,
      final String namespace,
      final LabelSelector podSelector
  ) {
    final Optional<PodResource> pod = context.getClient().pods()
        .inNamespace(namespace)
        .withLabelSelector(podSelector)
        .resources()
        .filter(pr -> pr.get().getMetadata().getName().equals(podId))
        .findFirst();
    if (pod.isPresent()) {
      return pod.get();
    } else {
      throw new ResourceNotFoundException(
          String.format("pod with id %s not found in deployment", podId));
    }
  }

  public static ManagedApplication build(Context<ResponsivePolicy> ctx,
                                         ResponsivePolicy policy) {
    if (ctx.getSecondaryResource(Deployment.class).isPresent()) {
      final Deployment deployment = ctx.getSecondaryResource(Deployment.class).get();
      validateLabels(deployment, policy);
      return new ManagedDeployment(deployment, policy.getSpec().getApplicationName(),
          policy.getMetadata().getNamespace());
    } else if (ctx.getSecondaryResource(StatefulSet.class).isPresent()) {
      final StatefulSet statefulSet = ctx.getSecondaryResource(StatefulSet.class).get();
      validateLabels(statefulSet, policy);
      return new ManagedStatefulSet(statefulSet, policy.getSpec().getApplicationName(),
          policy.getMetadata().getNamespace());
    } else {
      // The framework has no associated deployment or StatefulSet yet, which means there is no
      // deployment or StatefulSet with the required label. Label the app here.
      // TODO(rohan): double-check this understanding
      final ManagedApplication managedApplication =  buildFromContext(ctx, policy);
      managedApplication.maybeAddResponsiveLabel(ctx, policy);
      return managedApplication;
    }
  }

  /**
   * Checks that the workload is in the policy's namespace and has not been claimed by another
   * policy. This runs unconditionally (not as an assertion) because the operator is the only
   * writer of the policy labels: the first policy to claim a workload owns it.
   */
  static void validateLabels(final HasMetadata app, final ResponsivePolicy policy) {
    final String policyNamespace = policy.getMetadata().getNamespace();
    final String policyName = policy.getMetadata().getName();
    if (!policyNamespace.equals(app.getMetadata().getNamespace())) {
      throw new PolicyBindingException(String.format(
          "%s %s/%s is not in the namespace of policy %s/%s",
          app.getKind(), app.getMetadata().getNamespace(), app.getMetadata().getName(),
          policyNamespace, policyName));
    }
    final Map<String, String> labels = app.getMetadata().getLabels() == null
        ? Map.of()
        : app.getMetadata().getLabels();
    final String ownerName = labels.get(ResponsivePolicyReconciler.NAME_LABEL);
    final String ownerNamespace = labels.get(ResponsivePolicyReconciler.NAMESPACE_LABEL);
    if (!policyName.equals(ownerName) || !policyNamespace.equals(ownerNamespace)) {
      throw new PolicyBindingException(String.format(
          "%s %s/%s is managed by policy %s/%s, not by policy %s/%s",
          app.getKind(), app.getMetadata().getNamespace(), app.getMetadata().getName(),
          ownerNamespace, ownerName, policyNamespace, policyName));
    }
  }

  /**
   * Checks that the policy may claim (label) the workload: any policy label that is already
   * present must name this policy, because a labeled workload belongs to the policy that
   * labeled it.
   */
  static void validateClaimable(final HasMetadata app, final ResponsivePolicy policy) {
    final String policyNamespace = policy.getMetadata().getNamespace();
    final String policyName = policy.getMetadata().getName();
    final Map<String, String> labels = app.getMetadata().getLabels() == null
        ? Map.of()
        : app.getMetadata().getLabels();
    final String ownerName = labels.get(ResponsivePolicyReconciler.NAME_LABEL);
    final String ownerNamespace = labels.get(ResponsivePolicyReconciler.NAMESPACE_LABEL);
    if (!policyNamespace.equals(app.getMetadata().getNamespace())
        || (ownerName != null && !ownerName.equals(policyName))
        || (ownerNamespace != null && !ownerNamespace.equals(policyNamespace))) {
      validateLabels(app, policy);
    }
  }

  private static ManagedApplication buildFromContext(Context<ResponsivePolicy> ctx,
                                                    ResponsivePolicy policy) {

    final var appClient =  ctx.getClient().apps();
    // only ever act on workloads in the policy's own namespace
    final var namespace = policy.getMetadata().getNamespace();
    final var appName = policy.getSpec().getApplicationName();

    if (!(isDeployment(appClient, namespace, appName)
        || isStatefulSet(appClient, namespace, appName))) {
      throw new RuntimeException(String.format("No deployment or StatefulSet %s/%s found",
          namespace, appName));
    }

    if (isDeployment(appClient, namespace, appName)) {
      final Deployment deployment = appClient.deployments()
          .inNamespace(namespace)
          .withName(appName)
          .get();
      validateClaimable(deployment, policy);
      return new ManagedDeployment(deployment, appName, namespace);
    }

    final StatefulSet statefulSet = appClient.statefulSets()
        .inNamespace(namespace)
        .withName(appName)
        .get();
    validateClaimable(statefulSet, policy);

    return new ManagedStatefulSet(statefulSet, appName, namespace);
  }


  private static boolean isDeployment(AppsAPIGroupDSL appClient, String namespace, String appName) {
    return appClient.deployments()
        .inNamespace(namespace)
        .list()
        .getItems()
        .stream()
        .anyMatch((deployment) -> deployment.getMetadata().getName().equals(appName));
  }

  private static boolean isStatefulSet(AppsAPIGroupDSL appClient, String namespace,
                                       String appName) {
    return appClient.statefulSets()
        .inNamespace(namespace)
        .list()
        .getItems()
        .stream()
        .anyMatch((statefulSet) -> statefulSet.getMetadata().getName().equals(appName));
  }
}
