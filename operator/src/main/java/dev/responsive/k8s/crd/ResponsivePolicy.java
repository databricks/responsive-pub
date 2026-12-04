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

import io.fabric8.kubernetes.api.model.Namespaced;
import io.fabric8.kubernetes.client.CustomResource;
import io.fabric8.kubernetes.model.annotation.Group;
import io.fabric8.kubernetes.model.annotation.Plural;
import io.fabric8.kubernetes.model.annotation.Singular;
import io.fabric8.kubernetes.model.annotation.Version;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

@Group("application.responsive.dev")
@Version("v1")
@Plural("responsivepolicies")
@Singular("responsivepolicy")
public class ResponsivePolicy extends CustomResource<ResponsivePolicySpec, ResponsivePolicyStatus>
    implements Namespaced {

  private static final long serialVersionUID = -5262281408693235064L;

  // Controller application ids that are not derived from the app name must be namespaced under
  // the policy's own namespace so a policy cannot claim another namespace's identity.
  private static final Pattern ID_SEGMENT = Pattern.compile("[A-Za-z0-9._-]+");

  private static final Set<String> RESERVED_SEGMENTS = Set.of(".", "..");

  /**
   * Validates the spec and that it is consistent with this resource's own (API-server assigned)
   * identity. The operator must only act on workloads in the policy's own namespace, and the
   * identity that it presents to the controller must not collide with another namespace's.
   *
   * @throws RuntimeException if the policy is invalid
   */
  public void validate() {
    Objects.requireNonNull(getSpec(), "spec");
    getSpec().validate();
    final var meta = Objects.requireNonNull(getMetadata(), "metadata");
    final String namespace = Objects.requireNonNull(meta.getNamespace(), "metadata.namespace");
    Objects.requireNonNull(meta.getName(), "metadata.name");

    if (!namespace.equals(getSpec().getApplicationNamespace())) {
      throw new IllegalArgumentException(String.format(
          "applicationNamespace %s must match the namespace of the policy (%s)",
          getSpec().getApplicationNamespace(), namespace));
    }
    validateApplicationId(namespace, getSpec().getApplicationId());
  }

  private static void validateApplicationId(final String namespace, final String applicationId) {
    final String[] parts = applicationId.split("/", -1);
    if (parts.length != 2
        || !parts[0].equals(namespace)
        || !ID_SEGMENT.matcher(parts[1]).matches()
        || RESERVED_SEGMENTS.contains(parts[1])) {
      throw new IllegalArgumentException(String.format(
          "applicationId %s must have the form %s/<name>", applicationId, namespace));
    }
  }
}
