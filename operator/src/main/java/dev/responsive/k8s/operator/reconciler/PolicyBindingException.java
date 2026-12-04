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

/**
 * Thrown when a policy is not allowed to manage the workload it points at. This is a permanent
 * condition for the current state of the cluster, so it is reported in the policy's status
 * instead of being retried.
 */
public class PolicyBindingException extends RuntimeException {

  private static final long serialVersionUID = 1L;

  public PolicyBindingException(final String message) {
    super(message);
  }
}
