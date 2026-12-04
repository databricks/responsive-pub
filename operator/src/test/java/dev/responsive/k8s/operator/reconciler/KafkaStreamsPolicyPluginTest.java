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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import dev.responsive.controller.client.ControllerClient;
import dev.responsive.k8s.controller.ControllerProtoFactories;
import dev.responsive.k8s.crd.ResponsivePolicy;
import dev.responsive.k8s.crd.ResponsivePolicySpec;
import dev.responsive.k8s.crd.kafkastreams.DemoPolicySpec;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentList;
import io.fabric8.kubernetes.api.model.apps.DeploymentSpec;
import io.fabric8.kubernetes.api.model.apps.StatefulSet;
import io.fabric8.kubernetes.api.model.apps.StatefulSetList;
import io.fabric8.kubernetes.api.model.apps.StatefulSetSpec;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.dsl.AppsAPIGroupDSL;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.NonNamespaceOperation;
import io.fabric8.kubernetes.client.dsl.PodResource;
import io.fabric8.kubernetes.client.dsl.RollableScalableResource;
import io.javaoperatorsdk.operator.api.config.ConfigurationService;
import io.javaoperatorsdk.operator.api.config.ControllerConfiguration;
import io.javaoperatorsdk.operator.api.reconciler.Context;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.EventSource;
import io.javaoperatorsdk.operator.processing.event.source.informer.InformerEventSource;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.hamcrest.MatcherAssert;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import responsive.controller.v1.controller.proto.ControllerOuterClass;
import responsive.controller.v1.controller.proto.ControllerOuterClass.Action.RestartPod;
import responsive.controller.v1.controller.proto.ControllerOuterClass.Action.ScaleApplication;
import responsive.controller.v1.controller.proto.ControllerOuterClass.ActionStatus.Status;
import responsive.controller.v1.controller.proto.ControllerOuterClass.PolicyStatus;
import responsive.controller.v1.controller.proto.ControllerOuterClass.UpdateActionStatusRequest;

@ExtendWith(MockitoExtension.class)
class KafkaStreamsPolicyPluginTest {
  private static final String SCALING_ACTION_ID = "scaling-action-id";
  private static final String RESTART_POD_ACTION_ID = "restart-pod-action-id";
  private static final int SCALING_ACTION_REPLICAS = 5;
  private static final int BASE_REPLICAS = 3;

  @Mock
  private EventSourceContext<ResponsivePolicy> esCtx;
  @Mock
  private Context<ResponsivePolicy> ctx;
  @Mock
  private ControllerConfiguration<ResponsivePolicy> controllerConfig;
  @Mock
  private KubernetesClient client;
  @Mock
  private AppsAPIGroupDSL appsClient;
  @Mock
  private MixedOperation<Pod, PodList, PodResource> podsClient;
  @Mock
  private NonNamespaceOperation<Pod, PodList, PodResource> nsPodClient;
  @Mock
  private MixedOperation<Deployment, DeploymentList, RollableScalableResource<Deployment>>
      deploymentsClient;
  @Mock
  private NonNamespaceOperation<Deployment, DeploymentList, RollableScalableResource<Deployment>>
      nsDeploymentsClient;
  @Mock
  private RollableScalableResource<Deployment> rsDeployment;
  @Captor
  private ArgumentCaptor<UnaryOperator<Deployment>> deploymentEdit;
  @Captor
  private ArgumentCaptor<UpdateActionStatusRequest> updateActionStatusCaptor;
  @Mock
  private MixedOperation<StatefulSet, StatefulSetList, RollableScalableResource<StatefulSet>>
      statefulSetClient;
  @Mock
  private NonNamespaceOperation<StatefulSet, StatefulSetList, RollableScalableResource<StatefulSet>>
      nsStatefulSetClient;
  @Mock
  private RollableScalableResource<StatefulSet> rsStatefulSet;
  @Captor
  private ArgumentCaptor<UnaryOperator<StatefulSet>> statefulSetEdit;
  @Captor
  private ArgumentCaptor<ControllerOuterClass.CurrentStateRequest> currentStateRequestCaptor;
  @Mock
  private ControllerClient controllerClient;
  @Mock
  private ConfigurationService configService;
  private final PodResource pod1 = mockPodResource("p1");
  private final PodResource pod2 = mockPodResource("p2");

  private final KafkaStreamsPolicyPlugin
      plugin = new KafkaStreamsPolicyPlugin("testenv");
  private final Deployment deployment = new Deployment();
  private final StatefulSet statefulSet = new StatefulSet();
  private final ResponsivePolicy policy = new ResponsivePolicy();
  private final ControllerOuterClass.ApplicationState targetState =
      ControllerOuterClass.ApplicationState.newBuilder()
          .setKafkaStreamsState(ControllerOuterClass.KafkaStreamsApplicationState.newBuilder()
              .setReplicas(SCALING_ACTION_REPLICAS)
              .build())
          .build();
  private dev.responsive.k8s.operator.reconciler.ResponsiveContext responsiveCtx;

  @BeforeEach
  public void setup() {
    initDeployment(
        deployment,
        "baz",
        "biz",
        "v1",
        BASE_REPLICAS,
        ImmutableMap.of(
            dev.responsive.k8s.operator.reconciler.ResponsivePolicyReconciler.NAME_LABEL, "bar",
            dev.responsive.k8s.operator.reconciler.ResponsivePolicyReconciler.NAMESPACE_LABEL, "biz"
        )
    );

    initStatefulSet(
        statefulSet,
        "baz",
        "biz",
        "v1",
        BASE_REPLICAS,
        ImmutableMap.of(
            dev.responsive.k8s.operator.reconciler.ResponsivePolicyReconciler.NAME_LABEL, "bar",
            dev.responsive.k8s.operator.reconciler.ResponsivePolicyReconciler.NAMESPACE_LABEL, "biz"
        )
    );

    policy.setMetadata(new ObjectMeta());
    policy.getMetadata().setNamespace("biz");
    policy.getMetadata().setName("bar");
    policy.setSpec(
        new ResponsivePolicySpec(
            "biz",
            "baz",
            "biz/bop",
            PolicyStatus.POLICY_STATUS_MANAGED,
            ResponsivePolicySpec.PolicyType.DEMO,
            Optional.of(new DemoPolicySpec(123, 1, 1, Optional.empty(), Optional.empty())),
            Optional.empty()
        )
    );

    responsiveCtx = new dev.responsive.k8s.operator.reconciler.ResponsiveContext(controllerClient);

    lenient().when(esCtx.getControllerConfiguration()).thenReturn(controllerConfig);
    lenient().when(controllerConfig.getEffectiveNamespaces())
        .thenReturn(ImmutableSet.of("responsive"));
    lenient().when(esCtx.getClient()).thenReturn(client);

    lenient().when(ctx.getClient()).thenReturn(client);
    lenient().when(client.apps()).thenReturn(appsClient);
    lenient().when(client.pods()).thenReturn(podsClient);
    lenient().when(ctx.getSecondaryResource(
            ActionsWithTimestamp.class))
        .thenReturn(Optional.of(new ActionsWithTimestamp()));
    lenient().when(controllerConfig.getConfigurationService()).thenReturn(configService);
    lenient().when(configService.parseResourceVersionsForEventFilteringAndCaching())
        .thenReturn(false);
  }



  @Test
  public void shouldAddDeploymentEventSource() {
    // when:
    final var sources = plugin.prepareEventSources(esCtx, responsiveCtx);

    // then:
    final Optional<InformerEventSource<Deployment, ResponsivePolicy>> src
        = maybePullSrc(sources, Deployment.class);
    assertThat(src.isPresent(), is(true));
  }

  @Test
  public void shouldSetSecondaryMapperForDeploymentEventSource() {
    // when:
    final var sources = plugin.prepareEventSources(esCtx, responsiveCtx);

    // then:
    final Optional<InformerEventSource<Deployment, ResponsivePolicy>> src
        = maybePullSrc(sources, Deployment.class);
    assert src.isPresent();
    final var s2pMapper = src.get().configuration()
        .getSecondaryToPrimaryMapper();
    final var ids = s2pMapper.toPrimaryResourceIDs(deployment);
    assertThat(ids, contains(new ResourceID("bar", "biz")));
  }

  @Test
  public void shouldSetPrimaryToSecondaryMapperForDeploymentEventSource() {
    // when:
    final var sources = plugin.prepareEventSources(esCtx, responsiveCtx);

    // then:
    final Optional<InformerEventSource<Deployment, ResponsivePolicy>> src
        = maybePullSrc(sources, Deployment.class);
    assert src.isPresent();
    final var s2pMapper = src.get().configuration()
        .getPrimaryToSecondaryMapper();
    final var ids = s2pMapper.toSecondaryResourceIDs(policy);
    assertThat(ids, contains(new ResourceID("baz", "biz")));
  }

  @Test
  public void shouldPatchDeploymentWithReferenceToPolicy() {
    // given:
    setupForDeployment();
    when(ctx.getSecondaryResource(Deployment.class)).thenReturn(Optional.empty());
    final var deployment = createDeployment("baz", "biz",
        "v1", 5, Collections.emptyMap());
    setupDeploymentToBeReturned(deployment);

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(rsDeployment).edit(deploymentEdit.capture());
    final var edit = deploymentEdit.getValue();
    final var blank = createDeployment(
        "baz", "biz", "v1", 3, Collections.emptyMap()
    );
    edit.apply(blank);
    assertThat(blank.getMetadata().getLabels().get(
            dev.responsive.k8s.operator.reconciler.ResponsivePolicyReconciler.NAMESPACE_LABEL),
        is("biz"));
    assertThat(blank.getMetadata().getLabels().get(
            dev.responsive.k8s.operator.reconciler.ResponsivePolicyReconciler.NAME_LABEL),
        is("bar"));
  }

  @Test
  public void shouldNotCloseAppClientOnDeploymentLabelSet() {
    // given:
    setupForDeployment();
    when(ctx.getSecondaryResource(Deployment.class)).thenReturn(Optional.empty());
    final var deployment = createDeployment("baz", "biz",
        "v1", 5, Collections.emptyMap());
    setupDeploymentToBeReturned(deployment);

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(appsClient, times(0)).close();
  }

  @Test
  public void shouldReportCurrentState() {
    // when:
    setupForDeployment();
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(controllerClient).currentState(currentStateRequestCaptor.capture());
    final var currentStateRequest = currentStateRequestCaptor.getValue();
    MatcherAssert.assertThat(
        currentStateRequest,
        equalTo(ControllerProtoFactories.currentStateRequest(
                "testenv",
                policy,
                ControllerOuterClass.ApplicationState.newBuilder()
                    .setKafkaStreamsState(
                        ControllerOuterClass.KafkaStreamsApplicationState.newBuilder()
                            .setReplicas(BASE_REPLICAS)
                            .build())
                    .build()
            )
        )
    );
  }

  @Test
  public void shouldPatchDeploymentIfReplicasChangedInAction() {
    // given:
    givenScalingAction();

    // when:
    setupForDeployment();
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(rsDeployment).edit(deploymentEdit.capture());
    final var edit = deploymentEdit.getValue();
    final var blank = createDeployment("biz", "baz",
        "v1", BASE_REPLICAS, Collections.emptyMap());
    edit.apply(blank);
    assertThat(blank.getSpec().getReplicas(), is(SCALING_ACTION_REPLICAS));
  }

  @Test
  public void shouldNotifyControllerAboutScalingAction() {
    // given:
    givenScalingAction();

    // when:
    setupForDeployment();
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(controllerClient).updateActionStatus(updateActionStatusCaptor.capture());
    final var updateActionStatus = updateActionStatusCaptor.getValue();
    assertThat(updateActionStatus.getActionId(), is(SCALING_ACTION_ID));
    assertThat(updateActionStatus.getStatus().getStatus(), is(Status.COMPLETED));
  }

  @Test
  public void shouldNotifyControllerAboutNoopScalingAction() {
    // given:
    givenScalingAction(BASE_REPLICAS);

    // when:
    setupForDeployment();
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(controllerClient).updateActionStatus(updateActionStatusCaptor.capture());
    final var updateActionStatus = updateActionStatusCaptor.getValue();
    assertThat(updateActionStatus.getActionId(), is(SCALING_ACTION_ID));
    assertThat(updateActionStatus.getStatus().getStatus(), is(Status.COMPLETED));
  }

  @Test
  public void shouldPatchDeploymentIfReplicasChangedInTargetState() {
    // given:
    givenTargetState(targetState);

    // when:
    setupForDeployment();
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(rsDeployment).edit(deploymentEdit.capture());
    final var edit = deploymentEdit.getValue();
    final var blank = createDeployment("biz", "baz",
        "v1", BASE_REPLICAS, Collections.emptyMap());
    edit.apply(blank);
    assertThat(blank.getSpec().getReplicas(), is(SCALING_ACTION_REPLICAS));
  }

  @Test
  public void shouldNotCloseAppClientWhenPatchDeploymentReplicas() {
    // given:
    givenScalingAction();

    // when:
    setupForDeployment();
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(appsClient, times(0)).close();
  }

  @Test
  public void shouldNotPatchDeploymentIfReplicasNotChanged() {
    // given:
    setupForDeployment();
    givenScalingAction();
    deployment.getSpec().setReplicas(SCALING_ACTION_REPLICAS);

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verifyNoInteractions(rsDeployment);
  }

  @Test
  public void shouldNotPatchDeploymentIfNoTargetStateSpecified() {
    // given:
    setupForDeployment();

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verifyNoInteractions(rsDeployment);
  }

  @Test
  public void shouldDeletePodIfActionIsRestartPod() {
    // given:
    setupForDeployment();
    givenRestartPod("p1");

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(pod1).delete();
    verify(controllerClient).updateActionStatus(updateActionStatusCaptor.capture());
    final var updateActionStatus = updateActionStatusCaptor.getValue();
    assertThat(updateActionStatus.getActionId(), is(RESTART_POD_ACTION_ID));
    assertThat(updateActionStatus.getStatus().getStatus(), is(Status.COMPLETED));
  }

  @Test
  public void shouldUpdateControllerWithErrorOnNoPodFound() {
    // given:
    setupForDeployment();
    givenRestartPod("p10");

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(controllerClient).updateActionStatus(updateActionStatusCaptor.capture());
    final var updateActionStatus = updateActionStatusCaptor.getValue();
    assertThat(updateActionStatus.getActionId(), is(RESTART_POD_ACTION_ID));
    assertThat(updateActionStatus.getStatus().getStatus(), is(Status.FAILED));
  }

  @Test
  public void shouldAddStatefulSetSource() {
    // when:
    final var sources = plugin.prepareEventSources(esCtx, responsiveCtx);

    // then:
    final Optional<InformerEventSource<StatefulSet, ResponsivePolicy>> src
        = maybePullSrc(sources, StatefulSet.class);
    assertThat(src.isPresent(), is(true));
  }

  @Test
  public void shouldSetSecondaryMapperForStatefulSetEventSource() {
    // when:
    final var sources = plugin.prepareEventSources(esCtx, responsiveCtx);

    // then:
    final Optional<InformerEventSource<StatefulSet, ResponsivePolicy>> src
        = maybePullSrc(sources, StatefulSet.class);
    assert src.isPresent();
    final var s2pMapper = src.get().configuration()
        .getSecondaryToPrimaryMapper();
    final var ids = s2pMapper.toPrimaryResourceIDs(statefulSet);
    assertThat(ids, contains(new ResourceID("bar", "biz")));
  }

  @Test
  public void shouldSetPrimaryToSecondaryMapperForStatefulSetEventSource() {
    // when:
    final var sources = plugin.prepareEventSources(esCtx, responsiveCtx);

    // then:
    final Optional<InformerEventSource<StatefulSet, ResponsivePolicy>> src
        = maybePullSrc(sources, StatefulSet.class);
    assert src.isPresent();
    final var s2pMapper = src.get().configuration()
        .getPrimaryToSecondaryMapper();
    final var ids = s2pMapper.toSecondaryResourceIDs(policy);
    assertThat(ids, contains(new ResourceID("baz", "biz")));
  }

  @Test
  public void shouldPatchStatefulSetWithReferenceToPolicy() {
    // given:
    setupForStatefulSet();
    when(ctx.getSecondaryResource(StatefulSet.class)).thenReturn(Optional.empty());
    final var statefulSet = createStatefulSet("baz", "biz", "v1",
        5, Collections.emptyMap());
    setupStatefulSetToBeReturned(statefulSet);

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(rsStatefulSet).edit(statefulSetEdit.capture());
    final var edit = statefulSetEdit.getValue();
    final var blank = createStatefulSet(
        "baz", "biz", "v1", 3, Collections.emptyMap()
    );
    edit.apply(blank);
    assertThat(blank.getMetadata().getLabels().get(
            dev.responsive.k8s.operator.reconciler.ResponsivePolicyReconciler.NAMESPACE_LABEL),
        is("biz"));
    assertThat(blank.getMetadata().getLabels().get(
            dev.responsive.k8s.operator.reconciler.ResponsivePolicyReconciler.NAME_LABEL),
        is("bar"));
  }

  @Test
  public void shouldNotCloseAppClientWhenSettingStatefulSetLabels() {
    // given:
    setupForStatefulSet();
    when(ctx.getSecondaryResource(StatefulSet.class)).thenReturn(Optional.empty());
    final var statefulSet = createStatefulSet("baz", "biz", "v1",
        5, Collections.emptyMap());
    setupStatefulSetToBeReturned(statefulSet);

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(appsClient, times(0)).close();
  }

  @Test
  public void shouldPatchStatefulSetIfReplicasChanged() {
    // given:
    givenScalingAction();

    // when:
    setupForStatefulSet();
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(rsStatefulSet).edit(statefulSetEdit.capture());
    final var edit = statefulSetEdit.getValue();
    final var blank = createStatefulSet("biz", "baz", "v1",
        BASE_REPLICAS, Collections.emptyMap());
    edit.apply(blank);
    assertThat(blank.getSpec().getReplicas(), is(SCALING_ACTION_REPLICAS));
  }

  @Test
  public void shouldNotCloseAppClientWhenPatchingStatefulSetReplicas() {
    // given:
    givenScalingAction();

    // when:
    setupForStatefulSet();
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(appsClient, times(0)).close();
  }

  @Test
  public void shouldNotPatchStatefulSetIfReplicasNotChanged() {
    // given:
    setupForStatefulSet();
    givenScalingAction();
    statefulSet.getSpec().setReplicas(SCALING_ACTION_REPLICAS);

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verifyNoInteractions(rsStatefulSet);
  }

  @Test
  public void shouldNotPatchStatefulSetIfNoTargetStateSpecified() {
    // given:
    setupForStatefulSet();

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verifyNoInteractions(rsStatefulSet);
  }

  @Test
  public void shouldNotScaleToZeroOnEmptyTargetState() {
    // given:
    setupForDeployment();
    givenTargetState(ControllerOuterClass.ApplicationState.getDefaultInstance());

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verifyNoInteractions(rsDeployment);
  }

  @Test
  public void shouldNotScaleBelowMinReplicasFromTargetState() {
    // given:
    setupForDeployment();
    policy.setSpec(specWithBounds(4, 10));
    givenTargetState(targetStateWithReplicas(0));

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verifyNoInteractions(rsDeployment);
  }

  @Test
  public void shouldNotScaleAboveMaxReplicasFromTargetState() {
    // given:
    setupForDeployment();
    policy.setSpec(specWithBounds(1, 4));
    givenTargetState(targetStateWithReplicas(5));

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verifyNoInteractions(rsDeployment);
  }

  @Test
  public void shouldRejectScaleActionOutsideOfBounds() {
    // given:
    setupForDeployment();
    policy.setSpec(specWithBounds(1, 4));
    givenScalingAction(5);

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verifyNoInteractions(rsDeployment);
    verify(controllerClient).updateActionStatus(updateActionStatusCaptor.capture());
    assertThat(updateActionStatusCaptor.getValue().getActionId(), is(SCALING_ACTION_ID));
    assertThat(updateActionStatusCaptor.getValue().getStatus().getStatus(), is(Status.FAILED));
  }

  @Test
  public void shouldRejectScaleActionWithReplicasAboveSignedRange() {
    // given:
    setupForDeployment();
    policy.setSpec(specWithBounds(0, Integer.MAX_VALUE));
    // the proto field is a uint32, so this reads back as a negative int
    givenScalingAction(-1);

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verifyNoInteractions(rsDeployment);
    verify(controllerClient).updateActionStatus(updateActionStatusCaptor.capture());
    assertThat(updateActionStatusCaptor.getValue().getStatus().getStatus(), is(Status.FAILED));
  }

  @Test
  public void shouldThrowIfDeploymentIsOwnedByAnotherPolicy() {
    // given:
    setupForDeployment();
    deployment.getMetadata().setLabels(ImmutableMap.of(
        ResponsivePolicyReconciler.NAME_LABEL, "someone-else",
        ResponsivePolicyReconciler.NAMESPACE_LABEL, "biz"
    ));

    // when/then:
    assertThrows(PolicyBindingException.class,
        () -> plugin.reconcile(policy, ctx, responsiveCtx));
    verifyNoInteractions(rsDeployment);
  }

  @Test
  public void shouldFailBindingValidationIfDeploymentIsOwnedByAnotherPolicy() {
    // given:
    setupForDeployment();
    deployment.getMetadata().setLabels(ImmutableMap.of(
        ResponsivePolicyReconciler.NAME_LABEL, "someone-else",
        ResponsivePolicyReconciler.NAMESPACE_LABEL, "biz"
    ));

    // when/then:
    assertThrows(PolicyBindingException.class, () -> plugin.validateBinding(policy, ctx));
    verifyNoInteractions(controllerClient);
  }

  @Test
  public void shouldPassBindingValidationIfDeploymentIsOwnedByThisPolicy() {
    // given:
    setupForDeployment();

    // when/then:
    plugin.validateBinding(policy, ctx);
  }

  @Test
  public void shouldLabelDeploymentThatHasNoLabelsAtAll() {
    // given:
    setupForDeployment();
    when(ctx.getSecondaryResource(Deployment.class)).thenReturn(Optional.empty());
    final var unlabeled = createDeployment("baz", "biz", "v1", 5, null);
    setupDeploymentToBeReturned(unlabeled);

    // when:
    plugin.reconcile(policy, ctx, responsiveCtx);

    // then:
    verify(rsDeployment).edit(deploymentEdit.capture());
    final var blank = createDeployment("baz", "biz", "v1", 3, null);
    deploymentEdit.getValue().apply(blank);
    assertThat(blank.getMetadata().getLabels().get(ResponsivePolicyReconciler.NAME_LABEL),
        is("bar"));
  }

  @Test
  public void shouldNotRelabelDeploymentClaimedByAnotherPolicyDuringEdit() {
    // given:
    setupForDeployment();
    when(ctx.getSecondaryResource(Deployment.class)).thenReturn(Optional.empty());
    setupDeploymentToBeReturned(createDeployment("baz", "biz", "v1", 5, Collections.emptyMap()));
    plugin.reconcile(policy, ctx, responsiveCtx);
    verify(rsDeployment).edit(deploymentEdit.capture());

    // when: the live object was claimed by someone else before the edit was applied
    final var claimed = createDeployment("baz", "biz", "v1", 3, ImmutableMap.of(
        ResponsivePolicyReconciler.NAME_LABEL, "someone-else",
        ResponsivePolicyReconciler.NAMESPACE_LABEL, "biz"
    ));

    // then:
    assertThrows(PolicyBindingException.class, () -> deploymentEdit.getValue().apply(claimed));
  }

  @Test
  public void shouldThrowIfStatefulSetIsOwnedByAnotherPolicy() {
    // given:
    setupForStatefulSet();
    statefulSet.getMetadata().setLabels(ImmutableMap.of(
        ResponsivePolicyReconciler.NAME_LABEL, "bar",
        ResponsivePolicyReconciler.NAMESPACE_LABEL, "other-namespace"
    ));

    // when/then:
    assertThrows(PolicyBindingException.class,
        () -> plugin.reconcile(policy, ctx, responsiveCtx));
    verifyNoInteractions(rsStatefulSet);
  }

  @Test
  public void shouldThrowIfUnlabeledDeploymentToClaimIsLabeledForAnotherPolicy() {
    // given:
    setupForDeployment();
    when(ctx.getSecondaryResource(Deployment.class)).thenReturn(Optional.empty());
    final var stale = createDeployment("baz", "biz", "v1", 5, ImmutableMap.of(
        ResponsivePolicyReconciler.NAME_LABEL, "someone-else",
        ResponsivePolicyReconciler.NAMESPACE_LABEL, "biz"
    ));
    setupDeploymentToBeReturned(stale);

    // when/then:
    assertThrows(PolicyBindingException.class,
        () -> plugin.reconcile(policy, ctx, responsiveCtx));
    verify(rsDeployment, never()).edit(deploymentEdit.capture());
  }

  @Test
  public void shouldIgnoreWorkloadsLabeledForPolicyInAnotherNamespace() {
    // given:
    final var sources = plugin.prepareEventSources(esCtx, responsiveCtx);
    final var src = maybePullSrc(sources, Deployment.class).get();
    final var other = createDeployment("baz", "other-ns", "v1", 3, ImmutableMap.of(
        ResponsivePolicyReconciler.NAME_LABEL, "bar",
        ResponsivePolicyReconciler.NAMESPACE_LABEL, "biz"
    ));

    // when:
    final var ids = src.configuration().getSecondaryToPrimaryMapper().toPrimaryResourceIDs(other);

    // then:
    assertThat(ids.isEmpty(), is(true));
  }

  @Test
  public void shouldLookUpWorkloadsInPolicyNamespaceOnly() {
    // given:
    policy.setSpec(
        new ResponsivePolicySpec(
            "victim-ns",
            "baz",
            "biz/bop",
            PolicyStatus.POLICY_STATUS_MANAGED,
            ResponsivePolicySpec.PolicyType.DEMO,
            Optional.of(new DemoPolicySpec(123, 1, 1, Optional.empty(), Optional.empty())),
            Optional.empty()
        )
    );
    final var sources = plugin.prepareEventSources(esCtx, responsiveCtx);
    final var src = maybePullSrc(sources, Deployment.class).get();

    // when:
    final var ids = src.configuration().getPrimaryToSecondaryMapper()
        .toSecondaryResourceIDs(policy);

    // then:
    assertThat(ids, contains(new ResourceID("baz", "biz")));
  }

  private ResponsivePolicySpec specWithBounds(final int min, final int max) {
    return new ResponsivePolicySpec(
        "biz",
        "baz",
        "biz/bop",
        PolicyStatus.POLICY_STATUS_MANAGED,
        ResponsivePolicySpec.PolicyType.DEMO,
        Optional.of(new DemoPolicySpec(max, min, 1, Optional.empty(), Optional.empty())),
        Optional.empty()
    );
  }

  private ControllerOuterClass.ApplicationState targetStateWithReplicas(final int replicas) {
    return ControllerOuterClass.ApplicationState.newBuilder()
        .setKafkaStreamsState(ControllerOuterClass.KafkaStreamsApplicationState.newBuilder()
            .setReplicas(replicas)
            .build())
        .build();
  }

  private ControllerOuterClass.Action createScalingAction(final int replicas) {
    return ControllerOuterClass.Action.newBuilder()
        .setId(SCALING_ACTION_ID)
        .setScaleApplication(ScaleApplication.newBuilder()
            .setReplicas(replicas)
            .build())
        .build();
  }

  private void givenRestartPod(final String podId) {
    when(ctx.getSecondaryResource(ActionsWithTimestamp.class))
        .thenReturn(Optional.of(
            new ActionsWithTimestamp(List.of(ControllerOuterClass.Action.newBuilder()
                .setId(RESTART_POD_ACTION_ID)
                .setRestartPod(RestartPod.newBuilder()
                    .setPodId(podId)
                    .build())
                .build()
            ))
        ));
  }

  private void givenScalingAction() {
    givenScalingAction(SCALING_ACTION_REPLICAS);
  }

  private void givenScalingAction(final int replicas) {
    when(ctx.getSecondaryResource(ActionsWithTimestamp.class))
        .thenReturn(Optional.of(
            new ActionsWithTimestamp(List.of(createScalingAction(replicas)))));
  }

  private void givenTargetState(final ControllerOuterClass.ApplicationState targetState) {
    when(ctx.getSecondaryResource(ActionsWithTimestamp.class))
        .thenReturn(Optional.of(new ActionsWithTimestamp(Optional.of(targetState), List.of())));
  }

  @SuppressWarnings("unchecked")
  private <R extends HasMetadata> Optional<InformerEventSource<R, ResponsivePolicy>> maybePullSrc(
      final Map<String, EventSource> sources,
      final Class<R> clazz
  ) {
    for (final EventSource source : sources.values()) {
      if (source instanceof InformerEventSource<?, ?>) {
        if (((InformerEventSource<?, ?>) source).configuration().getResourceClass()
            .equals(clazz)) {
          return Optional.of((InformerEventSource<R, ResponsivePolicy>) source);
        }
      }
    }
    return Optional.empty();
  }

  private PodResource mockPodResource(final String id) {
    final var podResource = mock(PodResource.class);
    final Pod pod = new Pod();
    pod.setMetadata(new ObjectMeta());
    pod.getMetadata().setName(id);
    lenient().when(podResource.get()).thenReturn(pod);
    return podResource;
  }

  private void setupPodsToBeReturned(final Deployment deployment) {
    lenient().when(podsClient.inNamespace(deployment.getMetadata().getNamespace()))
        .thenReturn(nsPodClient);
    lenient().when(nsPodClient.withLabelSelector(deployment.getSpec().getSelector()))
        .thenReturn(nsPodClient);
    lenient().when(nsPodClient.resources())
        .thenReturn(Stream.of(pod1, pod2));
  }

  private void setupDeploymentToBeReturned(final Deployment deployment) {
    lenient().when(deploymentsClient.inNamespace(deployment.getMetadata().getNamespace()))
        .thenReturn(nsDeploymentsClient);
    lenient().when(nsDeploymentsClient.withName(deployment.getMetadata().getName()))
        .thenReturn(rsDeployment);
    lenient().when(rsDeployment.get()).thenReturn(deployment);

    final DeploymentList list = new DeploymentList();
    list.setItems(List.of(deployment));
    lenient().when(nsDeploymentsClient.list()).thenReturn(list);
    setupPodsToBeReturned(deployment);
  }

  private void setupStatefulSetToBeReturned(final StatefulSet statefulSet) {
    lenient().when(statefulSetClient.inNamespace(statefulSet.getMetadata().getNamespace()))
        .thenReturn(nsStatefulSetClient);
    lenient().when(nsStatefulSetClient.withName(statefulSet.getMetadata().getName()))
        .thenReturn(rsStatefulSet);
    lenient().when(rsStatefulSet.get()).thenReturn(statefulSet);

    final StatefulSetList list = new StatefulSetList();
    list.setItems(List.of(statefulSet));
    lenient().when(nsStatefulSetClient.list()).thenReturn(list);
  }

  private StatefulSet createStatefulSet(
      final String name,
      final String namespace,
      final String version,
      int replicas,
      final Map<String, String> labels
  ) {
    final StatefulSet statefulSet = new StatefulSet();
    initStatefulSet(statefulSet, name, namespace, version, replicas, labels);
    return statefulSet;
  }

  private void initStatefulSet(
      final StatefulSet statefulSet,
      final String name,
      final String namespace,
      final String version,
      int replicas,
      final Map<String, String> labels
  ) {
    statefulSet.setMetadata(new ObjectMeta());
    statefulSet.getMetadata().setNamespace(namespace);
    statefulSet.getMetadata().setName(name);
    statefulSet.getMetadata().setLabels(labels);
    statefulSet.getMetadata().setResourceVersion(version);
    statefulSet.setSpec(new StatefulSetSpec());
    statefulSet.getSpec().setReplicas(replicas);
  }

  private Deployment createDeployment(
      final String name,
      final String namespace,
      final String version,
      int replicas,
      final Map<String, String> labels
  ) {
    final Deployment deployment = new Deployment();
    initDeployment(deployment, name, namespace, version, replicas, labels);
    return deployment;
  }

  private void initDeployment(
      final Deployment deployment,
      final String name,
      final String namespace,
      final String version,
      int replicas,
      final Map<String, String> labels
  ) {
    deployment.setMetadata(new ObjectMeta());
    deployment.getMetadata().setNamespace(namespace);
    deployment.getMetadata().setName(name);
    deployment.getMetadata().setLabels(labels);
    deployment.getMetadata().setResourceVersion(version);
    deployment.setSpec(new DeploymentSpec());
    deployment.getSpec().setReplicas(replicas);
  }

  private void setupForDeployment() {
    lenient().when(appsClient.deployments()).thenReturn(deploymentsClient);
    setupDeploymentToBeReturned(deployment);
    lenient().when(ctx.getSecondaryResource(StatefulSet.class)).thenReturn(Optional.empty());
    lenient().when(ctx.getSecondaryResource(Deployment.class)).thenReturn(Optional.of(deployment));

    // set this up so that ManagedApplication.isStatefulSet() returns false.
    lenient().when(appsClient.statefulSets()).thenReturn(statefulSetClient);
    lenient().when(statefulSetClient.inNamespace(deployment.getMetadata().getNamespace()))
        .thenReturn(nsStatefulSetClient);
    final StatefulSetList statefulSetList = new StatefulSetList();
    statefulSetList.setItems(Collections.<StatefulSet>emptyList());
    lenient().when(nsStatefulSetClient.list()).thenReturn(statefulSetList);

  }

  private void setupForStatefulSet() {
    lenient().when(appsClient.statefulSets()).thenReturn(statefulSetClient);
    setupStatefulSetToBeReturned(statefulSet);
    lenient().when(ctx.getSecondaryResource(Deployment.class)).thenReturn(Optional.empty());
    lenient().when(ctx.getSecondaryResource(StatefulSet.class))
        .thenReturn(Optional.of(statefulSet));

    // set this up so that ManagedApplication.isDeployment() returns false.
    lenient().when(appsClient.deployments()).thenReturn(deploymentsClient);
    lenient().when(deploymentsClient.inNamespace(statefulSet.getMetadata().getNamespace()))
        .thenReturn(nsDeploymentsClient);
    final DeploymentList deploymentList = new DeploymentList();
    deploymentList.setItems(Collections.<Deployment>emptyList());
    lenient().when(nsDeploymentsClient.list()).thenReturn(deploymentList);
  }
}