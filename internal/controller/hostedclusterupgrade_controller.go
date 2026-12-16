/*
Copyright 2026 SRE Fleet Team.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	hypershiftv1beta1 "github.com/openshift/hypershift/api/hypershift/v1beta1"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	controlleroptions "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	"github.com/duritong/hypershift-upgrade-coordinator/internal/guest"
)

// LogScraper defines an interface for fetching HCCO logs (allows mock testing).
type LogScraper interface {
	GetHCCOLogs(ctx context.Context, namespace, podName string, since time.Time) (string, error)
}

// KubeLogScraper fetches HCCO logs from the cluster.
type KubeLogScraper struct {
	Client kubernetes.Interface
}

func (k *KubeLogScraper) GetHCCOLogs(ctx context.Context, namespace, podPrefix string, since time.Time) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, drainLogTimeout)
	defer cancel()
	if k.Client == nil {
		return "", fmt.Errorf("kubernetes client is nil")
	}

	podList, err := k.Client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app=hosted-cluster-config-operator",
	})
	if err != nil || len(podList.Items) == 0 {
		podList, err = k.Client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return "", fmt.Errorf("HCCO pod discovery unavailable")
		}
	}

	var targetPod string
	for _, p := range podList.Items {
		if strings.HasPrefix(p.Name, podPrefix) || p.Labels["app"] == "hosted-cluster-config-operator" {
			if p.Status.Phase == corev1.PodRunning {
				targetPod = p.Name
				break
			}
			if targetPod == "" {
				targetPod = p.Name
			}
		}
	}

	if targetPod == "" {
		return "", fmt.Errorf("no HCCO pod found in namespace %s", namespace)
	}

	tailLines := int64(200)
	limitBytes := int64(drainLogByteLimit)
	sinceTime := metav1.NewTime(since)
	req := k.Client.CoreV1().Pods(namespace).GetLogs(targetPod, &corev1.PodLogOptions{
		TailLines:  &tailLines,
		LimitBytes: &limitBytes,
		Timestamps: true,
		SinceTime:  &sinceTime,
	})
	podLogs, err := req.Stream(ctx)
	if err != nil {
		return "", fmt.Errorf("HCCO log request unavailable")
	}
	defer podLogs.Close()

	return readDrainLogs(podLogs)
}

// HostedClusterUpgradeReconciler reconciles a HostedClusterUpgrade object
type HostedClusterUpgradeReconciler struct {
	client.Client
	APIReader              client.Reader // Uncached status/identity fences and get-only source Secret access.
	ReleaseResolver        ReleaseMetadataResolver
	Scheme                 *runtime.Scheme
	HostedClusterNamespace string
	LogScraper             LogScraper        // Injectable log scraper for testing
	Clock                  Clock             // Nil uses real wall time.
	GuestAccess            GuestAccessReader // Required; nil fails closed at every guest gate.
}

// Official GVKs from HyperShift API schema
var gvkCPC = hypershiftv1beta1.GroupVersion.WithKind("ControlPlaneComponent")
var gvkHC = hypershiftv1beta1.GroupVersion.WithKind("HostedCluster")
var gvkNP = hypershiftv1beta1.GroupVersion.WithKind("NodePool")

// DefaultMockLogScraper returns a static log block for testing if no LogScraper is injected.
type DefaultMockLogScraper struct {
	MockLogs string
}

func (d *DefaultMockLogScraper) GetHCCOLogs(ctx context.Context, namespace, podName string, since time.Time) (string, error) {
	return d.MockLogs, nil
}

// Prometheus SRE metrics definitions
var (
	metricDrainAvailable = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hypershift_upgrade_drain_diagnostics_available",
		Help: "Whether best-effort cluster-level HCCO log collection succeeded; not drain health.",
	}, []string{"namespace", "name"})
	metricDrainObservations = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "hypershift_upgrade_drain_observations",
		Help: "Recent cluster-level drain/eviction log hints, not attributed NodePool blockers.",
	}, []string{"namespace", "name"})
	metricPhase = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hypershift_upgrade_phase",
			Help: "Current phase of the upgrade state machine (integer mapped).",
		},
		[]string{"namespace", "name", "current_version", "target_version", "intermediate_version"},
	)
	metricDuration = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hypershift_upgrade_duration_seconds",
			Help: "Active elapsed overall upgrade time in seconds.",
		},
		[]string{"namespace", "name", "current_version", "target_version", "intermediate_version"},
	)
	metricStepDuration = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hypershift_upgrade_step_duration_seconds",
			Help: "Active elapsed duration for a specific step in seconds.",
		},
		[]string{"namespace", "name", "step", "current_version", "target_version"},
	)
	metricFailedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "hypershift_upgrade_failed_total",
			Help: "Total number of retries or failures encountered.",
		},
		[]string{"namespace", "name", "current_version", "target_version", "reason"},
	)
	metricComponentReady = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hypershift_upgrade_controlplane_component_ready",
			Help: "Availability and completeness state of individual components (0=Unavailable, 1=Rolling, 2=Ready).",
		},
		[]string{"namespace", "name", "component"},
	)
	metricNodePoolBlocked = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hypershift_upgrade_nodepool_blocked",
			Help: "Boolean flag (1=Blocked, 0=Active/Complete) indicating if a NodePool rollout has stalled.",
		},
		[]string{"namespace", "name", "nodepool", "current_version", "target_version"},
	)
	metricNodePoolRolloutRatio = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hypershift_upgrade_nodepool_rollout_ratio",
			Help: "Ratio of nodes running the target version and ready.",
		},
		[]string{"namespace", "name", "nodepool"},
	)
	metricAggregatedNodeRolloutRatio = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "hypershift_upgrade_aggregated_node_rollout_ratio",
			Help: "Overall ratio of upgraded worker nodes (summed across all NodePools) to total desired worker nodes in the cluster.",
		},
		[]string{"namespace", "name"},
	)
)

func init() {
	// Register Prometheus SRE metrics on the controller-runtime metrics registry
	metrics.Registry.MustRegister(
		metricDrainAvailable, metricDrainObservations,
		metricPhase,
		metricDuration,
		metricStepDuration,
		metricFailedTotal,
		metricComponentReady,
		metricNodePoolBlocked,
		metricNodePoolRolloutRatio,
		metricAggregatedNodeRolloutRatio,
		metricNodePoolDrainingMachines,
		metricNodePoolDrainBlockedMachines,
		metricNodePoolDrainDuration,
		metricNodePoolForceDrainRemaining,
	)
}

//+kubebuilder:rbac:groups=upgrade.0xshift.dev,resources=hostedclusterupgrades,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=upgrade.0xshift.dev,resources=hostedclusterupgrades/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=upgrade.0xshift.dev,resources=hostedclusterupgrades/finalizers,verbs=update
//+kubebuilder:rbac:groups=hypershift.openshift.io,resources=hostedclusters;nodepools,verbs=get;list;watch;update;patch
//+kubebuilder:rbac:groups=hypershift.openshift.io,resources=controlplanecomponents,verbs=get;list;watch
//+kubebuilder:rbac:groups=hypershift.openshift.io,resources=hostedcontrolplanes,verbs=get;list;watch
//+kubebuilder:rbac:groups="",resources=pods;pods/log,verbs=get;list
//+kubebuilder:rbac:groups="",resources=secrets,verbs=get
//+kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;delete
//+kubebuilder:rbac:groups=config.openshift.io,resources=imagedigestmirrorsets,verbs=get;list;watch
//+kubebuilder:rbac:groups=operator.openshift.io,resources=imagecontentsourcepolicies,verbs=get;list;watch
//+kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machinedeployments;machinesets;machines,verbs=get;list;watch

// Reconcile is the main state machine loop for HostedClusterUpgrade.
func (r *HostedClusterUpgradeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	reqLogger := log.FromContext(ctx)
	reqLogger.Info("Reconciling HostedClusterUpgrade")

	// 1. Fetch the HostedClusterUpgrade object
	hcu := &upgradev1alpha1.HostedClusterUpgrade{}
	// Rebased status persistence must never replay our own stale cached status.
	// The access writer may independently advance resourceVersion at any time.
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	err := reader.Get(ctx, req.NamespacedName, hcu)
	if err != nil {
		if apierrors.IsNotFound(err) {
			clearUpgradeGauges(req.Namespace, req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Filter by target namespace if configured
	targetNamespace := strings.Trim(strings.TrimSpace(r.HostedClusterNamespace), "\"'")
	if targetNamespace != "" && hcu.Namespace != targetNamespace {
		reqLogger.Info("Skipping HostedClusterUpgrade: resource namespace does not match configured target namespace",
			"resourceNamespace", hcu.Namespace,
			"configuredTargetNamespace", r.HostedClusterNamespace,
			"hint", "Ensure --hosted-cluster-namespace matches the CR namespace or is empty for fleet-wide mode; check for accidental quotes")
		return ctrl.Result{}, nil
	}
	if !hcu.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(hcu, workerLocksFinalizer) {
			pools := &unstructured.UnstructuredList{}
			pools.SetGroupVersionKind(gvkNP)
			if err := r.List(ctx, pools, client.InNamespace(hcu.Namespace)); err != nil {
				return ctrl.Result{}, err
			}
			for _, pool := range pools.Items {
				if pool.GetAnnotations()[workerLockOwner] != string(hcu.UID) {
					continue
				}
				if changed, err := restoreNodePoolLock(&pool, hcu); err != nil {
					return ctrl.Result{}, err
				} else if changed {
					if err := r.Update(ctx, &pool); err != nil {
						return ctrl.Result{}, err
					}
				}
			}
			if err := r.cleanupUnusedConfigSnapshotsOnDelete(ctx, hcu); err != nil {
				return ctrl.Result{}, err
			}
			controllerutil.RemoveFinalizer(hcu, workerLocksFinalizer)
			if err := r.Update(ctx, hcu); err != nil {
				return ctrl.Result{}, err
			}
		}
		clearUpgradeGauges(hcu.Namespace, hcu.Name)
		return ctrl.Result{}, nil
	}
	// Register cleanup before acquiring any worker locks.
	if controllerutil.AddFinalizer(hcu, workerLocksFinalizer) {
		if err := r.Update(ctx, hcu); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Save original status for deep-equal check later to avoid redundant updates
	originalStatus := hcu.Status.DeepCopy()
	hcu.Status.TargetReleaseSummary = upgradev1alpha1.FormatShortReleaseImage(hcu.Spec.TargetReleaseImage)

	// 2. Check Coordinator Pause State (spec.pausedUntil)
	isPaused, pausedRequeueAfter, err := checkPausedState(hcu.Spec.PausedUntil, r.now())
	if err != nil {
		reqLogger.Error(err, "Failed to parse spec.pausedUntil")
		if hcu.Status.Phase == upgradev1alpha1.PhasePaused {
			hcu.Status.Phase = hcu.Status.PhaseBeforePause
			hcu.Status.PhaseBeforePause = ""
		}
		markUpgradeBlocked(hcu)
		hcu.Status.Message = fmt.Errorf("invalid spec.pausedUntil format: %v", err).Error()
		clearStalePreActuationQuiescenceBlockers(hcu, r.now())

		// Record metric failure
		metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, "", "", "pausedUntilParseError").Inc()
		r.exposePhaseMetrics(ctx, hcu, nil)
		r.updateConditions(hcu)

		if !reflect.DeepEqual(originalStatus, &hcu.Status) {
			if statusErr := r.persistUpgradeStatus(ctx, hcu); statusErr != nil {
				return ctrl.Result{}, statusErr
			}
		}
		return ctrl.Result{}, err
	}

	if isPaused {
		reqLogger.Info("Upgrade coordinator is currently paused (Observe-Only Mode)")
		if hcu.Status.Phase != upgradev1alpha1.PhasePaused {
			hcu.Status.PhaseBeforePause = hcu.Status.Phase
		}
		hcu.Status.Phase = upgradev1alpha1.PhasePaused
		hcu.Status.Message = "Upgrade coordinator is paused via spec.pausedUntil."

		// Optionally try to fetch target HostedCluster to aggregate status and expose metrics
		uHC := &unstructured.Unstructured{}
		uHC.SetGroupVersionKind(gvkHC)
		if getErr := r.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: hcu.Name}, uHC); getErr != nil {
			uHC = nil
		}
		if uHC != nil && hcu.Status.InitialVersion == "" {
			hcu.Status.InitialVersion = r.resolveInitialVersion(ctx, hcu, uHC)
		}
		r.observeGuest(ctx, hcu, uHC)

		expectedCPVer, _ := upgradev1alpha1.ExtractVersion(hcu.Status.ControlPlaneStatus.TargetReleaseImage)
		_ = r.aggregateControlPlaneStatus(ctx, hcu, expectedCPVer)
		r.refreshDrainDiagnostics(ctx, hcu)

		// Expose Paused metrics
		r.exposePhaseMetrics(ctx, hcu, uHC)
		r.updateConditions(hcu)

		if pausedRequeueAfter > 0 {
			reqLogger.Info("Requeuing for scheduled pause expiration", "requeueAfter", pausedRequeueAfter)
		}

		if !reflect.DeepEqual(originalStatus, &hcu.Status) {
			err = r.persistUpgradeStatus(ctx, hcu)
			if err != nil {
				return ctrl.Result{}, err
			}
		}
		if pausedRequeueAfter <= 0 || pausedRequeueAfter > 30*time.Second {
			pausedRequeueAfter = 30 * time.Second
		}
		return ctrl.Result{RequeueAfter: pausedRequeueAfter}, nil
	}

	if hcu.Status.Phase == upgradev1alpha1.PhasePaused {
		hcu.Status.Phase = hcu.Status.PhaseBeforePause
		hcu.Status.PhaseBeforePause = ""
	}
	// 3. Fetch the Target HostedCluster to extract versions and status
	uHC := &unstructured.Unstructured{}
	uHC.SetGroupVersionKind(gvkHC)
	err = r.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: hcu.Name}, uHC)
	if err != nil {
		if apierrors.IsNotFound(err) {
			markUpgradeBlocked(hcu)
			hcu.Status.Message = fmt.Sprintf("Target HostedCluster '%s' does not exist inside namespace '%s'", hcu.Name, hcu.Namespace)
			clearStalePreActuationQuiescenceBlockers(hcu, r.now())

			// Record metric failure
			metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, "", "", "HostedClusterNotFound").Inc()
			r.exposePhaseMetrics(ctx, hcu, nil)

			r.updateConditions(hcu)
			if !reflect.DeepEqual(originalStatus, &hcu.Status) {
				if statusErr := r.persistUpgradeStatus(ctx, hcu); statusErr != nil {
					return ctrl.Result{}, statusErr
				}
			}
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	if hcu.Status.InitialVersion == "" {
		hcu.Status.InitialVersion = r.resolveInitialVersion(ctx, hcu, uHC)
	}

	// Admission may have been bypassed, and the cluster may have changed since
	// admission. Recheck the remaining path before any resource mutations.
	if err := rejectUnsupportedClusterModes(uHC); err != nil {
		markUpgradeBlocked(hcu)
		hcu.Status.Message = err.Error()
		clearStalePreActuationQuiescenceBlockers(hcu, r.now())
		r.updateConditions(hcu)
		r.exposePhaseMetrics(ctx, hcu, uHC)
		if !reflect.DeepEqual(originalStatus, &hcu.Status) {
			return ctrl.Result{RequeueAfter: 30 * time.Second}, r.persistUpgradeStatus(ctx, hcu)
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	if installing, _ := r.checkClusterInstallingAndHealth(uHC); !installing {
		currentRelease, currentVersion := GetHostedClusterCurrentRelease(uHC)
		if currentRelease != "" {
			if _, err := upgradev1alpha1.ExtractVersion(currentRelease); err != nil && currentVersion != "" {
				currentRelease = currentVersion
			}
		} else {
			currentRelease = currentVersion
		}
		if err := upgradev1alpha1.ValidateUpgradePath(currentRelease, hcu.Spec.TargetReleaseImage, hcu.Spec.IntermediateReleaseImage, true); err != nil {
			markUpgradeBlocked(hcu)
			hcu.Status.Message = fmt.Sprintf("Upgrade version safety gate blocked: %v", err)
			clearStalePreActuationQuiescenceBlockers(hcu, r.now())
			r.updateConditions(hcu)
			r.exposePhaseMetrics(ctx, hcu, uHC)
			if !reflect.DeepEqual(originalStatus, &hcu.Status) {
				return ctrl.Result{RequeueAfter: 30 * time.Second}, r.persistUpgradeStatus(ctx, hcu)
			}
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
	}

	if err := r.validateUpgradePlan(ctx, hcu, uHC); err != nil {
		markUpgradeBlocked(hcu)
		hcu.Status.Message = fmt.Sprintf("Upgrade plan safety gate blocked: %v", err)
		clearStalePreActuationQuiescenceBlockers(hcu, r.now())
		r.updateConditions(hcu)
		r.exposePhaseMetrics(ctx, hcu, uHC)
		if !reflect.DeepEqual(originalStatus, &hcu.Status) {
			return ctrl.Result{RequeueAfter: 30 * time.Second}, r.persistUpgradeStatus(ctx, hcu)
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	if err := r.verifyReleasePayloads(ctx, hcu, uHC); err != nil {
		markUpgradeBlocked(hcu)
		hcu.Status.Message = fmt.Sprintf("Release payload safety gate blocked: %v", err)
		clearStalePreActuationQuiescenceBlockers(hcu, r.now())
		r.updateConditions(hcu)
		r.exposePhaseMetrics(ctx, hcu, uHC)
		if !reflect.DeepEqual(originalStatus, &hcu.Status) {
			if err := r.persistUpgradeStatus(ctx, hcu); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	// 4. Aggregate ControlPlaneComponent status (for SRE observability)
	expectedCPVer, _ := upgradev1alpha1.ExtractVersion(hcu.Status.ControlPlaneStatus.TargetReleaseImage)
	err = r.aggregateControlPlaneStatus(ctx, hcu, expectedCPVer)
	if err != nil {
		reqLogger.Error(err, "Failed to aggregate ControlPlaneComponent status")
	}

	// 5. Run State Machine transitions
	retryBlockedStep(hcu)
	if hcu.Status.Phase == upgradev1alpha1.PhaseUpgradingNodePools && hcu.Status.ControlPlaneStatus.TargetReleaseImage != "" && hcu.Status.ControlPlaneStatus.TargetReleaseImage != hcu.Spec.TargetReleaseImage {
		// A changed plan must verify its new control plane before touching workers.
		hcu.Status.Phase = upgradev1alpha1.PhasePreflightChecks
	}
	requestedImage, _, _ := unstructured.NestedString(uHC.Object, "spec", "release", "image")
	expectedVerifyRelease := hcu.Status.ControlPlaneStatus.TargetReleaseImage
	if expectedVerifyRelease == "" {
		expectedVerifyRelease = requestedImage
	}
	_, rolloutHealthErr := r.checkControlPlaneRolloutHealth(uHC)
	cpHopInFlight := isControlPlaneVersionRolloutActive(uHC, requestedImage) ||
		(hcu.Status.Phase == upgradev1alpha1.PhaseVerifyingControlPlane && rolloutHealthErr == nil && r.verifyControlPlaneReleaseSettled(ctx, hcu, uHC, expectedVerifyRelease) != nil)
	if (hcu.Status.Phase == upgradev1alpha1.PhaseUpgradingNodePools || (hcu.Status.Phase == upgradev1alpha1.PhaseVerifyingControlPlane && !cpHopInFlight)) && !hcImageContentSourcesMatch(uHC, hcu.Spec.ControlPlane.ImageContentSources) {
		hcu.Status.Phase = upgradev1alpha1.PhasePreflightChecks
		hcu.Status.Message = "Image mirror plan changed; verifying quiescence before changing the control plane."
	}
	if hcu.Status.Phase == upgradev1alpha1.PhaseCompleted {
		completedImage := hcu.Status.ControlPlaneStatus.TargetReleaseImage
		if completedImage == "" {
			completedImage, _ = GetHostedClusterCurrentRelease(uHC)
		}
		cmDigests, err := upgradev1alpha1.ComputePlanDigests(ctx, reader, hcu)
		if err != nil {
			return ctrl.Result{}, err
		}
		currentPlanHash := upgradev1alpha1.ComputePlanHash(hcu.Spec, cmDigests)
		planChanged := hcu.Status.CompletedPlanHash != "" && hcu.Status.CompletedPlanHash != currentPlanHash
		unappliedConfigs, err := r.hasUnappliedNodePoolConfigs(ctx, hcu)
		if err != nil {
			return ctrl.Result{}, err
		}
		unappliedPlan := !hcImageContentSourcesMatch(uHC, hcu.Spec.ControlPlane.ImageContentSources) || unappliedConfigs
		if completedImage != hcu.Spec.TargetReleaseImage || planChanged || unappliedPlan {
			access := hcu.Status.GuestAccess
			var foreign []metav1.Condition
			for _, c := range hcu.Status.Conditions {
				if !upgradeCondition(c.Type) {
					foreign = append(foreign, c)
				}
			}
			hcu.Status = upgradev1alpha1.HostedClusterUpgradeStatus{
				GuestAccess: access, Conditions: foreign,
				ManagedConfigMaps:    hcu.Status.ManagedConfigMaps,
				TargetReleaseSummary: upgradev1alpha1.FormatShortReleaseImage(hcu.Spec.TargetReleaseImage),
			}
			hcu.Status.InitialVersion = r.resolveInitialVersion(ctx, hcu, uHC)
		} else if hcu.Status.CompletedPlanHash == "" {
			hcu.Status.CompletedPlanHash = currentPlanHash
		}
	}
	if hcu.Status.Phase == "" {
		hcu.Status.Phase = upgradev1alpha1.PhaseIdle
		hcu.Status.Message = "Ready to proceed. Initializing upgrade state machine."
	}

	// Set Start Time once we move past Idle
	if hcu.Status.Phase != upgradev1alpha1.PhaseIdle && hcu.Status.StartTime == nil {
		now := metav1.NewTime(r.now())
		hcu.Status.StartTime = &now
	}

	var stateRequeueAfter time.Duration
	quiescenceBlocked := false
	if hcu.Status.Phase == upgradev1alpha1.PhasePendingSchedule || hcu.Status.Phase == upgradev1alpha1.PhaseInstalling || hcu.Status.Phase == upgradev1alpha1.PhaseUpgradingNodePools {
		r.observeGuest(ctx, hcu, uHC)
	}

	switch hcu.Status.Phase {
	case upgradev1alpha1.PhaseIdle:
		hcu.Status.Phase = upgradev1alpha1.PhasePreflightChecks
		hcu.Status.Message = "Beginning Preflight Checks."

	case upgradev1alpha1.PhasePreflightChecks:
		baseline, _ := GetHostedClusterCurrentRelease(uHC)
		requested, _, _ := unstructured.NestedString(uHC.Object, "spec", "release", "image")
		inFlightTarget := samePayload(requested, hcu.Spec.TargetReleaseImage) && isControlPlaneVersionRolloutActive(uHC, requested)

		var isInstalling bool
		var err error
		if inFlightTarget {
			isInstalling, err = r.checkControlPlaneRolloutHealth(uHC)
		} else {
			isInstalling, err = r.checkClusterInstallingAndHealth(uHC)
		}
		if err != nil {
			reqLogger.Error(err, "PreflightChecks failed")
			markUpgradeBlocked(hcu)
			hcu.Status.Message = fmt.Sprintf("Preflight Checks Blocked: %v", err)
			metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, "", "", "PreflightBlocked").Inc()
			break
		}

		if isInstalling {
			hcu.Status.Phase = upgradev1alpha1.PhaseInstalling
			hcu.Status.Message = installingStatusMessage(uHC)
			break
		}

		if _, err := r.reconcileConfigSnapshots(ctx, hcu, false); err != nil {
			reqLogger.Error(err, "Failed to reconcile ConfigMap snapshots during preflight")
			markUpgradeBlocked(hcu)
			hcu.Status.Message = fmt.Sprintf("ConfigMap snapshot blocked: %v", err)
			metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, "", "", "ConfigSnapshotBlocked").Inc()
			break
		}

		// Adopt compatible already-target control planes without demanding a
		// historical source baseline or relocking delegated worker rollouts.
		if samePayload(requested, hcu.Spec.TargetReleaseImage) && (hcImageContentSourcesMatch(uHC, hcu.Spec.ControlPlane.ImageContentSources) || inFlightTarget) {
			if err := r.verifyControlPlane(ctx, hcu, uHC, hcu.Spec.TargetReleaseImage); err != nil {
				hcu.Status.ControlPlaneStatus.TargetReleaseImage = hcu.Spec.TargetReleaseImage
				hcu.Status.Phase = upgradev1alpha1.PhaseVerifyingControlPlane
				hcu.Status.Message = err.Error()
				break
			}
			target, err := r.guestGate(ctx, hcu, uHC, hcu.Spec.TargetReleaseImage, guest.Policy{Purpose: guest.WorkerEntry})
			if err != nil {
				hcu.Status.Message = err.Error()
				break
			}
			r.admitWorkers(hcu, target)
			hcu.Status.ControlPlaneStatus.TargetReleaseImage = hcu.Spec.TargetReleaseImage
			hcu.Status.Phase = upgradev1alpha1.PhaseUpgradingNodePools
			hcu.Status.Message = "Adopting verified target control plane and current worker work."
			break
		}

		// Ensure all NodePools are locked before progressing past preflight
		desired, _, _ := unstructured.NestedString(uHC.Object, "spec", "release", "image")
		if samePayload(baseline, desired) {
			if err := r.validateControlPlaneWorkerSkew(ctx, hcu, uHC); err != nil {
				markUpgradeBlocked(hcu)
				hcu.Status.Message = err.Error()
				break
			}
			next, planErr := plannedControlPlaneRelease(uHC, hcu)
			if planErr != nil {
				markUpgradeBlocked(hcu)
				hcu.Status.Message = planErr.Error()
				break
			}
			if !samePayload(next, desired) {
				_, currentVer := GetHostedClusterCurrentRelease(uHC)
				if currentVer == "" {
					currentVer = baseline
				}
				if err := canInitiateControlPlane(uHC, currentVer, next); err != nil {
					hcu.Status.Message = err.Error()
					stateRequeueAfter = 10 * time.Second
					break
				}
			}
			if err := r.verifyControlPlane(ctx, hcu, uHC, baseline); err != nil {
				hcu.Status.Message = fmt.Sprintf("Preflight CP prerequisite: %v", err)
				stateRequeueAfter = 10 * time.Second
				break
			}
			quiescent, hardBlocked, quiescenceMsg, err := r.reconcileWorkerQuiescenceGate(ctx, hcu)
			if err != nil {
				return ctrl.Result{}, fmt.Errorf("worker prerequisite before locks: %w", err)
			}
			if !quiescent {
				quiescenceBlocked = true
				if hardBlocked {
					markUpgradeBlocked(hcu)
					hcu.Status.Message = sanitizeDrainText("Worker NodePool prerequisite blocked: "+quiescenceMsg, 512)
				} else {
					hcu.Status.Message = sanitizeDrainText("Waiting for worker NodePool quiescence: "+quiescenceMsg, 512)
				}
				stateRequeueAfter = 10 * time.Second
				break
			}
			baselinePolicy := guest.Policy{Purpose: guest.WorkerGuard}
			if !samePayload(next, baseline) {
				baselinePolicy = guest.Policy{Purpose: guest.SourceBaseline, NextRelease: guestRelease(next)}
			}
			if _, err := r.guestGate(ctx, hcu, uHC, baseline, baselinePolicy); err != nil {
				hcu.Status.Message = err.Error()
				break
			}
			if err := r.lockClusterNodePools(ctx, hcu, uHC); err != nil {
				return ctrl.Result{}, fmt.Errorf("lock NodePools during preflight: %w", err)
			}
		}

		hcu.Status.Phase = upgradev1alpha1.PhasePendingSchedule
		hcu.Status.Message = "Preflight Checks passed. Checking upgrade schedules."

	case upgradev1alpha1.PhaseInstalling:
		isInstalling, err := r.checkClusterInstallingAndHealth(uHC)
		if err != nil {
			markUpgradeBlocked(hcu)
			hcu.Status.Message = fmt.Sprintf("Installation failed or cluster became unhealthy: %v", err)
			metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, "", "", "InstallationUnhealthy").Inc()
			break
		}

		if !isInstalling {
			hcu.Status.Phase = upgradev1alpha1.PhasePreflightChecks
			hcu.Status.Message = "HostedCluster installation complete. Running preflight checks."
		} else {
			hcu.Status.Message = installingStatusMessage(uHC)
		}

	case upgradev1alpha1.PhasePendingSchedule:
		if hcu.Spec.ControlPlane.StartAt != nil {
			now := r.now()
			start := hcu.Spec.ControlPlane.StartAt.Time
			if now.Before(start) {
				requeueDur := start.Sub(now)
				hcu.Status.Phase = upgradev1alpha1.PhasePendingSchedule
				hcu.Status.Message = fmt.Sprintf("Control Plane upgrade scheduled to begin on %s (opens in %s)", start.Format(time.RFC3339), requeueDur.Round(time.Second).String())

				r.exposePhaseMetrics(ctx, hcu, uHC)
				r.updateConditions(hcu)
				if !reflect.DeepEqual(originalStatus, &hcu.Status) {
					if statusErr := r.persistUpgradeStatus(ctx, hcu); statusErr != nil {
						return ctrl.Result{}, statusErr
					}
				}
				if requeueDur > 30*time.Second {
					requeueDur = 30 * time.Second
				}
				return ctrl.Result{RequeueAfter: requeueDur}, nil
			}
		}

		hcu.Status.Phase = upgradev1alpha1.PhaseUpgradingControlPlane
		hcu.Status.Message = "Control Plane schedule open. Ready to initiate rollout."

	case upgradev1alpha1.PhaseUpgradingControlPlane:
		if !hasCompletedVersionHistory(uHC) {
			hcu.Status.Phase = upgradev1alpha1.PhaseInstalling
			hcu.Status.Message = installingStatusMessage(uHC)
			break
		}

		_, currentVer := GetHostedClusterCurrentRelease(uHC)
		targetVer, _ := upgradev1alpha1.ExtractVersion(hcu.Spec.TargetReleaseImage)
		nextReleaseImage, planErr := plannedControlPlaneRelease(uHC, hcu)
		if planErr != nil {
			markUpgradeBlocked(hcu)
			hcu.Status.Message = planErr.Error()
			break
		}
		stepLabel := "Target"
		if hcu.Spec.IntermediateReleaseImage != "" && samePayload(nextReleaseImage, hcu.Spec.IntermediateReleaseImage) && !samePayload(nextReleaseImage, hcu.Spec.TargetReleaseImage) {
			stepLabel = "Intermediate"
		}
		previousImage, _, _ := unstructured.NestedString(uHC.Object, "spec", "release", "image")
		inFlightHop := samePayload(previousImage, nextReleaseImage) && (isControlPlaneVersionRolloutActive(uHC, previousImage) || r.verifyControlPlaneReleaseSettled(ctx, hcu, uHC, nextReleaseImage) != nil)
		if samePayload(previousImage, nextReleaseImage) && (hcImageContentSourcesMatch(uHC, hcu.Spec.ControlPlane.ImageContentSources) || inFlightHop) {
			if _, rolloutErr := r.checkControlPlaneRolloutHealth(uHC); rolloutErr != nil {
				markUpgradeBlocked(hcu)
				hcu.Status.Message = fmt.Sprintf("Control Plane Rollout Blocked: %v", rolloutErr)
				metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, currentVer, targetVer, "ControlPlaneRolloutFailed").Inc()
				break
			}
			hcu.Status.ControlPlaneStatus.Step = stepLabel
			hcu.Status.ControlPlaneStatus.TargetReleaseImage = nextReleaseImage
			hcu.Status.Phase = upgradev1alpha1.PhaseVerifyingControlPlane
			hcu.Status.Message = "Adopting current HostedCluster release request. Verifying exact payload completion."
			break
		}

		// Pre-Step Health Re-verification check before initiating a new release hop
		if _, err := r.checkClusterInstallingAndHealth(uHC); err != nil {
			markUpgradeBlocked(hcu)
			hcu.Status.Message = fmt.Sprintf("Pre-Step Health Gate Blocked CP Upgrade: %v", err)
			metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, "", "", "PreStepCPHealthBlocked").Inc()
			break
		}
		// Apply the version change on the HostedCluster spec!
		if start := hcu.Spec.ControlPlane.StartAt; start != nil && r.now().Before(start.Time) {
			hcu.Status.Phase = upgradev1alpha1.PhasePendingSchedule
			hcu.Status.Message = "Control Plane schedule changed; waiting before initiating a new release."
			stateRequeueAfter = min(start.Time.Sub(r.now()), 5*time.Minute)
			break
		}
		if err := r.validateControlPlaneWorkerSkew(ctx, hcu, uHC); err != nil {
			markUpgradeBlocked(hcu)
			hcu.Status.Message = err.Error()
			break
		}
		baseline, _ := GetHostedClusterCurrentRelease(uHC)
		currentForGate := currentVer
		if currentForGate == "" {
			currentForGate = baseline
		}
		if err := canInitiateControlPlane(uHC, currentForGate, nextReleaseImage); err != nil {
			hcu.Status.Message = err.Error()
			stateRequeueAfter = 10 * time.Second
			break
		}
		if err := r.verifyControlPlane(ctx, hcu, uHC, baseline); err != nil {
			hcu.Status.Message = fmt.Sprintf("Previous CP prerequisite: %v", err)
			stateRequeueAfter = 10 * time.Second
			break
		}
		quiescent, hardBlocked, quiescenceMsg, err := r.reconcileWorkerQuiescenceGate(ctx, hcu)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("worker prerequisite before CP change: %w", err)
		}
		if !quiescent {
			quiescenceBlocked = true
			if hardBlocked {
				markUpgradeBlocked(hcu)
				hcu.Status.Message = sanitizeDrainText("Worker NodePool prerequisite blocked: "+quiescenceMsg, 512)
			} else {
				hcu.Status.Message = sanitizeDrainText("Waiting for worker NodePool quiescence: "+quiescenceMsg, 512)
			}
			stateRequeueAfter = 10 * time.Second
			break
		}
		cpPolicy := guest.Policy{Purpose: guest.WorkerGuard}
		if !samePayload(nextReleaseImage, baseline) {
			cpPolicy = guest.Policy{Purpose: guest.BeforeControlPlaneRequest, NextRelease: guestRelease(nextReleaseImage)}
		}
		if _, err := r.guestGate(ctx, hcu, uHC, baseline, cpPolicy); err != nil {
			hcu.Status.Message = err.Error()
			break
		}
		if err := r.lockClusterNodePools(ctx, hcu, uHC); err != nil {
			return ctrl.Result{}, fmt.Errorf("lock NodePools during CP upgrade: %w", err)
		}
		quiescent, hardBlocked, quiescenceMsg, err = r.reconcileWorkerQuiescenceGate(ctx, hcu)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("worker prerequisite immediately before CP change: %w", err)
		}
		if !quiescent {
			quiescenceBlocked = true
			if hardBlocked {
				markUpgradeBlocked(hcu)
				hcu.Status.Message = sanitizeDrainText("Worker NodePool prerequisite blocked: "+quiescenceMsg, 512)
			} else {
				hcu.Status.Message = sanitizeDrainText("Waiting for worker NodePool quiescence: "+quiescenceMsg, 512)
			}
			stateRequeueAfter = 10 * time.Second
			break
		}
		if _, err := r.guestGate(ctx, hcu, uHC, baseline, cpPolicy); err != nil {
			hcu.Status.Message = err.Error()
			break
		}
		if !hcImageContentSourcesMatch(uHC, hcu.Spec.ControlPlane.ImageContentSources) {
			if err := r.recordMirrorRolloutBaselines(ctx, hcu, uHC); err != nil {
				return ctrl.Result{}, err
			}
		}
		reqLogger.Info("Applying version change on HostedCluster spec", "step", stepLabel, "image", nextReleaseImage)
		err = unstructured.SetNestedField(uHC.Object, nextReleaseImage, "spec", "release", "image")
		if err != nil {
			markUpgradeBlocked(hcu)
			hcu.Status.Message = fmt.Sprintf("Failed to configure release image on HostedCluster: %v", err)
			metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, currentVer, targetVer, "HostedClusterSpecUpdateFailed").Inc()
			break
		}
		applyHCImageContentSources(uHC, hcu.Spec.ControlPlane.ImageContentSources)

		err = r.Update(ctx, uHC)
		if err != nil {
			return ctrl.Result{}, err
		}

		if previousImage != nextReleaseImage && (hcu.Status.ControlPlaneStatus.StartTime == nil || hcu.Status.ControlPlaneStatus.TargetReleaseImage != nextReleaseImage) {
			now := metav1.NewTime(r.now())
			hcu.Status.ControlPlaneStatus.StartTime = &now
		} else if hcu.Status.ControlPlaneStatus.TargetReleaseImage != nextReleaseImage {
			// An externally started rollout has no known actuation timestamp.
			hcu.Status.ControlPlaneStatus.StartTime = nil
		}
		hcu.Status.ControlPlaneStatus.Step = stepLabel
		hcu.Status.ControlPlaneStatus.TargetReleaseImage = nextReleaseImage
		hcu.Status.Phase = upgradev1alpha1.PhaseVerifyingControlPlane
		hcu.Status.Message = fmt.Sprintf("Initiated %s Control Plane rollout. Verifying component readiness.", stepLabel)

	case upgradev1alpha1.PhaseVerifyingControlPlane:
		expectedRelease := hcu.Status.ControlPlaneStatus.TargetReleaseImage
		if expectedRelease == "" {
			expectedRelease = hcu.Spec.TargetReleaseImage
			hcu.Status.ControlPlaneStatus.TargetReleaseImage = expectedRelease
		}
		expectedVer, _ := upgradev1alpha1.ExtractVersion(expectedRelease)
		targetVer, _ := upgradev1alpha1.ExtractVersion(hcu.Spec.TargetReleaseImage)
		_, completedVer := GetHostedClusterCurrentRelease(uHC)
		requestedImg, _, _ := unstructured.NestedString(uHC.Object, "spec", "release", "image")
		skippedOrSupersededIntermediate := false
		if expectedVer != "" && expectedVer != targetVer {
			if requestedImg != "" && !samePayload(requestedImg, expectedRelease) {
				skippedOrSupersededIntermediate = hasCompletedVersionHistory(uHC)
			} else if (!r.upgradeUsesIntermediate(ctx, hcu, uHC) || !samePayload(expectedRelease, hcu.Spec.IntermediateReleaseImage)) &&
				!isControlPlaneVersionRolloutActive(uHC, requestedImg) &&
				r.verifyControlPlaneReleaseSettled(ctx, hcu, uHC, expectedRelease) == nil {
				skippedOrSupersededIntermediate = true
			}
		}
		if upgradev1alpha1.IsUpstreamGreater(expectedVer, completedVer) || skippedOrSupersededIntermediate {
			hcu.Status.ControlPlaneStatus.StartTime = nil
			if completedVer != targetVer {
				hcu.Status.ControlPlaneStatus.Step = ""
				hcu.Status.ControlPlaneStatus.TargetReleaseImage = ""
				hcu.Status.Phase = upgradev1alpha1.PhaseUpgradingControlPlane
				hcu.Status.Message = "Saved control plane hop already passed. Re-evaluating the remaining upgrade path."
				break
			}
			expectedRelease = hcu.Spec.TargetReleaseImage
			expectedVer = targetVer
			hcu.Status.ControlPlaneStatus.Step = "Target"
			hcu.Status.ControlPlaneStatus.TargetReleaseImage = expectedRelease
		}

		// Re-aggregate CPC status filtering by expectedVer
		if err := r.aggregateControlPlaneStatus(ctx, hcu, expectedVer); err != nil {
			reqLogger.Error(err, "Failed to aggregate ControlPlaneComponent status")
		}

		// Observe guest progress and check only hard configuration/release blockers.
		// Transient UnavailableReplicas (Degraded=True), etcd/KAS pod restarts
		// (Available=False), and CVO mid-rollout transitions are expected while
		// ControlPlaneComponents are rolling out; full steady-state health is
		// enforced in verifyControlPlane before completing the hop.
		r.observeGuest(ctx, hcu, uHC)
		isInstalling, rolloutErr := r.checkControlPlaneRolloutHealth(uHC)
		if rolloutErr != nil {
			markUpgradeBlocked(hcu)
			hcu.Status.Message = fmt.Sprintf("Control Plane Rollout Blocked: %v", rolloutErr)
			metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, "", expectedVer, "ControlPlaneRolloutFailed").Inc()
			break
		}
		if isInstalling {
			hcu.Status.Phase = upgradev1alpha1.PhaseInstalling
			hcu.Status.Message = installingStatusMessage(uHC)
			break
		}

		// 2. Check ControlPlaneComponent readiness on expectedVer before steady-state completion proof
		if hcu.Status.ControlPlaneStatus.TotalComponents == 0 || hcu.Status.ControlPlaneStatus.UpgradedComponents < hcu.Status.ControlPlaneStatus.TotalComponents {
			msg := fmt.Sprintf("Waiting for Control Plane components to complete rollout to %s (%d/%d ready).", expectedVer, hcu.Status.ControlPlaneStatus.UpgradedComponents, hcu.Status.ControlPlaneStatus.TotalComponents)
			if pressure := extractManagementClusterResourcePressure(uHC); pressure != "" {
				msg += " Management cluster resource pressure: " + pressure
			}
			hcu.Status.Message = msg
			stateRequeueAfter = 10 * time.Second
			break
		}

		if err := r.verifyControlPlane(ctx, hcu, uHC, expectedRelease); err != nil {
			hcu.Status.Message = err.Error()
			stateRequeueAfter = 10 * time.Second
			break
		}
		// Control plane rollout to expectedVer is 100% verified!
		purpose := guest.WorkerEntry
		if expectedVer != targetVer {
			purpose = guest.IntermediateVerification
		}
		target, guestErr := r.guestGate(ctx, hcu, uHC, expectedRelease, guest.Policy{Purpose: purpose})
		if guestErr != nil {
			hcu.Status.Message = guestErr.Error()
			stateRequeueAfter = 10 * time.Second
			break
		}
		hcu.Status.ControlPlaneStatus.StartTime = nil
		if expectedVer != targetVer {
			// Intermediate hop verified. Advance to target release image!
			hcu.Status.Phase = upgradev1alpha1.PhaseUpgradingControlPlane
			hcu.Status.Message = fmt.Sprintf("Intermediate CP upgrade to %s verified. Proceeding with next upgrade jump.", expectedVer)
		} else {
			// Target control plane rollout completely verified!
			r.admitWorkers(hcu, target)
			hcu.Status.Phase = upgradev1alpha1.PhaseUpgradingNodePools
			hcu.Status.Message = "Hosted Control Plane upgrade successfully verified. Initiating sequential NodePool rollouts."
		}

	case upgradev1alpha1.PhaseUpgradingNodePools:
		// Execute sequential NodePool Rollouts based on Priority Label Groups
		requeue, dur, err := r.reconcileNodePools(ctx, hcu, uHC)
		if err != nil {
			reqLogger.Error(err, "Failed to reconcile NodePools")
			markUpgradeBlocked(hcu)
			hcu.Status.Message = fmt.Sprintf("NodePool upgrade blocked: %v", err)
			metricFailedTotal.WithLabelValues(hcu.Namespace, hcu.Name, "", "", "NodePoolRolloutFailed").Inc()
			break
		}

		if requeue {
			stateRequeueAfter = dur
		}

	case upgradev1alpha1.PhaseCompleted:
		if _, err := r.reconcileConfigSnapshots(ctx, hcu, true); err != nil {
			return ctrl.Result{}, err
		}
		hcu.Status.Message = "All upgrade steps successfully verified and completed."
		if hcu.Status.CompletionTime == nil {
			now := metav1.NewTime(r.now())
			hcu.Status.CompletionTime = &now
		}

	}
	if hcu.Status.Phase == upgradev1alpha1.PhaseBlocked {
		stateRequeueAfter = 30 * time.Second
	} else {
		hcu.Status.PhaseBeforeBlock = ""
	}
	if !quiescenceBlocked {
		clearStalePreActuationQuiescenceBlockers(hcu, r.now())
	}

	// Update GitOps standard conditions
	r.updateConditions(hcu)

	// Expose standard phase, overall duration and step-level duration metrics
	r.exposePhaseMetrics(ctx, hcu, uHC)

	// Update status if any field changed
	if !reflect.DeepEqual(originalStatus, &hcu.Status) {
		err = r.persistUpgradeStatus(ctx, hcu)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	// Elapsed gauges and log observations cannot rely on status events during a stall.
	if hcu.Status.Phase != upgradev1alpha1.PhaseCompleted && (stateRequeueAfter <= 0 || stateRequeueAfter > 30*time.Second) {
		stateRequeueAfter = 30 * time.Second
	}
	return ctrl.Result{RequeueAfter: stateRequeueAfter}, nil
}

// updateConditions populates standard Kubernetes / GitOps conditions (Ready, Progressing, Failing)
func (r *HostedClusterUpgradeReconciler) updateConditions(hcu *upgradev1alpha1.HostedClusterUpgrade) {
	hcu.Status.ObservedGeneration = hcu.Generation
	hcu.Status.TargetReleaseSummary = upgradev1alpha1.FormatShortReleaseImage(hcu.Spec.TargetReleaseImage)
	now := metav1.NewTime(r.now())
	// Ready Condition
	readyCond := metav1.Condition{
		Type:               "Ready",
		ObservedGeneration: hcu.Generation,
		Status:             metav1.ConditionFalse,
		Reason:             string(hcu.Status.Phase),
		Message:            hcu.Status.Message,
		LastTransitionTime: now,
	}
	if hcu.Status.Phase == upgradev1alpha1.PhaseCompleted {
		readyCond.Status = metav1.ConditionTrue
		readyCond.Reason = "UpgradeCompleted"
	}

	// Progressing Condition
	progressingCond := metav1.Condition{
		Type:               "Progressing",
		ObservedGeneration: hcu.Generation,
		Status:             metav1.ConditionFalse,
		Reason:             string(hcu.Status.Phase),
		Message:            hcu.Status.Message,
		LastTransitionTime: now,
	}
	switch hcu.Status.Phase {
	case upgradev1alpha1.PhaseUpgradingControlPlane,
		upgradev1alpha1.PhaseVerifyingControlPlane,
		upgradev1alpha1.PhaseUpgradingNodePools,
		upgradev1alpha1.PhasePendingSchedule,
		upgradev1alpha1.PhaseInstalling,
		upgradev1alpha1.PhasePreflightChecks:
		progressingCond.Status = metav1.ConditionTrue
		progressingCond.Reason = "UpgradeProgressing"
	}

	// Failing Condition
	failingCond := metav1.Condition{
		Type:               "Failing",
		ObservedGeneration: hcu.Generation,
		Status:             metav1.ConditionFalse,
		Reason:             string(hcu.Status.Phase),
		Message:            hcu.Status.Message,
		LastTransitionTime: now,
	}
	if hcu.Status.Phase == upgradev1alpha1.PhaseBlocked {
		failingCond.Status = metav1.ConditionTrue
		failingCond.Reason = "UpgradeBlocked"
	}

	meta.SetStatusCondition(&hcu.Status.Conditions, readyCond)
	meta.SetStatusCondition(&hcu.Status.Conditions, progressingCond)
	meta.SetStatusCondition(&hcu.Status.Conditions, failingCond)
}

const (
	workerLocksFinalizer = "upgrade.huc.0xshift.dev/worker-locks"
	workerLockOwner      = "upgrade.huc.0xshift.dev/worker-lock-owner"
	workerLockOriginal   = "upgrade.huc.0xshift.dev/worker-lock-original-pause"
)

// nodePoolPause reads the effective user pause, not the temporary coordinator lock.
// JSON null preserves absence separately from an explicitly empty string.
func nodePoolPause(np *unstructured.Unstructured, hcu *upgradev1alpha1.HostedClusterUpgrade) (*string, bool, error) {
	value, found, err := unstructured.NestedString(np.Object, "spec", "pausedUntil")
	if err != nil {
		return nil, false, err
	}
	var pause *string
	if found {
		pause = &value
	}
	annotations := np.GetAnnotations()
	owner, locked := annotations[workerLockOwner]
	if !locked {
		return pause, false, nil
	}
	if owner != string(hcu.UID) {
		return pause, false, fmt.Errorf("NodePool %q has stale/foreign coordinator lock %s=%q (current HostedClusterUpgrade UID %q); remove upgrade.huc.0xshift.dev/worker-lock-* annotations and clear/restore spec.pausedUntil if a previous HostedClusterUpgrade CR was recreated", np.GetName(), workerLockOwner, owner, hcu.UID)
	}
	if value != "true" {
		// A user replaced our lock. Never restore over their new value.
		return pause, true, nil
	}
	if err := json.Unmarshal([]byte(annotations[workerLockOriginal]), &pause); err != nil {
		return nil, false, fmt.Errorf("NodePool %q has invalid original pause: %w", np.GetName(), err)
	}
	return pause, true, nil
}

// restoreNodePoolLock only modifies the in-memory object; callers persist it with
// the release change in one optimistic-concurrency-protected update.
func restoreNodePoolLock(np *unstructured.Unstructured, hcu *upgradev1alpha1.HostedClusterUpgrade) (bool, error) {
	pause, owned, err := nodePoolPause(np, hcu)
	if err != nil || !owned {
		return false, err
	}
	if pause == nil {
		unstructured.RemoveNestedField(np.Object, "spec", "pausedUntil")
	} else {
		_ = unstructured.SetNestedField(np.Object, *pause, "spec", "pausedUntil")
	}
	annotations := np.GetAnnotations()
	delete(annotations, workerLockOwner)
	delete(annotations, workerLockOriginal)
	delete(annotations, workerLockGeneration)
	delete(annotations, workerLockConfig)
	delete(annotations, workerLockRolloutConfig)
	np.SetAnnotations(annotations)
	return true, nil
}

// lockClusterNodePools pauses all NodePools belonging to the cluster during control plane transitions.
func (r *HostedClusterUpgradeReconciler) lockClusterNodePools(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured) error {
	uNPList, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return err
	}

	for _, item := range uNPList.Items {
		clusterRef, found, _ := unstructured.NestedString(item.Object, "spec", "clusterName")
		if found && clusterRef == hcu.Name {
			pause, owned, err := nodePoolPause(&item, hcu)
			if err != nil {
				return err
			}
			if owned {
				current, _, _ := unstructured.NestedString(item.Object, "spec", "pausedUntil")
				if current != "true" {
					return fmt.Errorf("NodePool %q coordinator lock was replaced", item.GetName())
				}
				continue
			}
			if pause != nil && strings.EqualFold(strings.TrimSpace(*pause), "true") {
				continue
			}
			if _, _, err := checkPausedState(pause, r.now()); err != nil {
				return err
			}
			if err := r.acquireWorkerLock(ctx, hcu, hc, &item, pause); err != nil {
				return err
			}
		}
	}
	return nil
}

// clearUpgradeGauges leaves historical failure counters intact.
func clearUpgradeGauges(namespace, name string) {
	clearGuestMetrics(namespace, name)
	clearMachineDrainMetrics(namespace, name)
	labels := prometheus.Labels{"namespace": namespace, "name": name}
	for _, gauge := range []*prometheus.GaugeVec{
		metricPhase, metricDuration, metricStepDuration, metricComponentReady,
		metricNodePoolBlocked, metricNodePoolRolloutRatio, metricAggregatedNodeRolloutRatio,
		metricDrainAvailable, metricDrainObservations,
	} {
		gauge.DeletePartialMatch(labels)
	}
}

// exposePhaseMetrics populates core SRE gauge values from the resulting status.
func (r *HostedClusterUpgradeReconciler) exposePhaseMetrics(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, uHC *unstructured.Unstructured) {
	exposeGuestMetrics(hcu, r.now())
	labels := prometheus.Labels{"namespace": hcu.Namespace, "name": hcu.Name}
	for _, gauge := range []*prometheus.GaugeVec{metricPhase, metricDuration, metricStepDuration} {
		gauge.DeletePartialMatch(labels)
	}
	var phaseVal float64
	switch hcu.Status.Phase {
	case upgradev1alpha1.PhaseInstalling:
		phaseVal = 1
	case upgradev1alpha1.PhasePreflightChecks, upgradev1alpha1.PhasePendingSchedule:
		phaseVal = 2
	case upgradev1alpha1.PhaseUpgradingControlPlane:
		phaseVal = 3
	case upgradev1alpha1.PhaseVerifyingControlPlane:
		phaseVal = 4
	case upgradev1alpha1.PhaseUpgradingNodePools:
		phaseVal = 5
	case upgradev1alpha1.PhaseCompleted:
		phaseVal = 6
	case upgradev1alpha1.PhaseBlocked:
		phaseVal = 7
	case upgradev1alpha1.PhasePaused:
		phaseVal = 8
	}
	currentVer := hcu.Status.InitialVersion
	if currentVer == "" && uHC != nil {
		_, currentVer = GetHostedClusterCurrentRelease(uHC)
	}
	if currentVer == "" {
		currentVer = "unknown"
	}
	targetVer, _ := upgradev1alpha1.ExtractVersion(hcu.Spec.TargetReleaseImage)
	// Read through the informer-backed client so deletion, version, and group
	// label changes refresh worker gauges and status outside active actuation.
	if pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name); err == nil {
		reqLogger := log.FromContext(ctx)
		groupRank, groupSchedules := nodePoolGroupOrder(hcu.Spec)
		syncPoolLayout := hcu.Status.Phase != upgradev1alpha1.PhaseUpgradingNodePools
		metricNodePoolBlocked.DeletePartialMatch(labels)
		metricNodePoolRolloutRatio.DeletePartialMatch(labels)
		metricAggregatedNodeRolloutRatio.DeletePartialMatch(labels)
		livePools := make(map[string]bool)
		var total, updated, ready int32
		cmDigests, digestErr := r.specPlanDigests(ctx, hcu)
		for _, np := range pools.Items {
			cluster, _, _ := unstructured.NestedString(np.Object, "spec", "clusterName")
			if cluster != hcu.Name {
				continue
			}
			livePools[np.GetName()] = true
			groupName := nodePoolGroupName(&np)
			var schedStart *metav1.Time
			if s := groupSchedules[groupName]; s != nil {
				cp := *s
				schedStart = &cp
			}
			assessment, assessmentErr := r.assessWorkerForPlan(ctx, hcu, &np, cmDigests, digestErr)
			replicas, upgraded, readyNodes := assessment.total, assessment.updated, assessment.ready
			total += replicas
			updated += upgraded
			ready += readyNodes
			if syncPoolLayout {
				foundStatus := false
				for i := range hcu.Status.NodePoolStatuses {
					status := &hcu.Status.NodePoolStatuses[i]
					if status.Name != np.GetName() {
						continue
					}
					foundStatus = true
					if status.Group != "" && status.Group != groupName {
						reqLogger.Info("Reorganized NodePool group assignment",
							"nodePool", np.GetName(),
							"previousGroup", status.Group,
							"group", groupName,
							"phase", hcu.Status.Phase)
					}
					status.Group = groupName
					status.ScheduledStart = schedStart
					if hcu.Status.Phase == upgradev1alpha1.PhaseCompleted {
						status.Drains = nil
					}
					if assessmentErr == nil {
						d, b := drainCounts(status.Drains)
						status.Nodes = upgradev1alpha1.NodeStatusSummary{
							Total:        replicas,
							Updated:      upgraded,
							Ready:        readyNodes,
							Draining:     d,
							DrainBlocked: b,
						}
					} else {
						status.Nodes.Updated = 0
					}
					// Retire recovered rollout state even when an earlier control-plane
					// gate short-circuited, but retain ownership until positive quiescence.
					if hcu.Status.Phase == upgradev1alpha1.PhasePaused ||
						(!isWorkerRolloutSummaryContext(hcu) && (status.Phase == "Blocked" || status.Phase == "Upgrading" || status.Phase == "Completed")) {
						complete := assessmentErr == nil && assessment.complete
						quiescent := complete
						if !quiescent && !isWorkerRolloutSummaryContext(hcu) {
							q, qErr := r.assessWorkerQuiescence(ctx, hcu, &np)
							quiescent = qErr == nil && q.complete
						}
						if quiescent {
							status.Phase = "WaitingForGroup"
							if complete {
								status.Phase = "Completed"
							} else if schedStart != nil && r.now().Before(schedStart.Time) {
								status.Phase = "Scheduled"
							}
							status.TargetReleaseImage = hcu.Spec.TargetReleaseImage
							status.StartTime = nil
							status.Blockers = nil
							status.Drains = nil
							status.Nodes.Draining = 0
							status.Nodes.DrainBlocked = 0
						}
					}
				}
				if !foundStatus && hcu.Status.Phase == upgradev1alpha1.PhaseCompleted && assessmentErr == nil && assessment.complete {
					reqLogger.Info("Enrolled completed NodePool into status",
						"nodePool", np.GetName(),
						"group", groupName)
					hcu.Status.NodePoolStatuses = append(hcu.Status.NodePoolStatuses, upgradev1alpha1.NodePoolUpgradeStatus{
						Name:               np.GetName(),
						Group:              groupName,
						TargetReleaseImage: hcu.Spec.TargetReleaseImage,
						ScheduledStart:     schedStart,
						Phase:              "Completed",
						Nodes:              upgradev1alpha1.NodeStatusSummary{Total: replicas, Updated: upgraded, Ready: readyNodes},
					})
				}
			}
			var blocked float64
			for _, status := range hcu.Status.NodePoolStatuses {
				if status.Name == np.GetName() && status.TargetReleaseImage == hcu.Spec.TargetReleaseImage && len(status.Blockers) > 0 {
					blocked = 1
				}
			}
			metricNodePoolBlocked.WithLabelValues(hcu.Namespace, hcu.Name, np.GetName(), currentVer, targetVer).Set(blocked)
			var ratio float64
			if replicas > 0 {
				ratio = float64(upgraded) / float64(replicas)
			}
			metricNodePoolRolloutRatio.WithLabelValues(hcu.Namespace, hcu.Name, np.GetName()).Set(ratio)
		}
		var ratio float64
		if total > 0 {
			ratio = float64(updated) / float64(total)
		}
		metricAggregatedNodeRolloutRatio.WithLabelValues(hcu.Namespace, hcu.Name).Set(ratio)
		if hcu.Status.Phase != upgradev1alpha1.PhaseUpgradingNodePools {
			var draining, drainBlocked int32
			if hcu.Status.Phase != upgradev1alpha1.PhaseCompleted {
				for _, st := range hcu.Status.NodePoolStatuses {
					if livePools[st.Name] {
						d, b := drainCounts(st.Drains)
						draining += d
						drainBlocked += b
					}
				}
			}
			hcu.Status.AggregatedNodeStatus = upgradev1alpha1.NodeStatusSummary{
				Total:        total,
				Updated:      updated,
				Ready:        ready,
				Draining:     draining,
				DrainBlocked: drainBlocked,
			}
		}
		statuses := hcu.Status.NodePoolStatuses[:0]
		for _, status := range hcu.Status.NodePoolStatuses {
			if livePools[status.Name] {
				statuses = append(statuses, status)
			}
		}
		if syncPoolLayout && len(statuses) > 1 {
			rankOf := func(group string) int {
				if r, ok := groupRank[group]; ok {
					return r
				}
				return len(groupRank)
			}
			sort.SliceStable(statuses, func(i, j int) bool {
				ri, rj := rankOf(statuses[i].Group), rankOf(statuses[j].Group)
				if ri != rj {
					return ri < rj
				}
				if statuses[i].Group != statuses[j].Group {
					return statuses[i].Group < statuses[j].Group
				}
				return statuses[i].Name < statuses[j].Name
			})
		}
		hcu.Status.NodePoolStatuses = statuses
		if hcu.Status.Phase == upgradev1alpha1.PhasePaused || hcu.Status.Phase == upgradev1alpha1.PhasePendingSchedule {
			machineDrains := r.collectClusterMachineDrains(ctx, hcu)
			var drainingSum, drainBlockedSum int32
			for i := range hcu.Status.NodePoolStatuses {
				status := &hcu.Status.NodePoolStatuses[i]
				if status.Phase == "Completed" {
					status.Drains = nil
					status.Nodes.Draining = 0
					status.Nodes.DrainBlocked = 0
					continue
				}
				status.Drains = machineDrains[status.Name]
				d, b := drainCounts(status.Drains)
				status.Nodes.Draining = d
				status.Nodes.DrainBlocked = b
				drainingSum += d
				drainBlockedSum += b
			}
			hcu.Status.AggregatedNodeStatus.Draining = drainingSum
			hcu.Status.AggregatedNodeStatus.DrainBlocked = drainBlockedSum
			active := false
			for _, status := range hcu.Status.NodePoolStatuses {
				if status.Phase == "Upgrading" || status.Phase == "Blocked" || status.StartTime != nil {
					active = true
					break
				}
			}
			if !active {
				hcu.Status.DrainDiagnostics = nil
			}
		}
	}

	useIntermediate := r.upgradeUsesIntermediate(ctx, hcu, uHC)
	var intermediateVer string
	if useIntermediate {
		intermediateVer, _ = upgradev1alpha1.ExtractVersion(hcu.Spec.IntermediateReleaseImage)
	}
	now := r.now()
	hcu.Status.NodeBlockersSummary = computeNodeBlockersSummary(hcu, now)
	exposeDrainMetrics(hcu)
	exposeMachineDrainMetrics(hcu, now)

	metricPhase.WithLabelValues(hcu.Namespace, hcu.Name, currentVer, targetVer, intermediateVer).Set(phaseVal)

	if phaseVal == 6.0 || phaseVal == 0.0 { // Completed or Idle
		metricDuration.WithLabelValues(hcu.Namespace, hcu.Name, currentVer, targetVer, intermediateVer).Set(0)
	} else if hcu.Status.StartTime != nil {
		duration := r.now().Sub(hcu.Status.StartTime.Time).Seconds()
		metricDuration.WithLabelValues(hcu.Namespace, hcu.Name, currentVer, targetVer, intermediateVer).Set(duration)
	}
	if hcu.Status.Phase == upgradev1alpha1.PhaseCompleted {
		return
	}
	cp := hcu.Status.ControlPlaneStatus
	if start := cp.StartTime; start != nil && (cp.TargetReleaseImage == hcu.Spec.TargetReleaseImage || (useIntermediate && cp.TargetReleaseImage == hcu.Spec.IntermediateReleaseImage)) {
		metricStepDuration.WithLabelValues(hcu.Namespace, hcu.Name, "ControlPlane", currentVer, targetVer).Set(r.now().Sub(start.Time).Seconds())
	}
	for _, np := range hcu.Status.NodePoolStatuses {
		if np.StartTime != nil && np.Phase != "Completed" && np.TargetReleaseImage == hcu.Spec.TargetReleaseImage {
			metricStepDuration.WithLabelValues(hcu.Namespace, hcu.Name, "NodePool-"+np.Name, currentVer, targetVer).Set(r.now().Sub(np.StartTime.Time).Seconds())
		}
	}
}

func nodePoolGroupName(np *unstructured.Unstructured) string {
	if group := np.GetLabels()["upgrade.huc.0xshift.dev/group"]; group != "" {
		return group
	}
	return "default"
}

func nodePoolGroupOrder(spec upgradev1alpha1.HostedClusterUpgradeSpec) (map[string]int, map[string]*metav1.Time) {
	ranks := make(map[string]int, len(spec.NodePoolGroups)+1)
	schedules := make(map[string]*metav1.Time, len(spec.NodePoolGroups))
	hasDefault := false
	for _, g := range spec.NodePoolGroups {
		if g.Name == "" {
			continue
		}
		if _, seen := ranks[g.Name]; !seen {
			ranks[g.Name] = len(ranks)
		}
		if g.Name == "default" {
			hasDefault = true
		}
		if g.StartAt != nil {
			t := metav1.NewTime(g.StartAt.Time)
			schedules[g.Name] = &t
		}
	}
	if !hasDefault {
		ranks["default"] = len(ranks)
	}
	return ranks, schedules
}

// reconcileNodePools fetches all associated NodePools, clusters them into priority groups, and triggers upgrades.
func (r *HostedClusterUpgradeReconciler) reconcileNodePools(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, uHC *unstructured.Unstructured) (bool, time.Duration, error) {
	reqLogger := log.FromContext(ctx)

	// Fetch associated NodePools in stable name order through the cache index.
	uNPList, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return false, 0, err
	}

	// 2. Filter NodePools belonging to our cluster
	clusterNodePools := []unstructured.Unstructured{}
	for _, item := range uNPList.Items {
		clusterRef, found, _ := unstructured.NestedString(item.Object, "spec", "clusterName")
		if found && clusterRef == hcu.Name {
			clusterNodePools = append(clusterNodePools, item)
		}
	}

	reqLogger.Info("Retrieved associated NodePools", "totalCount", len(clusterNodePools))
	cmDigests, err := r.reconcileConfigSnapshots(ctx, hcu, false)
	if err != nil {
		return false, 0, err
	}

	if len(clusterNodePools) == 0 {
		hcu.Status.DrainDiagnostics = nil
		if err := r.verifyControlPlane(ctx, hcu, uHC, hcu.Spec.TargetReleaseImage); err != nil {
			hcu.Status.Message = err.Error()
			return true, 10 * time.Second, nil
		}
		if _, err := r.guestGate(ctx, hcu, uHC, hcu.Spec.TargetReleaseImage, guest.Policy{Purpose: guest.FinalUpgradeVerification}); err != nil {
			hcu.Status.Message = err.Error()
			return true, 10 * time.Second, nil
		}
		hcu.Status.NodePoolStatuses = nil
		hcu.Status.AggregatedNodeStatus = upgradev1alpha1.NodeStatusSummary{}
		completed, err := r.completeConfigurationPlan(ctx, hcu, cmDigests)
		if err != nil {
			return false, 0, err
		}
		if !completed {
			hcu.Status.Message = "Referenced ConfigMap content changed during completion check; re-evaluating upgrade plan."
			return true, 5 * time.Second, nil
		}
		hcu.Status.Phase = upgradev1alpha1.PhaseCompleted
		hcu.Status.Message = "No NodePools associated with this HostedCluster. Upgrade complete."
		return false, 0, nil
	}

	// Calculate and assign root-level AggregatedNodeStatus
	var totalReplicasSum int32
	var updatedReplicasSum int32
	var readyReplicasSum int32

	targetReleaseImage := hcu.Spec.TargetReleaseImage
	targetVer, _ := upgradev1alpha1.ExtractVersion(targetReleaseImage)
	// A missing historical admission is recoverable from CURRENT worker-entry
	// evidence. Even a failed gate must not skip accounting for active rollouts.
	if a := hcu.Status.WorkerAdmission; a == nil || a.HostedClusterUpgradeUID != string(hcu.UID) || a.ObservedGeneration != hcu.Generation || a.PlanRevision != accessHash(hcu.Spec) || a.ReleaseRevision != accessHash(guestRelease(targetReleaseImage)) {
		if target, err := r.guestGate(ctx, hcu, uHC, targetReleaseImage, guest.Policy{Purpose: guest.WorkerEntry}); err == nil {
			r.admitWorkers(hcu, target)
		}
	}

	clearRevertedMirrorRolloutBaselines(hcu, uHC, clusterNodePools, cmDigests)
	assessments := make(map[string]workerAssessment, len(clusterNodePools))
	for _, np := range clusterNodePools {
		a, err := r.assessWorkerForPlan(ctx, hcu, &np, cmDigests, nil)
		if err != nil {
			return false, 0, err
		}
		assessments[np.GetName()] = a
		totalReplicasSum += a.total
		updatedReplicasSum += a.updated
		readyReplicasSum += a.ready
	}

	hcu.Status.AggregatedNodeStatus = upgradev1alpha1.NodeStatusSummary{
		Total:   totalReplicasSum,
		Updated: updatedReplicasSum,
		Ready:   readyReplicasSum,
	}

	// 3. Build group execution sequence and map schedules
	var groupSequence []string
	hasDefault := false
	knownGroups := map[string]bool{"default": true}
	seenGroups := make(map[string]bool)
	for _, g := range hcu.Spec.NodePoolGroups {
		if g.Name == "" || seenGroups[g.Name] {
			return false, 0, fmt.Errorf("NodePool group names must be nonempty and unique: %q", g.Name)
		}
		seenGroups[g.Name] = true
		knownGroups[g.Name] = true
		groupSequence = append(groupSequence, g.Name)
		if g.Name == "default" {
			hasDefault = true
		}
	}
	if !hasDefault {
		groupSequence = append(groupSequence, "default")
	}

	groupSchedules := make(map[string]*time.Time)
	for _, g := range hcu.Spec.NodePoolGroups {
		if g.StartAt != nil {
			t := g.StartAt.Time
			groupSchedules[g.Name] = &t
		}
	}

	// 4. Cluster NodePools by label group (defaulting to "default" if missing)
	type npContext struct {
		object      unstructured.Unstructured
		name        string
		group       string
		startAt     *time.Time
		pausedUntil string
		paused      bool
		pauseDelay  time.Duration
		pauseErr    error
		ownedLock   bool
		version     string
	}

	groupPoolsMap := make(map[string][]npContext)

	for _, np := range clusterNodePools {
		name := np.GetName()
		labels := np.GetLabels()
		groupName := "default"
		if labels != nil && labels["upgrade.huc.0xshift.dev/group"] != "" {
			groupName = labels["upgrade.huc.0xshift.dev/group"]
		}
		if !knownGroups[groupName] {
			return false, 0, fmt.Errorf("NodePool %q references unknown group %q; add it to spec.nodePoolGroups or change the pool label", name, groupName)
		}

		pUntil, _, _ := unstructured.NestedString(np.Object, "spec", "pausedUntil")
		userPause, ownedLock, pauseErr := nodePoolPause(&np, hcu)
		paused, pauseDelay, parseErr := checkPausedState(userPause, r.now())
		if pauseErr == nil {
			pauseErr = parseErr
		}
		version, _, _ := unstructured.NestedString(np.Object, "status", "version")

		startAt := groupSchedules[groupName]

		c := npContext{
			object:      np,
			name:        name,
			group:       groupName,
			startAt:     startAt,
			pausedUntil: pUntil,
			paused:      paused,
			pauseDelay:  pauseDelay,
			pauseErr:    pauseErr,
			ownedLock:   ownedLock,
			version:     version,
		}

		reqLogger.Info("Parsed NodePool schema info", "name", name, "group", groupName, "pausedUntil", pUntil, "version", version)
		groupPoolsMap[groupName] = append(groupPoolsMap[groupName], c)
	}
	// Enroll newly observed pools before releasing any group. An already running
	// external rollout is not cancelled by writing a lock, and must not be queued
	// as if it were idle. Unknown evidence is conservatively outstanding work.
	externalWork := make(map[string]string)
	settledPriorConfig := make(map[string]bool)
	cpPrerequisiteErr := r.verifyControlPlane(ctx, hcu, uHC, targetReleaseImage)
	for group, pools := range groupPoolsMap {
		for i := range pools {
			np := &pools[i]
			started := false
			for _, previous := range hcu.Status.NodePoolStatuses {
				if previous.Name == np.name && previous.Phase != "Completed" && (previous.StartTime != nil || previous.Phase == "Upgrading") {
					started = true
				}
			}
			if assessments[np.name].complete {
				continue
			}
			if started {
				npSpecRelease, _, _ := unstructured.NestedString(np.object.Object, "spec", "release", "image")
				desiredConfig, desiredTuningConfig, configComplete := upgradev1alpha1.ResolveNodePoolSnapshotConfig(hcu.Name, hcu.Spec, group, np.name, cmDigests)
				needsConfigUpdate := !configComplete || npConfigNeedsUpdate(&np.object, desiredConfig, desiredTuningConfig)
				if npSpecRelease != targetReleaseImage || !needsConfigUpdate || np.pauseErr != nil {
					continue
				}
				q, err := r.assessWorkerQuiescence(ctx, hcu, &np.object)
				if err != nil {
					return false, 0, err
				}
				if !q.complete {
					continue
				}
				settledPriorConfig[np.name] = true
			} else {
				if np.pauseErr != nil {
					externalWork[np.name] = np.pauseErr.Error()
					continue
				}
				q, err := r.assessWorkerQuiescence(ctx, hcu, &np.object)
				if err != nil {
					return false, 0, err
				}
				if !q.complete {
					externalWork[np.name] = q.reason
					continue
				}
			}
			if cpPrerequisiteErr == nil && !np.ownedLock && !strings.EqualFold(strings.TrimSpace(np.pausedUntil), "true") {
				pause, _, _ := nodePoolPause(&np.object, hcu)
				if err := r.acquireWorkerLock(ctx, hcu, uHC, &np.object, pause); err != nil {
					var failure *guest.Failure
					if errors.As(err, &failure) {
						np.pauseErr = err
						continue
					}
					return false, 0, err
				}
				np.ownedLock, np.pausedUntil = true, "true"
			}
		}
		groupPoolsMap[group] = pools
	}

	hcuStatuses := make([]upgradev1alpha1.NodePoolUpgradeStatus, len(clusterNodePools))
	previousStatuses := hcu.Status.NodePoolStatuses
	i := 0
	for _, group := range groupSequence {
		for _, np := range groupPoolsMap[group] {
			hcuStatuses[i].Name = np.name
			for _, previous := range previousStatuses {
				if previous.Name == np.name {
					if previous.Group != "" && previous.Group != group {
						reqLogger.Info("Reorganized NodePool group assignment",
							"nodePool", np.name,
							"previousGroup", previous.Group,
							"group", group,
							"phase", hcu.Status.Phase)
					}
					hcuStatuses[i] = previous
					break
				}
			}
			i++
		}
	}
	// Keep successful actuation timestamps even if a later pool update fails.
	hcu.Status.NodePoolStatuses = hcuStatuses
	idx := 0

	concurrency := 1
	if hcu.Spec.RolloutPolicy != nil && hcu.Spec.RolloutPolicy.MaxParallelNodePools > 0 {
		concurrency = int(hcu.Spec.RolloutPolicy.MaxParallelNodePools)
	}
	// A pause stops reconciliation, not the upstream rollout. Reserve slots for
	// all unfinished work, including older plans and pools outside the active group.
	reserved := make(map[string]bool)
	oldWork := make(map[string]string)
	activeUpgrades := 0
	for _, pools := range groupPoolsMap {
		for _, np := range pools {
			done := assessments[np.name].complete
			started := false
			image, _, _ := unstructured.NestedString(np.object.Object, "spec", "release", "image")
			for _, previous := range previousStatuses {
				if previous.Name != np.name || previous.Phase == "Completed" {
					continue
				}
				started = previous.StartTime != nil || previous.Phase == "Upgrading"
				if started && previous.TargetReleaseImage != "" && (previous.TargetReleaseImage != targetReleaseImage || image != targetReleaseImage) {
					a, err := r.assessWorkerQuiescence(ctx, hcu, &np.object)
					if err != nil {
						return false, 0, err
					}
					done = a.complete || assessments[np.name].complete
					if !done {
						oldWork[np.name] = a.reason
					}
				}
			}
			if settledPriorConfig[np.name] {
				started = false
			}
			if !done && (started || externalWork[np.name] != "" || (image == targetReleaseImage && !np.ownedLock && !np.paused)) {
				reserved[np.name] = true
				activeUpgrades++
			}
		}
	}
	hasOldWork := false
	for _, outstanding := range oldWork {
		hasOldWork = hasOldWork || outstanding != ""
	}
	hasExternalWork := len(externalWork) > 0

	groupUpgradeTriggered := false
	pauseBlocked := false
	var shortestRequeue time.Duration
	allCompleted := true
	priorGroupsCompleted := true

	for _, grpName := range groupSequence {
		pools := groupPoolsMap[grpName]
		if len(pools) == 0 {
			continue // No NodePools assigned to this group in active cluster
		}

		groupCompleted := true

		reqLogger.Info("Processing NodePool group", "group", grpName, "concurrency", concurrency, "activeUpgrades", activeUpgrades, "poolsCount", len(pools))

		for _, np := range pools {
			startTime := hcuStatuses[idx].StartTime
			statusTarget := targetReleaseImage
			if externalWork[np.name] != "" {
				statusTarget, _, _ = unstructured.NestedString(np.object.Object, "spec", "release", "image")
			}
			if oldWork[np.name] != "" {
				statusTarget = hcuStatuses[idx].TargetReleaseImage
			}
			if oldWork[np.name] == "" && hcuStatuses[idx].TargetReleaseImage != targetReleaseImage {
				startTime = nil
			}
			if settledPriorConfig[np.name] {
				startTime = nil
				if hcuStatuses[idx].BaselineRolloutConfig == "" {
					hcuStatuses[idx].ConfigRollout = false
				}
			}
			assessment := assessments[np.name]
			replicas, updatedReplicas, readyReplicas := assessment.total, assessment.updated, assessment.ready

			npSpecRelease, _, _ := unstructured.NestedString(np.object.Object, "spec", "release", "image")
			var npVer string
			if np.version != "" {
				npVer, _ = upgradev1alpha1.ExtractVersion(np.version)
			} else if npSpecRelease != "" {
				npVer, _ = upgradev1alpha1.ExtractVersion(npSpecRelease)
			}

			var phase string
			var blockers []string

			// Re-run preflight checks immediately before triggering upgrades
			preflightErr := r.verifyControlPlane(ctx, hcu, uHC, targetReleaseImage)

			reqLogger.Info("Evaluating NodePool specs", "name", np.name, "group", grpName, "npVer", npVer, "targetVer", targetVer, "pausedUntil", np.pausedUntil)

			desiredConfig, desiredTuningConfig, configComplete := upgradev1alpha1.ResolveNodePoolSnapshotConfig(hcu.Name, hcu.Spec, grpName, np.name, cmDigests)
			needsConfigUpdate := !configComplete || npConfigNeedsUpdate(&np.object, desiredConfig, desiredTuningConfig)

			// Completion requires the expected version, desired config, and every desired node updated and ready.
			isUpgraded := assessment.complete && !needsConfigUpdate

			if np.pauseErr != nil {
				pauseBlocked = true
				phase = "Blocked"
				blockers = append(blockers, np.pauseErr.Error())
				groupCompleted = false
			} else if reason := externalWork[np.name]; reason != "" {
				phase = "Blocked"
				blockers = append(blockers, sanitizeDrainText("Externally started or unproven worker rollout is outstanding; waiting for positive quiescence: "+reason, 480))
				groupCompleted = false
			} else if reason := oldWork[np.name]; reason != "" {
				phase = "Blocked"
				blockers = append(blockers, sanitizeDrainText("Previous worker target still outstanding; waiting for authoritative completion before changing plans: "+reason, 480))
				groupCompleted = false
			} else if isUpgraded {
				if np.ownedLock {
					if preflightErr != nil {
						startTime = nil
						phase = "Completed"
						blockers = append(blockers, fmt.Sprintf("Lock release waiting for management prerequisite: %v", preflightErr))
						groupCompleted = false
						goto recordPoolStatus
					}
					if _, err := r.guestGate(ctx, hcu, uHC, targetReleaseImage, guest.Policy{Purpose: guest.WorkerGuard}); err != nil {
						// Completion proof survives guest failure; only lock release waits.
						startTime = nil
						phase = "Completed"
						blockers = append(blockers, err.Error())
						groupCompleted = false
						goto recordPoolStatus
					}
				}
				if changed, err := restoreNodePoolLock(&np.object, hcu); err != nil {
					return false, 0, err
				} else if changed {
					if err := r.Update(ctx, &np.object); err != nil {
						return false, 0, err
					}
				}
				startTime = nil
				hcuStatuses[idx].ConfigRollout = false
				hcuStatuses[idx].BaselineRolloutConfig = ""
				hcuStatuses[idx].BaselineMirrorHash = ""
				phase = "Completed"
				reqLogger.Info("NodePool upgrade already complete", "name", np.name)
			} else if np.paused {
				pauseBlocked = true
				phase = "Blocked"
				groupCompleted = false
				message := "NodePool independently paused indefinitely"
				if np.pauseDelay > 0 {
					message = fmt.Sprintf("NodePool independently paused; resumes in %s", np.pauseDelay.Round(time.Second))
					if shortestRequeue == 0 || np.pauseDelay < shortestRequeue {
						shortestRequeue = np.pauseDelay
					}
				}
				blockers = append(blockers, message)
			} else if preflightErr != nil {
				phase = "Blocked"
				blockers = append(blockers, fmt.Sprintf("Cluster health degraded: %v", preflightErr))
				groupCompleted = false
			} else if !priorGroupsCompleted {
				if reserved[np.name] && npSpecRelease == targetReleaseImage && !np.ownedLock && !np.paused {
					// Keep reporting Upgrading while an already-delegated rollout in this
					// later group finishes before yielding to the re-opened earlier group.
					phase = "Upgrading"
					if assessment.reason != "" {
						blockers = append(blockers, assessment.reason)
					}
				} else {
					// Prior group is not yet completed. Hold queue.
					phase = "WaitingForGroup"
				}
				groupCompleted = false
			} else {
				// Evaluate StartAt schedule
				now := r.now()
				if np.startAt != nil && now.Before(*np.startAt) {
					phase = "Scheduled"
					groupCompleted = false

					requeueDur := np.startAt.Sub(now)
					if shortestRequeue == 0 || requeueDur < shortestRequeue {
						shortestRequeue = requeueDur
					}
				} else {
					// Schedule is open. Trigger Upgrade (subject to concurrency limits or existing in-flight upgrades)
					isAlreadyUpgrading := reserved[np.name] && npSpecRelease == targetReleaseImage && (!needsConfigUpdate || (!hasOldWork && !hasExternalWork))
					needsActuation := npSpecRelease != targetReleaseImage || np.ownedLock || needsConfigUpdate

					if isAlreadyUpgrading || (!hasOldWork && !hasExternalWork && activeUpgrades < concurrency) {
						phase = "Upgrading"
						groupCompleted = false

						reqLogger.Info("Diagnostic compare values", "name", np.name, "npSpecRelease", npSpecRelease, "targetRelease", targetReleaseImage)

						if needsActuation {
							target, err := r.guestGate(ctx, hcu, uHC, targetReleaseImage, guest.Policy{Purpose: guest.WorkerGuard})
							if err != nil {
								phase = "Blocked"
								blockers = append(blockers, err.Error())
								goto recordPoolStatus
							}
							r.admitWorkers(hcu, target)
							actuated := npSpecRelease != targetReleaseImage || np.pausedUntil == "true" || needsConfigUpdate
							reqLogger.Info("Triggering upgrade rollout on NodePool", "name", np.name, "targetImage", targetReleaseImage)
							_ = unstructured.SetNestedField(np.object.Object, targetReleaseImage, "spec", "release", "image")
							if !configComplete {
								return false, 0, fmt.Errorf("incomplete ConfigMap snapshot digests for NodePool %q", np.name)
							}
							applyNodePoolDesiredConfig(&np.object, desiredConfig, desiredTuningConfig)
							prevPoolStatus := hcuStatuses[idx]
							if needsConfigUpdate {
								hcuStatuses[idx].ConfigRollout = true
							}
							var preActuationSched *metav1.Time
							if np.startAt != nil {
								t := metav1.NewTime(*np.startAt)
								preActuationSched = &t
							}
							var preActuationBlockers []string
							if assessment.reason != "" {
								preActuationBlockers = append(preActuationBlockers, assessment.reason)
							}
							hcuStatuses[idx] = upgradev1alpha1.NodePoolUpgradeStatus{
								StartTime:             startTime,
								Name:                  np.name,
								Group:                 grpName,
								TargetReleaseImage:    statusTarget,
								ScheduledStart:        preActuationSched,
								Phase:                 phase,
								BaselineRolloutConfig: hcuStatuses[idx].BaselineRolloutConfig,
								BaselineMirrorHash:    hcuStatuses[idx].BaselineMirrorHash,
								ConfigRollout:         hcuStatuses[idx].ConfigRollout,
								Nodes: upgradev1alpha1.NodeStatusSummary{
									Total:   replicas,
									Updated: updatedReplicas,
									Ready:   readyReplicas,
								},
								Blockers: preActuationBlockers,
							}
							// Record proof requirements and Upgrading ownership before delegating
							// a rollout so a lost post-write status update never strands or misclassifies it.
							if err := r.persistUpgradeStatus(ctx, hcu); err != nil {
								return false, 0, err
							}
							if _, err := restoreNodePoolLock(&np.object, hcu); err != nil {
								return false, 0, err
							}
							err = r.Update(ctx, &np.object)
							if err != nil {
								hcuStatuses[idx] = prevPoolStatus
								return false, 0, err
							}
							if actuated {
								groupUpgradeTriggered = true
								if !reserved[np.name] {
									activeUpgrades++
									reserved[np.name] = true
								}
								if startTime == nil {
									now := metav1.NewTime(r.now())
									startTime = &now
								}
							}
						}

						if assessment.reason != "" {
							blockers = append(blockers, assessment.reason)
						}
					} else {
						// Concurrency throttled. Wait in queue.
						phase = "WaitingForConcurrency"
						groupCompleted = false
					}
				}
			}

		recordPoolStatus:
			var schedStart *metav1.Time
			if np.startAt != nil {
				t := metav1.NewTime(*np.startAt)
				schedStart = &t
			}

			hcuStatuses[idx] = upgradev1alpha1.NodePoolUpgradeStatus{
				StartTime:             startTime,
				Name:                  np.name,
				Group:                 grpName,
				TargetReleaseImage:    statusTarget,
				ScheduledStart:        schedStart,
				Phase:                 phase,
				BaselineRolloutConfig: hcuStatuses[idx].BaselineRolloutConfig,
				BaselineMirrorHash:    hcuStatuses[idx].BaselineMirrorHash,
				ConfigRollout:         hcuStatuses[idx].ConfigRollout,
				Nodes: upgradev1alpha1.NodeStatusSummary{
					Total:   replicas,
					Updated: updatedReplicas,
					Ready:   readyReplicas,
				},
				Blockers: blockers,
			}
			idx++
		}

		if !groupCompleted {
			priorGroupsCompleted = false
			allCompleted = false
		}
	}

	hcu.Status.NodePoolStatuses = hcuStatuses
	// Diagnostics are best-effort and run only after rollout actions, once per cluster.
	r.refreshDrainDiagnostics(ctx, hcu)
	machineDrainsByPool := r.collectClusterMachineDrains(ctx, hcu)
	now := r.now()
	var drainingSum, drainBlockedSum int32
	for i := range hcu.Status.NodePoolStatuses {
		pool := &hcu.Status.NodePoolStatuses[i]
		if pool.Phase == "Completed" {
			continue
		}
		pool.Drains = machineDrainsByPool[pool.Name]
		dCount, bCount := drainCounts(pool.Drains)
		pool.Nodes.Draining = dCount
		pool.Nodes.DrainBlocked = bCount
		drainingSum += dCount
		drainBlockedSum += bCount
		for _, d := range pool.Drains {
			if d.Blocked {
				pool.Blockers = append(pool.Blockers, formatMachineDrainBlocker(d, now))
			}
		}
	}
	hcu.Status.AggregatedNodeStatus.Draining = drainingSum
	hcu.Status.AggregatedNodeStatus.DrainBlocked = drainBlockedSum
	hcu.Status.NodeBlockersSummary = computeNodeBlockersSummary(hcu, now)
	if allCompleted {
		if err := r.verifyControlPlane(ctx, hcu, uHC, targetReleaseImage); err != nil {
			hcu.Status.Message = err.Error()
			return true, 10 * time.Second, nil
		}
		if _, err := r.guestGate(ctx, hcu, uHC, targetReleaseImage, guest.Policy{Purpose: guest.FinalUpgradeVerification}); err != nil {
			hcu.Status.Message = "NodePools complete; " + err.Error()
			return true, 10 * time.Second, nil
		}
		completed, err := r.completeConfigurationPlan(ctx, hcu, cmDigests)
		if err != nil {
			return false, 0, err
		}
		if !completed {
			hcu.Status.Message = "Referenced ConfigMap content changed during completion check; re-evaluating worker configuration."
			return true, 5 * time.Second, nil
		}
		hcu.Status.Phase = upgradev1alpha1.PhaseCompleted
		hcu.Status.NodeBlockersSummary = "None"
		hcu.Status.Message = "All worker NodePools successfully upgraded and verified on target version."
		return false, 0, nil
	}

	// Update status message with active scheduler/rollout telemetry
	if shortestRequeue > 0 {
		hcu.Status.Message = fmt.Sprintf("Worker upgrades waiting. Next schedule or user pause expires in %s.", shortestRequeue.Round(time.Second).String())
		if shortestRequeue > 30*time.Second {
			shortestRequeue = 30 * time.Second
		}
		return true, shortestRequeue, nil
	}

	hcu.Status.Message = summarizeActiveWorkerMessage(hcu, pauseBlocked, now)
	if groupUpgradeTriggered {
		return true, time.Second * 5, nil // Requeue quickly to observe the unpause
	}

	return true, 30 * time.Second, nil
}

// checkPausedState evaluates if the coordinator is paused (indefinitely or timed).
func checkPausedState(pausedUntil *string, now time.Time) (bool, time.Duration, error) {
	if pausedUntil == nil || *pausedUntil == "" {
		return false, 0, nil
	}

	pStr := strings.TrimSpace(*pausedUntil)
	if strings.EqualFold(pStr, "true") {
		return true, 0, nil
	}
	if strings.EqualFold(pStr, "false") {
		return false, 0, nil
	}

	// Try to parse RFC3339 timestamp
	t, err := time.Parse(time.RFC3339, pStr)
	if err != nil {
		return false, 0, fmt.Errorf("unable to parse RFC3339 timestamp '%s': %v", pStr, err)
	}

	if t.After(now) {
		return true, t.Sub(now), nil
	}

	return false, 0, nil
}

// SetupWithManager sets up the controller with the Manager and registers our event-driven watches.
func (r *HostedClusterUpgradeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return r.setupWithManager(mgr, "hostedclusterupgrade")
}

// A separate registration name lets component tests run the identical watch
// wiring alongside the suite's manager without disabling name validation.
func (r *HostedClusterUpgradeReconciler) setupWithManager(mgr ctrl.Manager, name string) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &upgradev1alpha1.HostedClusterUpgrade{}, controlPlaneNamespaceField, func(obj client.Object) []string {
		return []string{WorkerControlPlaneNamespace(obj.GetNamespace(), obj.GetName())}
	}); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &upgradev1alpha1.HostedClusterUpgrade{}, sourceConfigMapField, sourceConfigMapIndex); err != nil {
		return err
	}
	uCPC := &unstructured.Unstructured{}
	uCPC.SetGroupVersionKind(gvkCPC)

	uHC := &unstructured.Unstructured{}
	uHC.SetGroupVersionKind(gvkHC)

	uNP := &unstructured.Unstructured{}
	uNP.SetGroupVersionKind(gvkNP)
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), uNP, nodePoolClusterField, nodePoolClusterIndex); err != nil {
		return err
	}
	uHCP := &unstructured.Unstructured{}
	uHCP.SetGroupVersionKind(gvkHCP)
	uMD := &unstructured.Unstructured{}
	uMD.SetGroupVersionKind(gvkMachineDeployment)
	uMS := &unstructured.Unstructured{}
	uMS.SetGroupVersionKind(gvkMachineSet)
	uMachine := &unstructured.Unstructured{}
	uMachine.SetGroupVersionKind(gvkMachine)

	return ctrl.NewControllerManagedBy(mgr).Named(name).
		For(&upgradev1alpha1.HostedClusterUpgrade{}, builder.WithPredicates(upgradeEventPredicate)).
		Watches(uHCP, handler.EnqueueRequestsFromMapFunc(r.mapCPCToHostedClusterUpgrade)).
		Watches(uMD, handler.EnqueueRequestsFromMapFunc(r.mapWorkerToHostedClusterUpgrade)).
		Watches(uMS, handler.EnqueueRequestsFromMapFunc(r.mapWorkerToHostedClusterUpgrade)).
		Watches(
			uMachine,
			handler.EnqueueRequestsFromMapFunc(r.mapWorkerToHostedClusterUpgrade),
			builder.WithPredicates(machineDrainPredicate),
		).
		Watches(
			uCPC,
			handler.EnqueueRequestsFromMapFunc(r.mapCPCToHostedClusterUpgrade),
			builder.WithPredicates(statusChangePredicate),
		).
		Watches(
			uHC,
			handler.EnqueueRequestsFromMapFunc(r.mapHostedClusterToHostedClusterUpgrade),
		).
		Watches(
			uNP,
			handler.EnqueueRequestsFromMapFunc(r.mapNodePoolToHostedClusterUpgrade),
		).
		Watches(
			&metav1.PartialObjectMetadata{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}},
			handler.EnqueueRequestsFromMapFunc(r.mapConfigMapToHostedClusterUpgrade),
			builder.OnlyMetadata,
			builder.WithPredicates(sourceConfigMapPredicate),
		).
		// A slow guest must not occupy the only fleet worker. The workqueue
		// still serializes reconciliations for each individual HCU key.
		WithOptions(controlleroptions.Options{MaxConcurrentReconciles: 2}).
		Complete(r)
}

// mapHostedClusterToHostedClusterUpgrade maps HostedCluster events to the parent HostedClusterUpgrade.
func (r *HostedClusterUpgradeReconciler) mapHostedClusterToHostedClusterUpgrade(ctx context.Context, obj client.Object) []reconcile.Request {
	targetNamespace := strings.Trim(strings.TrimSpace(r.HostedClusterNamespace), "\"'")
	if targetNamespace != "" && obj.GetNamespace() != targetNamespace {
		return nil
	}
	return []reconcile.Request{
		{
			NamespacedName: client.ObjectKey{
				Namespace: obj.GetNamespace(),
				Name:      obj.GetName(),
			},
		},
	}
}

// mapNodePoolToHostedClusterUpgrade maps NodePool events to the parent HostedClusterUpgrade using spec.clusterName.
func (r *HostedClusterUpgradeReconciler) mapNodePoolToHostedClusterUpgrade(ctx context.Context, obj client.Object) []reconcile.Request {
	targetNamespace := strings.Trim(strings.TrimSpace(r.HostedClusterNamespace), "\"'")
	if targetNamespace != "" && obj.GetNamespace() != targetNamespace {
		return nil
	}
	uObj, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	clusterName, found, _ := unstructured.NestedString(uObj.Object, "spec", "clusterName")
	if !found || clusterName == "" {
		return nil
	}
	return []reconcile.Request{
		{
			NamespacedName: client.ObjectKey{
				Namespace: obj.GetNamespace(),
				Name:      clusterName,
			},
		},
	}
}

// mapCPCToHostedClusterUpgrade reverses the normalized namespace using actual upgrades.
func (r *HostedClusterUpgradeReconciler) mapCPCToHostedClusterUpgrade(ctx context.Context, obj client.Object) []reconcile.Request {
	upgrades := &upgradev1alpha1.HostedClusterUpgradeList{}
	opts := []client.ListOption{client.MatchingFields{controlPlaneNamespaceField: obj.GetNamespace()}}
	targetNamespace := strings.Trim(strings.TrimSpace(r.HostedClusterNamespace), "\"'")
	if targetNamespace != "" {
		opts = append(opts, client.InNamespace(targetNamespace))
	}
	if err := r.List(ctx, upgrades, opts...); err != nil {
		log.FromContext(ctx).Error(err, "Unable to route control-plane event", "namespace", obj.GetNamespace())
		return nil
	}
	requests := make([]reconcile.Request, 0, len(upgrades.Items))
	for _, upgrade := range upgrades.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&upgrade)})
	}
	return requests
}

// statusChangePredicate filters out non-status mutations on ControlPlaneComponent resources.
var statusChangePredicate = predicate.Funcs{
	UpdateFunc: func(e event.UpdateEvent) bool {
		oldObj, okOld := e.ObjectOld.(*unstructured.Unstructured)
		newObj, okNew := e.ObjectNew.(*unstructured.Unstructured)
		if !okOld || !okNew {
			return false
		}

		// Extract status structures
		oldStatus, foundOld, _ := unstructured.NestedFieldCopy(oldObj.Object, "status")
		newStatus, foundNew, _ := unstructured.NestedFieldCopy(newObj.Object, "status")
		if !foundOld || !foundNew {
			return true // Reconcile if missing to be safe
		}

		// Deep compare the status subresources
		return !reflect.DeepEqual(oldStatus, newStatus)
	},
	CreateFunc: func(e event.CreateEvent) bool {
		return true
	},
	DeleteFunc: func(e event.DeleteEvent) bool {
		return true
	},
}

// GetHostedClusterCurrentRelease extracts the current release image and semantic version from HostedCluster status or spec.
func GetHostedClusterCurrentRelease(uHC *unstructured.Unstructured) (string, string) {
	return upgradev1alpha1.GetHostedClusterCurrentRelease(uHC)
}

// GetNodePoolNodeCounts returns observed population, target-version nodes and
// target-ready nodes. CAPI desired replicas must additionally gate completion.
func GetNodePoolNodeCounts(np *unstructured.Unstructured, targetReleaseImage string) (int32, int32, int32) {
	// HyperShift copies AvailableReplicas here, not the total machine population.
	totalReplicas, _, _ := unstructured.NestedInt64(np.Object, "status", "replicas")
	desiredReplicas, desired, _ := unstructured.NestedInt64(np.Object, "spec", "replicas")
	if desired && desiredReplicas > totalReplicas {
		totalReplicas = desiredReplicas
	}
	if !desired && totalReplicas == 0 {
		// Missing status is not evidence of an intentionally scaled-to-zero pool.
		totalReplicas = 1
	}

	targetVer, err := upgradev1alpha1.ExtractVersion(targetReleaseImage)

	var updatedSum int32
	var readySum int32
	var population int64

	nodeVersions, found, _ := unstructured.NestedSlice(np.Object, "status", "nodesInfo", "nodeVersions")
	if found {
		for _, item := range nodeVersions {
			vMap, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			ocpVer, _ := vMap["ocpVersion"].(string)
			rCount, _, _ := unstructured.NestedInt64(vMap, "readyNodeCount")
			uCount, _, _ := unstructured.NestedInt64(vMap, "unreadyNodeCount")

			population += rCount + uCount

			if err == nil && ocpVer != "" {
				extractedOcpVer, errExt := upgradev1alpha1.ExtractVersion(ocpVer)
				if errExt == nil && extractedOcpVer == targetVer {
					updatedSum += int32(rCount + uCount)
					readySum += int32(rCount)
				}
			}
		}
	}

	if population > totalReplicas {
		totalReplicas = population
	}
	return int32(totalReplicas), updatedSum, readySum
}

func hasCompletedVersionHistory(uHC *unstructured.Unstructured) bool {
	history, foundHist, _ := unstructured.NestedSlice(uHC.Object, "status", "version", "history")
	if !foundHist {
		return false
	}
	for _, item := range history {
		hMap, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		if state, _ := hMap["state"].(string); state == "Completed" {
			return true
		}
	}
	return false
}

// checkControlPlaneRolloutHealth checks whether the cluster is still in initial
// installation or has a non-transient configuration/release/pause condition that
// prevents an in-flight control plane rollout from progressing. Transient
// UnavailableReplicas (Degraded=True) and component restarts (Available=False)
// are normal during control plane rollouts and are verified at completion instead.
func (r *HostedClusterUpgradeReconciler) checkControlPlaneRolloutHealth(uHC *unstructured.Unstructured) (bool, error) {
	if !hasCompletedVersionHistory(uHC) {
		return true, nil
	}
	conds, foundConds, _ := unstructured.NestedSlice(uHC.Object, "status", "conditions")
	if !foundConds {
		return false, nil
	}
	for _, c := range conds {
		condMap, ok := c.(map[string]interface{})
		if !ok {
			continue
		}
		cType, _ := condMap["type"].(string)
		cStatus, _ := condMap["status"].(string)
		cMsg, _ := condMap["message"].(string)
		if cStatus != "False" {
			continue
		}
		switch cType {
		case "ValidHostedControlPlaneConfiguration":
			return false, fmt.Errorf("HostedCluster has invalid control plane configuration: %s", cMsg)
		case "ValidConfiguration":
			return false, fmt.Errorf("HostedCluster has invalid configuration: %s", cMsg)
		case "SupportedHostedCluster":
			return false, fmt.Errorf("HostedCluster configuration is unsupported: %s", cMsg)
		case "ValidReleaseImage":
			return false, fmt.Errorf("HostedCluster release image is invalid: %s", cMsg)
		case "ValidReleaseInfo":
			return false, fmt.Errorf("HostedCluster release payload info is invalid: %s", cMsg)
		case "IgnitionServerValidReleaseInfo":
			return false, fmt.Errorf("HostedCluster ignition server release info is invalid: %s", cMsg)
		case "ClusterVersionReleaseAccepted":
			return false, fmt.Errorf("HostedCluster ClusterVersion rejected release payload: %s", cMsg)
		case "ReconciliationActive":
			return false, fmt.Errorf("HostedCluster reconciliation is paused or inactive: %s", cMsg)
		}
	}
	return false, nil
}

// checkClusterInstallingAndHealth checks steady-state positive health required
// before initiating an upgrade step and before certifying rollout completion.
func (r *HostedClusterUpgradeReconciler) checkClusterInstallingAndHealth(uHC *unstructured.Unstructured) (bool, error) {
	if installing, err := r.checkControlPlaneRolloutHealth(uHC); err != nil || installing {
		return installing, err
	}

	conds, foundConds, _ := unstructured.NestedSlice(uHC.Object, "status", "conditions")
	positive := map[string]bool{"Available": false, "ClusterVersionAvailable": false, "ClusterVersionSucceeding": false}
	if foundConds {
		for _, c := range conds {
			condMap, ok := c.(map[string]interface{})
			if !ok {
				continue
			}
			cType, _ := condMap["type"].(string)
			cStatus, _ := condMap["status"].(string)
			cMsg, _ := condMap["message"].(string)
			if _, required := positive[cType]; required {
				if cStatus != "True" {
					return false, fmt.Errorf("HostedCluster %s=%s: %s", cType, cStatus, cMsg)
				}
				positive[cType] = true
			}

			if cType == "Failing" && cStatus == "True" {
				return false, fmt.Errorf("HostedCluster contains failing condition: %s", cMsg)
			}
			if cType == "ClusterVersionFailing" && cStatus == "True" {
				return false, fmt.Errorf("HostedCluster ClusterVersion is Failing: %s", cMsg)
			}
			if cType == "Degraded" && cStatus == "True" {
				return false, fmt.Errorf("HostedCluster contains degraded condition: %s", cMsg)
			}
		}
	}
	for _, typ := range []string{"Available", "ClusterVersionAvailable", "ClusterVersionSucceeding"} {
		if !positive[typ] {
			return false, fmt.Errorf("HostedCluster is missing positive %s readiness", typ)
		}
	}

	return false, nil
}

// aggregateControlPlaneStatus queries and copies the individual states of the ControlPlaneComponents.
func (r *HostedClusterUpgradeReconciler) aggregateControlPlaneStatus(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, expectedVer string) error {
	cpNamespace := WorkerControlPlaneNamespace(hcu.Namespace, hcu.Name)
	metricComponentReady.DeletePartialMatch(prometheus.Labels{"namespace": hcu.Namespace, "name": hcu.Name})

	uList := &unstructured.UnstructuredList{}
	uList.SetGroupVersionKind(gvkCPC)

	err := r.List(ctx, uList, client.InNamespace(cpNamespace))
	if err != nil {
		hcu.Status.ControlPlaneStatus.Components = []upgradev1alpha1.ControlPlaneComponentStatus{}
		hcu.Status.ControlPlaneStatus.TotalComponents = 0
		hcu.Status.ControlPlaneStatus.UpgradedComponents = 0
		return err
	}

	sort.Slice(uList.Items, func(i, j int) bool { return uList.Items[i].GetName() < uList.Items[j].GetName() })
	components := make([]upgradev1alpha1.ControlPlaneComponentStatus, len(uList.Items))
	hcp := &unstructured.Unstructured{}
	hcp.SetGroupVersionKind(gvkHCP)
	hcpErr := r.Get(ctx, client.ObjectKey{Namespace: cpNamespace, Name: hcu.Name}, hcp)
	uHC := &unstructured.Unstructured{}
	uHC.SetGroupVersionKind(gvkHC)
	_ = r.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: hcu.Name}, uHC)
	platform, _, _ := unstructured.NestedString(uHC.Object, "spec", "platform", "type")

	var upgradedCount int32
	blockers := []string{}
	for i, item := range uList.Items {
		name := item.GetName()
		version, _, _ := unstructured.NestedString(item.Object, "status", "version")

		conds, found, _ := unstructured.NestedSlice(item.Object, "status", "conditions")
		available := false
		rolloutComplete := false
		var failureMsgs []string

		if found {
			for _, c := range conds {
				condMap, ok := c.(map[string]interface{})
				if !ok {
					continue
				}
				condType, _ := condMap["type"].(string)
				condStatus, _ := condMap["status"].(string)
				condMsg, _ := condMap["message"].(string)
				condReason, _ := condMap["reason"].(string)

				if condType == "Available" {
					if condStatus == "True" {
						available = true
					} else {
						msg := condMsg
						if msg == "" && condReason != "" {
							msg = fmt.Sprintf("Available=False (%s)", condReason)
						}
						if msg != "" {
							failureMsgs = append(failureMsgs, fmt.Sprintf("Unavailable: %s", msg))
						}
					}
				}

				if condType == "RolloutComplete" {
					if condStatus == "True" {
						rolloutComplete = true
					} else {
						msg := condMsg
						if msg == "" && condReason != "" {
							msg = fmt.Sprintf("RolloutIncomplete (%s)", condReason)
						}
						if msg != "" {
							failureMsgs = append(failureMsgs, fmt.Sprintf("RolloutIncomplete: %s", msg))
						}
					}
				}
			}
		}

		compMsg := strings.Join(failureMsgs, "; ")

		isCNOBug := isUpstreamCNOBug(name, compMsg, platform, available)
		if isCNOBug {
			rolloutComplete = true
			if version == "" {
				version = expectedVer
			}
			compMsg = "Tolerating upstream HyperShift CNO bug (commit 36afffc64f): cloud-network-config-controller is not deployed on non-cloud platforms; will be removed in future release"
		}

		var versionMatches bool
		if expectedVer == "" {
			versionMatches = true
		} else {
			compVer, _ := upgradev1alpha1.ExtractVersion(version)
			versionMatches = (compVer == expectedVer)
		}

		// In HyperShift, CPO v2 components only populate status.version and conditions;
		// status.observedGeneration is only populated by legacy management components.
		// When reported, it must not be behind HostedControlPlane.generation.
		observed, hasObserved, _ := unstructured.NestedInt64(item.Object, "status", "observedGeneration")
		fresh := isCNOBug || !hasObserved || (hcpErr == nil && hcp.GetGeneration() > 0 && observed >= hcp.GetGeneration())
		if available && rolloutComplete && versionMatches && fresh {
			upgradedCount++
		} else {
			blockDetail := compMsg
			if !versionMatches && available && rolloutComplete {
				blockDetail = fmt.Sprintf("running version %s (waiting for target %s)", version, expectedVer)
			} else if blockDetail == "" {
				blockDetail = "rollout in progress or status conditions not reported"
			}
			blockers = append(blockers, fmt.Sprintf("Component '%s' is not ready: %s", name, blockDetail))
		}
		var readiness float64
		if available {
			readiness = 1
			if rolloutComplete && versionMatches && fresh {
				readiness = 2
			}
		}
		metricComponentReady.WithLabelValues(hcu.Namespace, hcu.Name, name).Set(readiness)

		components[i] = upgradev1alpha1.ControlPlaneComponentStatus{
			Name:            name,
			Version:         version,
			Available:       available,
			RolloutComplete: rolloutComplete,
			Message:         compMsg,
		}
	}

	if pressure := extractManagementClusterResourcePressure(uHC); pressure != "" {
		blockers = append([]string{"Management cluster resource pressure: " + pressure}, blockers...)
	}

	hcu.Status.ControlPlaneStatus.Components = components
	hcu.Status.ControlPlaneStatus.TotalComponents = int32(len(components))
	hcu.Status.ControlPlaneStatus.UpgradedComponents = upgradedCount
	hcu.Status.ControlPlaneStatus.Blockers = blockers
	return nil
}

func rejectUnsupportedClusterModes(uHC *unstructured.Unstructured) error {
	if err := upgradev1alpha1.RejectControlPlaneReleaseOverride(uHC); err != nil {
		return err
	}
	return upgradev1alpha1.RejectAutoNode(uHC)
}

func extractManagementClusterResourcePressure(uHC *unstructured.Unstructured) string {
	if uHC == nil {
		return ""
	}
	conds, found, _ := unstructured.NestedSlice(uHC.Object, "status", "conditions")
	if !found {
		return ""
	}
	for _, item := range conds {
		c, ok := item.(map[string]interface{})
		if !ok || c["type"] != "ManagementClusterResourcePressure" || c["status"] != "True" {
			continue
		}
		msg, _ := c["message"].(string)
		if strings.TrimSpace(msg) == "" {
			msg, _ = c["reason"].(string)
		}
		return sanitizeDrainText(msg, 256)
	}
	return ""
}

func installingStatusMessage(uHC *unstructured.Unstructured) string {
	base := "HostedCluster is currently in initial installation. Waiting for completion."
	if uHC == nil {
		return base
	}
	stage, _, _ := unstructured.NestedString(uHC.Object, "status", "installation", "stage")
	stage = sanitizeDrainText(strings.TrimSpace(stage), 64)
	if stage != "" {
		base = fmt.Sprintf("HostedCluster is currently in initial installation (stage: %s). Waiting for completion.", stage)
	}
	if pressure := extractManagementClusterResourcePressure(uHC); pressure != "" {
		base += " Management cluster resource pressure: " + pressure
	}
	return base
}
