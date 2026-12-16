package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var gvkMachineDeployment = schema.GroupVersionKind{Group: "cluster.x-k8s.io", Version: "v1beta1", Kind: "MachineDeployment"}
var gvkMachineSet = schema.GroupVersionKind{Group: "cluster.x-k8s.io", Version: "v1beta1", Kind: "MachineSet"}

const workerPoolAnnotation = "hypershift.openshift.io/nodePool"
const workerCurrentConfigNoVersion = "hypershift.openshift.io/nodePoolCurrentConfig"
const workerCurrentConfig = "hypershift.openshift.io/nodePoolCurrentConfigVersion"
const workerTargetConfig = "hypershift.openshift.io/nodePoolTargetConfigVersion"
const workerLockGeneration = "upgrade.huc.0xshift.dev/worker-lock-quiescent-generation"
const workerLockConfig = "upgrade.huc.0xshift.dev/worker-lock-quiescent-config"
const workerTargetRolloutConfig = "hypershift.openshift.io/nodePoolTargetRolloutConfig"
const workerCurrentRolloutConfig = "hypershift.openshift.io/nodePoolCurrentRolloutConfig"
const workerInProgressRolloutConfig = "hypershift.openshift.io/nodePoolInProgressRolloutConfig"
const workerInPlaceUpgradeFalse = "hypershift.openshift.io/nodePoolUpgradeInProgressFalse"
const workerInPlaceUpgradeTrue = "hypershift.openshift.io/nodePoolUpgradeInProgressTrue"
const workerDeploymentRevision = "deployment.cluster.x-k8s.io/revision"
const workerDeploymentNameLabel = "cluster.x-k8s.io/deployment-name"
const workerLockRolloutConfig = "upgrade.huc.0xshift.dev/worker-lock-quiescent-rollout-config"

const legacyMirrorBaselinePrefix = "cfg:"

// nodePoolMirrorRolloutBaseline captures a version-independent NodePool config
// baseline. HyperShift 4.24+ sets nodePoolCurrentRolloutConfig; HyperShift 4.20-4.23
// sets nodePoolCurrentConfig (HashWithoutVersion, which includes CPO's core ignition
// ConfigMaps such as ImageContentSources). Prefixing the 4.20-4.23 hash keeps
// comparisons in one hash domain even if HyperShift upgrades to 4.24+ mid-rollout.
func nodePoolMirrorRolloutBaseline(np *unstructured.Unstructured) string {
	if np == nil {
		return ""
	}
	annotations := np.GetAnnotations()
	if v := annotations[workerCurrentRolloutConfig]; v != "" {
		return v
	}
	if v := annotations[workerCurrentConfigNoVersion]; v != "" {
		return legacyMirrorBaselinePrefix + v
	}
	return ""
}

// nodePoolCurrentMirrorRolloutHash reads the live NodePool config hash in the
// same hash domain as baseline.
func nodePoolCurrentMirrorRolloutHash(np *unstructured.Unstructured, baseline string) string {
	if np == nil {
		return ""
	}
	annotations := np.GetAnnotations()
	if strings.HasPrefix(baseline, legacyMirrorBaselinePrefix) {
		if v := annotations[workerCurrentConfigNoVersion]; v != "" {
			return legacyMirrorBaselinePrefix + v
		}
		return ""
	}
	return annotations[workerCurrentRolloutConfig]
}

// WorkerControlPlaneNamespace matches HyperShift's namespace naming, not its raw HC name.
func WorkerControlPlaneNamespace(namespace, name string) string {
	return namespace + "-" + strings.ReplaceAll(name, ".", "-")
}

func workerPlatformSupported(np *unstructured.Unstructured) error {
	platform, _, _ := unstructured.NestedString(np.Object, "spec", "platform", "type")
	provider, _, _ := unstructured.NestedString(np.Object, "spec", "platform", "ibmcloud", "providerType")
	if platform == "None" || (platform == "IBMCloud" && provider == "UPI") {
		return fmt.Errorf("NodePool %q uses unsupported manual machine-less platform %s; automated worker completion cannot be proven", np.GetName(), platform)
	}
	return nil
}

func workerCondition(np *unstructured.Unstructured, typ, status string, generation int64) bool {
	conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
	for _, item := range conditions {
		c, ok := item.(map[string]interface{})
		if !ok || c["type"] != typ {
			continue
		}
		observed, found, _ := unstructured.NestedInt64(c, "observedGeneration")
		return c["status"] == status && found && observed >= generation
	}
	return false
}

func workerConditionObserved(np *unstructured.Unstructured, typ string, generation int64) bool {
	conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
	for _, item := range conditions {
		c, ok := item.(map[string]interface{})
		if !ok || c["type"] != typ {
			continue
		}
		observed, found, _ := unstructured.NestedInt64(c, "observedGeneration")
		return found && observed >= generation
	}
	return false
}

func describeMissingWorkerCondition(np *unstructured.Unstructured, typ, wantStatus string) string {
	gen := np.GetGeneration()
	pause, _, _ := unstructured.NestedString(np.Object, "spec", "pausedUntil")
	annos := np.GetAnnotations()
	lockOwner := annos[workerLockOwner]
	lockGen := annos[workerLockGeneration]

	conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
	for _, item := range conditions {
		c, ok := item.(map[string]interface{})
		if !ok || c["type"] != typ {
			continue
		}
		gotStatus, _ := c["status"].(string)
		reason, _ := c["reason"].(string)
		obsGen, found, _ := unstructured.NestedInt64(c, "observedGeneration")
		if gotStatus != wantStatus {
			if reason != "" {
				return fmt.Sprintf("Waiting for NodePool condition %s=%s (currently %s, reason: %s)", typ, wantStatus, gotStatus, reason)
			}
			return fmt.Sprintf("Waiting for NodePool condition %s=%s (currently %s)", typ, wantStatus, gotStatus)
		}
		if !found || obsGen < gen {
			if pause == "true" && lockOwner != "" {
				return fmt.Sprintf("Waiting for NodePool condition %s=%s on generation %d (frozen at observedGeneration=%d while HUC lock spec.pausedUntil=\"true\" is set, lockBaseline=%q; HyperShift skips Ready/CAPI reconciliation while paused)", typ, wantStatus, gen, obsGen, lockGen)
			}
			if pause != "" && !strings.EqualFold(pause, "false") {
				return fmt.Sprintf("Waiting for NodePool condition %s=%s on generation %d (frozen at observedGeneration=%d while spec.pausedUntil=%q pauses HyperShift CAPI reconciliation)", typ, wantStatus, gen, obsGen, pause)
			}
			return fmt.Sprintf("Waiting for NodePool condition %s=%s to observe generation %d (currently observedGeneration=%d)", typ, wantStatus, gen, obsGen)
		}
	}
	return fmt.Sprintf("Waiting for NodePool condition %s=%s on generation %d (not yet reported)", typ, wantStatus, gen)
}

// assessWorkerQuiescence ignores only the coordinator's proven pause-only spec
// write. Any subsequent generation change invalidates that proof. A lock write
// cannot cancel work already delegated to CAPI/HCCO.
func (r *HostedClusterUpgradeReconciler) assessWorkerQuiescence(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, np *unstructured.Unstructured) (workerAssessment, error) {
	observed := np.DeepCopy()
	_, owned, err := nodePoolPause(np, hcu)
	if err != nil {
		return workerAssessment{}, err
	}
	pause, _, _ := unstructured.NestedString(np.Object, "spec", "pausedUntil")
	if owned && pause == "true" {
		snapshot := np.GetAnnotations()[workerLockConfig]
		baseline, baselineErr := strconv.ParseInt(np.GetAnnotations()[workerLockGeneration], 10, 64)
		switch {
		case baselineErr == nil && np.GetGeneration() >= baseline && np.GetGeneration() <= baseline+1:
			observed.SetGeneration(baseline)
			// A held ConfigMap change is desired work, not necessarily delegated work.
			// Ignore it only while the verified config snapshot is unchanged; assessWorker
			// still proves the actual CAPI generation, bootstrap hash and population.
			if snapshot != "" && snapshot == np.GetAnnotations()[workerCurrentConfig] {
				setObservedCondition(observed, "UpdatingConfig", "False", baseline)
			}
		case baselineErr == nil && np.GetGeneration() > baseline+1:
			// NodePool.spec was modified while held by HUC's pause lock (gen > baseline+1).
			// Require HyperShift's pre-pause signalConditions to have observed the latest
			// generation with UpdatingVersion=False and no unready/draining Machines before
			// trusting the baseline Ready proof.
			gen := np.GetGeneration()
			heldConfigOK := workerCondition(np, "UpdatingConfig", "False", gen) ||
				(snapshot != "" && snapshot == np.GetAnnotations()[workerCurrentConfig] && workerConditionObserved(np, "UpdatingConfig", gen))
			if workerCondition(np, "UpdatingVersion", "False", gen) &&
				heldConfigOK &&
				r.pausedWorkerHealth(ctx, np, hcu.Name, snapshot) &&
				workerCondition(np, "Ready", "True", baseline) {
				setObservedCondition(observed, "Ready", "True", gen)
				if snapshot != "" && snapshot == np.GetAnnotations()[workerCurrentConfig] {
					setObservedCondition(observed, "UpdatingConfig", "False", gen)
					r.alignHeldLockedReplicas(ctx, observed, hcu.Name, snapshot)
				}
			}
		case baselineErr != nil:
			// Pre-existing baselineless HUC lock: recover once pre-pause signalConditions
			// positively prove all machines/nodes healthy (including 0-replica AsExpected)
			// and non-updating on current generation.
			gen := np.GetGeneration()
			if workerCondition(np, "UpdatingVersion", "False", gen) &&
				workerCondition(np, "UpdatingConfig", "False", gen) &&
				r.pausedWorkerHealth(ctx, np, hcu.Name, "") &&
				workerCondition(np, "Ready", "True", 1) {
				setObservedCondition(observed, "Ready", "True", gen)
			}
		}
	}
	image, _, _ := unstructured.NestedString(np.Object, "spec", "release", "image")
	return r.assessWorker(ctx, observed, hcu.Name, image)
}

// A zero-population proof is needed only for fresh absence conditions, not for
// ordinary healthy pools or the coordinator's own pause-only generation bump.
func (r *HostedClusterUpgradeReconciler) pausedWorkerHealth(ctx context.Context, np *unstructured.Unstructured, clusterName, snapshot string) bool {
	if workerMachinesAndNodesHealthyForPause(np, np.GetGeneration(), false) {
		return true
	}
	if !workerMachinesAndNodesHealthyForPause(np, np.GetGeneration(), true) {
		return false
	}
	observed := np.DeepCopy()
	if snapshot != "" && snapshot == np.GetAnnotations()[workerCurrentConfig] {
		r.alignHeldLockedReplicas(ctx, observed, clusterName, snapshot)
	}
	setObservedCondition(observed, "Ready", "True", np.GetGeneration())
	image, _, _ := unstructured.NestedString(np.Object, "spec", "release", "image")
	a, err := r.assessWorker(ctx, observed, clusterName, image)
	return err == nil && a.complete && a.total == 0
}

func setObservedCondition(observed *unstructured.Unstructured, typ, status string, obsGen int64) {
	conditions, _, _ := unstructured.NestedSlice(observed.Object, "status", "conditions")
	for _, item := range conditions {
		if c, ok := item.(map[string]interface{}); ok && c["type"] == typ {
			c["status"] = status
			c["observedGeneration"] = obsGen
		}
	}
	_ = unstructured.SetNestedSlice(observed.Object, conditions, "status", "conditions")
}

// workerMachinesAndNodesHealthyForPause verifies AllMachinesReady and AllNodesHealthy at gen.
// NotFound requires an independently proven empty CAPI population, not NP counters.
func workerMachinesAndNodesHealthyForPause(np *unstructured.Unstructured, gen int64, zeroHealthy bool) bool {
	conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
	for _, wantType := range []string{"AllMachinesReady", "AllNodesHealthy"} {
		foundType := false
		for _, item := range conditions {
			c, ok := item.(map[string]interface{})
			if !ok || c["type"] != wantType {
				continue
			}
			foundType = true
			obsGen, foundObs, _ := unstructured.NestedInt64(c, "observedGeneration")
			if !foundObs || obsGen < gen {
				return false
			}
			status, _ := c["status"].(string)
			reason, _ := c["reason"].(string)
			if status == "True" || (zeroHealthy && status == "False" && (reason == "AsExpected" || reason == "NotFound")) {
				break
			}
			return false
		}
		if !foundType {
			return false
		}
	}
	return true
}

// alignHeldLockedReplicas aligns observed.spec.replicas with the paused CAPI workload
// ONLY when CAPI's deployed bootstrap still matches the locked config snapshot, proving
// HyperShift has held the scale change behind HUC's pause lock rather than running an external rollout.
func (r *HostedClusterUpgradeReconciler) alignHeldLockedReplicas(ctx context.Context, observed *unstructured.Unstructured, clusterName, snapshot string) {
	strategy, _, _ := unstructured.NestedString(observed.Object, "spec", "management", "upgradeType")
	backing := &unstructured.Unstructured{}
	backing.SetGroupVersionKind(gvkMachineDeployment)
	if strategy == "InPlace" {
		backing.SetGroupVersionKind(gvkMachineSet)
	} else if strategy != "Replace" {
		return
	}
	if err := r.Get(ctx, client.ObjectKey{Namespace: WorkerControlPlaneNamespace(observed.GetNamespace(), clusterName), Name: observed.GetName()}, backing); err != nil {
		return
	}
	bootstrap, _, _ := unstructured.NestedString(backing.Object, "spec", "template", "spec", "bootstrap", "dataSecretName")
	if bootstrap != "user-data-"+observed.GetName()+"-"+snapshot {
		return
	}
	if desired, found, _ := unstructured.NestedInt64(backing.Object, "spec", "replicas"); found && desired >= 0 {
		_ = unstructured.SetNestedField(observed.Object, desired, "spec", "replicas")
	}
}

// WorkerPrerequisite must be called immediately before a new control-plane
// mutation, even when workers were locked earlier. It makes no rollout changes.
// External writers must coordinate ownership operationally: informer observations
// and optimistic writes cannot prevent an external write racing this check.
func (r *HostedClusterUpgradeReconciler) WorkerPrerequisite(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade) error {
	pools := &unstructured.UnstructuredList{}
	pools.SetGroupVersionKind(gvkNP)
	if err := r.List(ctx, pools, client.InNamespace(hcu.Namespace)); err != nil {
		return err
	}
	for _, np := range pools.Items {
		cluster, _, _ := unstructured.NestedString(np.Object, "spec", "clusterName")
		if cluster != hcu.Name {
			continue
		}
		a, err := r.assessWorkerQuiescence(ctx, hcu, &np)
		if err != nil {
			return err
		}
		if !a.complete {
			return fmt.Errorf("NodePool %q is not positively quiescent: %s", np.GetName(), a.reason)
		}
	}
	return nil
}

// reconcileWorkerQuiescenceGate evaluates worker quiescence for control-plane gates and
// populates HostedClusterUpgrade status (NodePoolStatuses, AggregatedNodeStatus, DrainDiagnostics)
// whenever any NodePool is not positively quiescent so operators see exact stuck-node details
// in `oc get hostedclusterupgrade` instead of log-only reconcile errors.
func (r *HostedClusterUpgradeReconciler) reconcileWorkerQuiescenceGate(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade) (bool, bool, string, error) {
	pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return false, false, "", err
	}
	groupRank, groupSchedules := nodePoolGroupOrder(hcu.Spec)
	now := r.now()
	prevByName := make(map[string]upgradev1alpha1.NodePoolUpgradeStatus, len(hcu.Status.NodePoolStatuses))
	for _, prev := range hcu.Status.NodePoolStatuses {
		prevByName[prev.Name] = prev
	}

	var totalSum, updatedSum, readySum int32
	allQuiescent := true
	hardBlocked := false
	var firstSummary, firstTerminalSummary string
	nonQuiescentCount := 0
	statuses := make([]upgradev1alpha1.NodePoolUpgradeStatus, 0, len(pools.Items))
	cmDigests, digestErr := r.specPlanDigests(ctx, hcu)

	for i := range pools.Items {
		np := &pools.Items[i]
		grpName := nodePoolGroupName(np)
		var schedStart *metav1.Time
		if s := groupSchedules[grpName]; s != nil {
			cp := *s
			schedStart = &cp
		}
		prev := prevByName[np.GetName()]
		ongoing := prev.Phase != "Completed" && (prev.StartTime != nil || prev.Phase == "Upgrading")
		targetImg := hcu.Spec.TargetReleaseImage
		var prevStart *metav1.Time
		if ongoing {
			prevStart = prev.StartTime
			if prev.TargetReleaseImage != "" {
				targetImg = prev.TargetReleaseImage
			}
		}
		blockedPhase := "Blocked"
		if ongoing && prevStart == nil {
			// Upgrading itself is the durable pre-actuation ownership marker.
			blockedPhase = "Upgrading"
		}

		if _, _, pauseErr := nodePoolPause(np, hcu); pauseErr != nil {
			allQuiescent = false
			hardBlocked = true
			nonQuiescentCount++
			detail := sanitizeDrainText(pauseErr.Error(), 384)
			if firstTerminalSummary == "" {
				firstTerminalSummary = fmt.Sprintf("NodePool %q: %s", np.GetName(), detail)
			}
			statuses = append(statuses, upgradev1alpha1.NodePoolUpgradeStatus{
				Name:                  np.GetName(),
				Group:                 grpName,
				TargetReleaseImage:    targetImg,
				StartTime:             prevStart,
				ScheduledStart:        schedStart,
				Phase:                 blockedPhase,
				BaselineRolloutConfig: prev.BaselineRolloutConfig,
				BaselineMirrorHash:    prev.BaselineMirrorHash,
				ConfigRollout:         prev.ConfigRollout,
				Blockers:              []string{detail},
			})
			continue
		}
		if platErr := workerPlatformSupported(np); platErr != nil {
			allQuiescent = false
			hardBlocked = true
			nonQuiescentCount++
			detail := sanitizeDrainText(platErr.Error(), 384)
			if firstTerminalSummary == "" {
				firstTerminalSummary = fmt.Sprintf("NodePool %q: %s", np.GetName(), detail)
			}
			statuses = append(statuses, upgradev1alpha1.NodePoolUpgradeStatus{
				Name:                  np.GetName(),
				Group:                 grpName,
				TargetReleaseImage:    targetImg,
				StartTime:             prevStart,
				ScheduledStart:        schedStart,
				Phase:                 blockedPhase,
				BaselineRolloutConfig: prev.BaselineRolloutConfig,
				BaselineMirrorHash:    prev.BaselineMirrorHash,
				ConfigRollout:         prev.ConfigRollout,
				Blockers:              []string{detail},
			})
			continue
		}

		q, err := r.assessWorkerQuiescence(ctx, hcu, np)
		if err != nil {
			return false, false, "", err
		}
		planAssess, planErr := r.assessWorkerForPlan(ctx, hcu, np, cmDigests, digestErr)
		nodes := upgradev1alpha1.NodeStatusSummary{Total: planAssess.total, Updated: planAssess.updated, Ready: planAssess.ready}
		planComplete := planErr == nil && planAssess.complete
		totalSum += nodes.Total
		updatedSum += nodes.Updated
		readySum += nodes.Ready

		if !q.complete {
			allQuiescent = false
			if q.failed {
				hardBlocked = true
			}
			nonQuiescentCount++
			detail := sanitizeDrainText(q.reason, 384)
			if firstSummary == "" {
				firstSummary = fmt.Sprintf("NodePool %q (%d/%d ready): %s", np.GetName(), q.ready, q.total, detail)
			}
			if q.failed && firstTerminalSummary == "" {
				firstTerminalSummary = fmt.Sprintf("NodePool %q (%d/%d ready): %s", np.GetName(), q.ready, q.total, detail)
			}
			statuses = append(statuses, upgradev1alpha1.NodePoolUpgradeStatus{
				StartTime:             prevStart,
				Name:                  np.GetName(),
				Group:                 grpName,
				TargetReleaseImage:    targetImg,
				ScheduledStart:        schedStart,
				Phase:                 blockedPhase,
				BaselineRolloutConfig: prev.BaselineRolloutConfig,
				BaselineMirrorHash:    prev.BaselineMirrorHash,
				ConfigRollout:         prev.ConfigRollout,
				Nodes:                 nodes,
				Blockers:              []string{detail},
			})
			continue
		}

		poolPhase := "WaitingForGroup"
		if planComplete {
			poolPhase = "Completed"
		} else if ongoing {
			poolPhase = "Upgrading"
		} else if schedStart != nil && now.Before(schedStart.Time) {
			poolPhase = "Scheduled"
		}
		if planComplete {
			targetImg, prevStart = hcu.Spec.TargetReleaseImage, nil
		}
		statuses = append(statuses, upgradev1alpha1.NodePoolUpgradeStatus{
			Name:                  np.GetName(),
			Group:                 grpName,
			TargetReleaseImage:    targetImg,
			StartTime:             prevStart,
			ScheduledStart:        schedStart,
			Phase:                 poolPhase,
			BaselineRolloutConfig: prev.BaselineRolloutConfig,
			BaselineMirrorHash:    prev.BaselineMirrorHash,
			ConfigRollout:         prev.ConfigRollout,
			Nodes:                 nodes,
		})
	}

	if allQuiescent {
		// Refresh existing statuses identically to the mixed-pool path, but do not
		// enroll untouched pools during a no-op preflight.
		byName := make(map[string]upgradev1alpha1.NodePoolUpgradeStatus, len(statuses))
		for _, st := range statuses {
			byName[st.Name] = st
		}
		for i := range hcu.Status.NodePoolStatuses {
			if st, ok := byName[hcu.Status.NodePoolStatuses[i].Name]; ok {
				hcu.Status.NodePoolStatuses[i] = st
			}
		}
		hcu.Status.DrainDiagnostics = nil
		hcu.Status.AggregatedNodeStatus = upgradev1alpha1.NodeStatusSummary{Total: totalSum, Updated: updatedSum, Ready: readySum}
		return true, false, "", nil
	}

	rankOf := func(group string) int {
		if rank, ok := groupRank[group]; ok {
			return rank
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

	machineDrains := r.collectClusterMachineDrains(ctx, hcu)
	var drainingSum, drainBlockedSum int32
	for i := range statuses {
		drains := machineDrains[statuses[i].Name]
		dCount, bCount := drainCounts(drains)
		statuses[i].Drains = drains
		statuses[i].Nodes.Draining = dCount
		statuses[i].Nodes.DrainBlocked = bCount
		drainingSum += dCount
		drainBlockedSum += bCount
		for _, d := range drains {
			if d.Blocked {
				statuses[i].Blockers = append(statuses[i].Blockers, formatMachineDrainBlocker(d, now))
			}
		}
	}
	hcu.Status.NodePoolStatuses = statuses
	hcu.Status.AggregatedNodeStatus = upgradev1alpha1.NodeStatusSummary{
		Total:        totalSum,
		Updated:      updatedSum,
		Ready:        readySum,
		Draining:     drainingSum,
		DrainBlocked: drainBlockedSum,
	}
	r.refreshDrainDiagnostics(ctx, hcu)
	if firstTerminalSummary != "" {
		firstSummary = firstTerminalSummary
	}
	if nonQuiescentCount > 1 {
		firstSummary = fmt.Sprintf("%s (+%d other NodePool(s))", firstSummary, nonQuiescentCount-1)
	}
	return false, hardBlocked, firstSummary, nil
}

func (r *HostedClusterUpgradeReconciler) acquireWorkerLock(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured, np *unstructured.Unstructured, pause *string) error {
	a, err := r.assessWorkerQuiescence(ctx, hcu, np)
	if err != nil {
		return err
	}
	if err := r.workerLockSourceFence(ctx, hcu, hc); err != nil {
		return err
	}
	original, _ := json.Marshal(pause)
	annotations := np.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[workerLockOwner] = string(hcu.UID)
	annotations[workerLockOriginal] = string(original)
	delete(annotations, workerLockGeneration)
	delete(annotations, workerLockConfig)
	delete(annotations, workerLockRolloutConfig)
	if a.complete {
		annotations[workerLockGeneration] = strconv.FormatInt(np.GetGeneration(), 10)
		annotations[workerLockConfig] = np.GetAnnotations()[workerCurrentConfig]
		if rolloutCfg := nodePoolMirrorRolloutBaseline(np); rolloutCfg != "" {
			annotations[workerLockRolloutConfig] = rolloutCfg
		}
	}
	np.SetAnnotations(annotations)
	_ = unstructured.SetNestedField(np.Object, "true", "spec", "pausedUntil")
	return r.Update(ctx, np)
}

// Holds do not need a healthy guest snapshot, but they ARE mutations. Check the
// current coordinator and HC just before each write; never trust an old pause or
// rebind a stale decision to a replacement/current-generation source.
func (r *HostedClusterUpgradeReconciler) workerLockSourceFence(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured) error {
	if r.APIReader == nil {
		return accessFailure("WorkerLockSourceUnavailable")
	}
	fresh := &upgradev1alpha1.HostedClusterUpgrade{}
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(hcu), fresh); err != nil {
		return accessFailure("WorkerLockSourceUnavailable")
	}
	paused, _, err := checkPausedState(fresh.Spec.PausedUntil, r.now())
	if err != nil || paused || !fresh.DeletionTimestamp.IsZero() || fresh.UID == "" || fresh.UID != hcu.UID || fresh.Generation != hcu.Generation || !reflect.DeepEqual(fresh.Spec, hcu.Spec) {
		return accessFailure("WorkerLockSourceChanged")
	}
	current := &unstructured.Unstructured{}
	current.SetGroupVersionKind(gvkHC)
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(hc), current); err != nil {
		return accessFailure("WorkerLockSourceUnavailable")
	}
	if current.GetUID() == "" || current.GetUID() != hc.GetUID() || current.GetGeneration() < 1 || current.GetGeneration() != hc.GetGeneration() || !current.GetDeletionTimestamp().IsZero() || !reflect.DeepEqual(current.Object["spec"], hc.Object["spec"]) {
		return accessFailure("WorkerLockSourceChanged")
	}
	if err := upgradev1alpha1.RejectControlPlaneReleaseOverride(current); err != nil {
		return accessFailure("WorkerLockSourceChanged")
	}
	return nil
}

type workerAssessment struct {
	total, updated, ready int32
	complete              bool
	failed                bool
	reason                string
	configUpdated         int32
	rolloutTarget         string
	legacyConfigInFlight  bool
}

func cleanConditionDetail(msg string) string {
	cleaned := strings.ReplaceAll(strings.TrimSpace(msg), "\r\n", "\n")
	cleaned = strings.ReplaceAll(cleaned, "\n", "; ")
	return sanitizeDrainText(cleaned, 280)
}

func summarizeNodePoolActivityDetail(conditions []interface{}, desired int64) string {
	var parts []string
	for _, item := range conditions {
		c, _ := item.(map[string]interface{})
		typ, _ := c["type"].(string)
		status, _ := c["status"].(string)
		reason, _ := c["reason"].(string)
		rawMsg, _ := c["message"].(string)
		msg := cleanConditionDetail(rawMsg)
		switch {
		case desired > 0 && (typ == "AllMachinesReady" || typ == "AllNodesHealthy") && status == "False" && reason != "AsExpected":
			if msg != "" && reason != "" {
				parts = append(parts, fmt.Sprintf("%s=False (%s: %s)", typ, reason, msg))
			} else if msg != "" {
				parts = append(parts, fmt.Sprintf("%s=False (%s)", typ, msg))
			} else if reason != "" {
				parts = append(parts, fmt.Sprintf("%s=False (%s)", typ, reason))
			} else {
				parts = append(parts, fmt.Sprintf("%s=False", typ))
			}
		case strings.HasPrefix(typ, "Updating") && status == "True":
			if msg != "" {
				parts = append(parts, fmt.Sprintf("%s=True (%s)", typ, msg))
			} else {
				parts = append(parts, fmt.Sprintf("%s=True", typ))
			}
		}
	}
	return sanitizeDrainText(strings.Join(parts, "; "), 320)
}

func withActivityDetail(base, detail string) string {
	if detail == "" {
		return base
	}
	return sanitizeDrainText(base+"; "+detail, 420)
}

// assessWorkerForPlan adds configuration intent to the underlying quiescence
// proof. A same-version rollout cannot be proven by release counts alone.
func (r *HostedClusterUpgradeReconciler) assessWorkerForPlan(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, np *unstructured.Unstructured, cmDigests map[string]string, digestErr error) (workerAssessment, error) {
	a, err := r.assessWorker(ctx, np, hcu.Name, hcu.Spec.TargetReleaseImage)
	if err != nil {
		a.complete, a.updated = false, 0
		return a, err
	}
	if digestErr != nil {
		a.complete, a.updated = false, 0
		return a, digestErr
	}
	config, tuning, complete := upgradev1alpha1.ResolveNodePoolSnapshotConfig(hcu.Name, hcu.Spec, nodePoolGroupName(np), np.GetName(), cmDigests)
	if !complete || npConfigNeedsUpdate(np, config, tuning) {
		if a.complete {
			a.reason = "Waiting for desired NodePool configuration references"
		}
		a.complete, a.updated = false, 0
		return a, nil
	}
	var active bool
	var baseline string
	for _, status := range hcu.Status.NodePoolStatuses {
		if status.Name == np.GetName() {
			active, baseline = status.ConfigRollout, status.BaselineRolloutConfig
			break
		}
	}
	// An ordinary pause lock is not configuration intent. The durable status
	// baseline is recorded before either NodePool or HostedCluster mutation.
	if !active {
		return a, nil
	}
	current := nodePoolCurrentMirrorRolloutHash(np, baseline)
	inProgress := np.GetAnnotations()[workerInProgressRolloutConfig]
	usesRolloutAnnotations := np.GetAnnotations()[workerCurrentRolloutConfig] != "" || inProgress != "" || a.rolloutTarget != ""
	rolloutInFlight := (inProgress != "" && inProgress == a.rolloutTarget) || (!usesRolloutAnnotations && a.legacyConfigInFlight)
	if baseline != "" {
		a.updated = 0
		// Current/baseline exclude the release version. In-progress/target include
		// it, so compare only within each hash domain.
		if (current != "" && current != baseline) || rolloutInFlight {
			a.updated = a.configUpdated
		}
		if current == "" || current == baseline {
			if a.complete {
				a.reason = "Waiting for a new NodePool rollout configuration hash"
			}
			a.complete = false
		} else if a.complete {
			a.updated = a.total
		}
		return a, nil
	}
	if a.complete {
		a.updated = a.total
	} else if rolloutInFlight {
		a.updated = a.configUpdated
	} else {
		a.updated = 0
	}
	return a, nil
}

// assessWorker requires positive, fresh evidence from both HyperShift and CAPI.
// No status.version-only or missing-condition completion is safe, including zero replicas.
func (r *HostedClusterUpgradeReconciler) assessWorker(ctx context.Context, np *unstructured.Unstructured, clusterName, image string) (workerAssessment, error) {
	total, updated, ready := GetNodePoolNodeCounts(np, image)
	a := workerAssessment{total: total, updated: updated, ready: ready, reason: "Waiting for fresh NodePool and CAPI rollout completion"}
	if err := workerPlatformSupported(np); err != nil {
		return a, err
	}
	// Failure conditions remain useful while Ready and observedGeneration lag.
	// Capture them now, then compute CAPI population/progress before returning.
	conditions, _, _ := unstructured.NestedSlice(np.Object, "status", "conditions")
	var condReason string
	var condFailed bool
	for _, item := range conditions {
		c, _ := item.(map[string]interface{})
		typ, _ := c["type"].(string)
		status, _ := c["status"].(string)
		reason, _ := c["reason"].(string)
		rawMsg, _ := c["message"].(string)
		message := cleanConditionDetail(rawMsg)
		withMsg := func(prefix string) string {
			if message != "" {
				return prefix + ": " + message
			}
			if reason != "" {
				return prefix + " (" + reason + ")"
			}
			return prefix
		}
		switch {
		case (typ == "UpdatingConfig" || typ == "UpdatingVersion") && reason == "InplaceUpgradeFailed":
			condReason, condFailed = withMsg("InPlace worker rollout failed"), true
		case typ == "ValidMachineConfig" && status == "False":
			condReason, condFailed = withMsg("Invalid NodePool config"), true
		case typ == "ValidTuningConfig" && status == "False":
			condReason, condFailed = withMsg("Invalid NodePool tuningConfig"), true
		case typ == "ValidReleaseImage" && status == "False":
			condReason, condFailed = withMsg("Invalid NodePool release image"), true
		case typ == "ValidPlatformImage" && status == "False":
			condReason, condFailed = withMsg("Invalid NodePool platform image"), true
		case typ == "ValidArchPlatform" && status == "False":
			condReason, condFailed = withMsg("Invalid NodePool architecture/platform"), true
		case (typ == "ValidationSucceeded" || typ == "ValidPlatformConfig") && status == "False":
			condReason, condFailed = withMsg("Invalid NodePool platform configuration"), true
		case typ == "AutoscalingEnabled" && status == "False" && reason != "" && reason != "AsExpected":
			condReason, condFailed = withMsg("Invalid NodePool autoscaling configuration"), true
		case typ == "AllMachinesReady" && status == "False" && reason == "InfrastructureFailure":
			condReason, condFailed = withMsg("NodePool machine infrastructure failure"), true
		case typ == "performance.operator.openshift.io/Degraded" && status == "True":
			condReason, condFailed = withMsg("NodePool performance profile degraded"), true
		default:
			continue
		}
		break
	}
	if condReason == "" {
		for _, item := range conditions {
			c, _ := item.(map[string]interface{})
			if c["type"] == "performance.operator.openshift.io/Progressing" && c["status"] == "True" {
				condReason = "Waiting for Node Tuning PerformanceProfile convergence"
				break
			}
		}
	}
	strategy, _, _ := unstructured.NestedString(np.Object, "spec", "management", "upgradeType")
	backing := &unstructured.Unstructured{}
	backing.SetGroupVersionKind(gvkMachineDeployment)
	if strategy == "InPlace" {
		backing.SetGroupVersionKind(gvkMachineSet)
	} else if strategy != "Replace" {
		if condReason != "" {
			a.reason, a.failed = condReason, condFailed
		} else {
			a.reason, a.failed = "Unsupported or missing worker upgrade strategy", true
		}
		return a, nil
	}
	err := r.Get(ctx, client.ObjectKey{Namespace: WorkerControlPlaneNamespace(np.GetNamespace(), clusterName), Name: np.GetName()}, backing)
	if apierrors.IsNotFound(err) {
		if condReason != "" {
			a.reason, a.failed = condReason, condFailed
		} else {
			a.reason = "Waiting for authoritative CAPI " + backing.GetKind()
		}
		return a, nil
	}
	if err != nil {
		return a, err
	}
	if backing.GetAnnotations()[workerPoolAnnotation] != client.ObjectKeyFromObject(np).String() || !backing.GetDeletionTimestamp().IsZero() {
		if condReason != "" {
			a.reason, a.failed = condReason, condFailed
		} else {
			a.reason = "CAPI worker ownership mismatch or deletion in progress"
		}
		return a, nil
	}
	a.rolloutTarget = backing.GetAnnotations()[workerTargetRolloutConfig]
	desired, found, _ := unstructured.NestedInt64(backing.Object, "spec", "replicas")
	if !found || desired < 0 {
		if condReason != "" {
			a.reason, a.failed = condReason, condFailed
		} else {
			a.reason = fmt.Sprintf("Waiting for CAPI %s %s spec.replicas initialization", backing.GetKind(), backing.GetName())
		}
		return a, nil
	}
	activityDetail := summarizeNodePoolActivityDetail(conditions, desired)
	if int32(desired) > a.total {
		a.total = int32(desired)
	}
	specImage, _, _ := unstructured.NestedString(np.Object, "spec", "release", "image")
	version, _, _ := unstructured.NestedString(np.Object, "status", "version")
	target, targetErr := upgradev1alpha1.ExtractVersion(image)
	if strategy == "InPlace" {
		targetConfig := backing.GetAnnotations()[workerTargetConfig]
		currentConfig := backing.GetAnnotations()[workerCurrentConfig]
		if targetConfig != "" {
			if currentConfig == targetConfig {
				a.configUpdated = int32(desired)
			} else if msg := backing.GetAnnotations()[workerInPlaceUpgradeTrue]; msg != "" {
				if upgraded, ok := parseInPlaceUpgradedCount(msg, targetConfig); ok && upgraded >= 0 && upgraded <= desired {
					a.configUpdated = int32(upgraded)
				}
			}
		}
		bootstrap, _, _ := unstructured.NestedString(backing.Object, "spec", "template", "spec", "bootstrap", "dataSecretName")
		npCompletedHash := np.GetAnnotations()[workerCurrentConfig]
		if npCompletedHash != "" && targetConfig != "" && targetConfig != npCompletedHash && bootstrap == "user-data-"+np.GetName()+"-"+targetConfig {
			a.legacyConfigInFlight = true
		}
		if targetErr == nil && specImage == image && targetConfig != "" {
			completedOnCurrentHash := version == target && currentConfig == targetConfig && targetConfig == np.GetAnnotations()[workerCurrentConfig] && bootstrap == "user-data-"+np.GetName()+"-"+targetConfig
			if (version == target && currentConfig != targetConfig) ||
				(version != target && targetConfig != np.GetAnnotations()[workerCurrentConfig]) ||
				completedOnCurrentHash {
				a.updated = a.configUpdated
			}
		}
	}
	// Only CAPI can establish that an autoscaled pool intentionally has no machines.
	if desired == 0 {
		versions, _, _ := unstructured.NestedSlice(np.Object, "status", "nodesInfo", "nodeVersions")
		for _, item := range versions {
			v, _ := item.(map[string]interface{})
			r, _, _ := unstructured.NestedInt64(v, "readyNodeCount")
			u, _, _ := unstructured.NestedInt64(v, "unreadyNodeCount")
			if r != 0 || u != 0 {
				if condReason != "" {
					a.reason, a.failed = condReason, condFailed
				} else {
					a.reason = fmt.Sprintf("Waiting for scaled-to-zero NodePool %s to drain remaining nodes (ready: %d, unready: %d)", np.GetName(), r, u)
				}
				return a, nil
			}
		}
		a.total = 0
	}
	if strategy == "Replace" {
		currentRev := backing.GetAnnotations()[workerDeploymentRevision]
		msList := &unstructured.UnstructuredList{}
		msList.SetGroupVersionKind(gvkMachineSet)
		if err := r.List(ctx, msList, client.InNamespace(backing.GetNamespace())); err != nil {
			return a, err
		}
		var childSets []*unstructured.Unstructured
		for i := range msList.Items {
			ms := &msList.Items[i]
			if ms.GetLabels()[workerDeploymentNameLabel] == backing.GetName() {
				childSets = append(childSets, ms)
			}
		}
		if currentRev != "" || len(childSets) > 0 {
			a.updated = 0
			var currentMS *unstructured.Unstructured
			var olderSet string
			for _, ms := range childSets {
				if desired == 0 {
					observed, found, _ := unstructured.NestedInt64(ms.Object, "status", "observedGeneration")
					if !found || observed < ms.GetGeneration() || !ms.GetDeletionTimestamp().IsZero() {
						a.reason = "Waiting for current empty child MachineSet observations"
						return a, nil
					}
					for _, field := range []string{"replicas", "readyReplicas", "availableReplicas"} {
						count, _, err := unstructured.NestedInt64(ms.Object, "status", field)
						if err != nil || count != 0 {
							a.reason = "Waiting for empty child MachineSet population"
							return a, nil
						}
					}
					if count, found, _ := unstructured.NestedInt64(ms.Object, "spec", "replicas"); !found || count != 0 {
						a.reason = "Waiting for child MachineSet scale-down intent"
						return a, nil
					}
				}
				rev := ms.GetAnnotations()[workerDeploymentRevision]
				if currentRev != "" && rev == currentRev {
					currentMS = ms
				} else {
					rep, found, _ := unstructured.NestedInt64(ms.Object, "status", "replicas")
					if found && rep > 0 {
						olderSet = fmt.Sprintf("Waiting for older child MachineSet %s (revision %s) to scale down to 0 replicas", ms.GetName(), rev)
					}
				}
			}
			mdBootstrap, _, _ := unstructured.NestedString(backing.Object, "spec", "template", "spec", "bootstrap", "dataSecretName")
			npCompletedHash := np.GetAnnotations()[workerCurrentConfig]
			bootstrapPrefix := "user-data-" + np.GetName() + "-"
			if npCompletedHash != "" && strings.HasPrefix(mdBootstrap, bootstrapPrefix) && mdBootstrap != bootstrapPrefix+npCompletedHash {
				a.legacyConfigInFlight = true
			}
			if currentMS != nil && currentMS.GetDeletionTimestamp().IsZero() {
				bootstrap, _, _ := unstructured.NestedString(backing.Object, "spec", "template", "spec", "bootstrap", "dataSecretName")
				childBootstrap, _, _ := unstructured.NestedString(currentMS.Object, "spec", "template", "spec", "bootstrap", "dataSecretName")
				observed, _, _ := unstructured.NestedInt64(currentMS.Object, "status", "observedGeneration")
				available, _, _ := unstructured.NestedInt64(currentMS.Object, "status", "availableReplicas")
				if bootstrap != "" && childBootstrap == bootstrap && observed >= currentMS.GetGeneration() && available >= 0 && available <= desired {
					a.configUpdated = int32(available)
					if targetErr == nil && specImage == image {
						var templateTargetsRelease bool
						if tmplVer, found, _ := unstructured.NestedString(backing.Object, "spec", "template", "spec", "version"); found && tmplVer != "" {
							templateTargetsRelease = tmplVer == target
						} else {
							templateTargetsRelease = bootstrap != "user-data-"+np.GetName()+"-"+np.GetAnnotations()[workerCurrentConfig]
						}
						if version == target || templateTargetsRelease {
							a.updated = int32(available)
						}
					}
				}
			}
			if condReason != "" {
				a.reason, a.failed = condReason, condFailed
				return a, nil
			}
			if olderSet != "" {
				a.reason = withActivityDetail(olderSet, activityDetail)
				return a, nil
			}
			if desired > 0 {
				if currentMS == nil {
					a.reason = withActivityDetail(fmt.Sprintf("Waiting for child MachineSet with current revision %s to be created", currentRev), activityDetail)
					return a, nil
				}
				obsGen, found, _ := unstructured.NestedInt64(currentMS.Object, "status", "observedGeneration")
				if !found || obsGen < currentMS.GetGeneration() {
					a.reason = withActivityDetail(fmt.Sprintf("Child MachineSet %s has not observed its current generation", currentMS.GetName()), activityDetail)
					return a, nil
				}
				avail, _, _ := unstructured.NestedInt64(currentMS.Object, "status", "availableReplicas")
				rep, _, _ := unstructured.NestedInt64(currentMS.Object, "status", "replicas")
				readyRep, _, _ := unstructured.NestedInt64(currentMS.Object, "status", "readyReplicas")
				if avail != desired || rep != desired || readyRep != desired {
					a.reason = withActivityDetail(fmt.Sprintf("Child MachineSet %s not fully ready (available: %d, ready: %d, replicas: %d, desired: %d)", currentMS.GetName(), avail, readyRep, rep, desired), activityDetail)
					return a, nil
				}
			}
		}
		value, found, err := unstructured.NestedInt64(backing.Object, "status", "updatedReplicas")
		if err != nil || (!found && desired != 0) || value != desired {
			a.reason = withActivityDetail(fmt.Sprintf("Waiting for CAPI MachineDeployment %s updatedReplicas (%d/%d)", backing.GetName(), value, desired), activityDetail)
			return a, nil
		}
	}
	if condReason != "" {
		a.reason, a.failed = condReason, condFailed
		return a, nil
	}
	if strategy == "InPlace" {
		if msg := backing.GetAnnotations()[workerInPlaceUpgradeFalse]; msg != "" {
			a.reason, a.failed = "InPlace worker rollout degraded: "+cleanConditionDetail(msg), true
			return a, nil
		}
	}
	if replicas, found, _ := unstructured.NestedInt64(np.Object, "spec", "replicas"); found && replicas != desired {
		a.reason = withActivityDetail(fmt.Sprintf("Waiting for NodePool spec.replicas (%d) to propagate to CAPI %s (currently %d)", replicas, backing.GetKind(), desired), activityDetail)
		return a, nil
	}
	observed, found, _ := unstructured.NestedInt64(backing.Object, "status", "observedGeneration")
	if !found || observed < backing.GetGeneration() {
		a.reason = withActivityDetail(fmt.Sprintf("Waiting for CAPI %s %s to observe generation %d (observed: %d)", backing.GetKind(), backing.GetName(), backing.GetGeneration(), observed), activityDetail)
		return a, nil
	}
	repCount, _, _ := unstructured.NestedInt64(backing.Object, "status", "replicas")
	readyCount, _, _ := unstructured.NestedInt64(backing.Object, "status", "readyReplicas")
	availCount, _, _ := unstructured.NestedInt64(backing.Object, "status", "availableReplicas")
	for _, field := range []string{"replicas", "readyReplicas", "availableReplicas"} {
		// CAPI's scalar v1beta1 zero counts are omitted from JSON.
		value, found, err := unstructured.NestedInt64(backing.Object, "status", field)
		if err != nil || (!found && desired != 0) || value != desired {
			a.reason = withActivityDetail(fmt.Sprintf("Waiting for CAPI %s %s nodes (replicas: %d/%d, ready: %d/%d, available: %d/%d)", backing.GetKind(), backing.GetName(), repCount, desired, readyCount, desired, availCount, desired), activityDetail)
			return a, nil
		}
	}
	if native, found, _ := unstructured.NestedMap(backing.Object, "status", "v1beta2"); found {
		fields := []string{"readyReplicas", "availableReplicas"}
		for _, field := range fields {
			value, found, _ := unstructured.NestedInt64(native, field)
			if !found || value != desired {
				a.reason = withActivityDetail(fmt.Sprintf("Waiting for CAPI %s %s v1beta2 %s (%d/%d)", backing.GetKind(), backing.GetName(), field, value, desired), activityDetail)
				return a, nil
			}
		}
	}
	if targetErr != nil || specImage != image || version != target {
		if specImage != image {
			a.reason = withActivityDetail("Waiting for NodePool target release actuation", activityDetail)
		} else {
			a.reason = withActivityDetail(fmt.Sprintf("Waiting for NodePool version %s (current: %s)", target, version), activityDetail)
		}
		return a, nil
	}
	for _, item := range conditions {
		c, _ := item.(map[string]interface{})
		if strings.HasPrefix(fmt.Sprint(c["type"]), "Updating") && c["status"] == "True" {
			a.reason = withActivityDetail("NodePool rollout actively in progress", activityDetail)
			return a, nil
		}
	}
	for _, req := range []struct{ typ, status string }{{"Ready", "True"}, {"UpdatingVersion", "False"}, {"UpdatingConfig", "False"}} {
		if !workerCondition(np, req.typ, req.status, np.GetGeneration()) {
			a.reason = withActivityDetail(describeMissingWorkerCondition(np, req.typ, req.status), activityDetail)
			return a, nil
		}
	}
	if tuningRefs := extractLocalRefs(np, "spec", "tuningConfig"); len(tuningRefs) > 0 {
		if !workerCondition(np, "ValidTuningConfig", "True", np.GetGeneration()) {
			a.reason = "Waiting for ValidTuningConfig condition on current generation"
			return a, nil
		}
		hasPerfProfile := false
		for _, item := range conditions {
			c, _ := item.(map[string]interface{})
			if typ, _ := c["type"].(string); strings.HasPrefix(typ, "performance.operator.openshift.io/") {
				hasPerfProfile = true
				break
			}
		}
		if !hasPerfProfile {
			reader := r.configReader()
			for _, ref := range tuningRefs {
				cm := &corev1.ConfigMap{}
				if err := reader.Get(ctx, client.ObjectKey{Namespace: np.GetNamespace(), Name: ref.Name}, cm); err != nil {
					if apierrors.IsNotFound(err) {
						continue
					}
					return a, err
				}
				if upgradev1alpha1.ConfigMapHasPerformanceProfile(cm) {
					hasPerfProfile = true
					break
				}
			}
		}
		if hasPerfProfile && !workerCondition(np, "performance.operator.openshift.io/Available", "True", np.GetGeneration()) {
			a.reason = "Waiting for Node Tuning PerformanceProfile Available condition on current generation"
			return a, nil
		}
	}
	if targetRollout := backing.GetAnnotations()[workerTargetRolloutConfig]; targetRollout != "" {
		if np.GetAnnotations()[workerCurrentRolloutConfig] == "" {
			a.reason = "Waiting for NodePool rollout baseline annotation to be initialized"
			return a, nil
		}
	}
	if np.GetAnnotations()[workerInProgressRolloutConfig] != "" {
		a.reason = "Waiting for NodePool rollout in-progress annotation to clear"
		return a, nil
	}
	hash := np.GetAnnotations()[workerCurrentConfig]
	bootstrap, _, _ := unstructured.NestedString(backing.Object, "spec", "template", "spec", "bootstrap", "dataSecretName")
	if hash == "" || bootstrap != "user-data-"+np.GetName()+"-"+hash {
		a.reason = withActivityDetail(fmt.Sprintf("Waiting for CAPI %s bootstrap dataSecretName to match NodePool config hash", backing.GetKind()), activityDetail)
		return a, nil
	}
	if strategy == "InPlace" {
		// HCCO writes current=target only after every guest node completes its MCD
		// config hash. This is stronger than per-Machine version annotations, whose
		// last-machine update can be skipped by HCCO's early completion return.
		if backing.GetAnnotations()[workerTargetConfig] != hash || backing.GetAnnotations()[workerCurrentConfig] != hash {
			a.reason = withActivityDetail(fmt.Sprintf("Waiting for InPlace MachineSet config hash convergence (%d/%d updated)", a.updated, desired), activityDetail)
			return a, nil
		}
		var healthy, unhealthy int64
		versions, _, _ := unstructured.NestedSlice(np.Object, "status", "nodesInfo", "nodeVersions")
		for _, item := range versions {
			v, _ := item.(map[string]interface{})
			r, _, _ := unstructured.NestedInt64(v, "readyNodeCount")
			u, _, _ := unstructured.NestedInt64(v, "unreadyNodeCount")
			healthy += r
			unhealthy += u
		}
		if healthy != desired || unhealthy != 0 {
			a.reason = withActivityDetail(fmt.Sprintf("Waiting for healthy guest nodes (ready: %d/%d, unready: %d)", healthy, desired, unhealthy), activityDetail)
			return a, nil
		}
		a.updated, a.ready = int32(desired), int32(desired)
	}
	if a.updated != int32(desired) || a.ready != int32(desired) || a.total != int32(desired) {
		a.reason = withActivityDetail(fmt.Sprintf("Waiting for worker node counts to match desired capacity (updated: %d/%d, ready: %d/%d)", a.updated, desired, a.ready, desired), activityDetail)
		return a, nil
	}
	a.complete, a.reason = true, ""
	return a, nil
}

func parseInPlaceUpgradedCount(msg, target string) (int64, bool) {
	_, reported, found := strings.Cut(msg, "Target Config version: ")
	if !found {
		return 0, false
	}
	reported, _, found = strings.Cut(reported, ". Total Nodes:")
	if !found || reported != target {
		return 0, false
	}
	idx := strings.LastIndex(msg, "Upgraded: ")
	if idx == -1 {
		return 0, false
	}
	raw := strings.TrimSpace(msg[idx+len("Upgraded: "):])
	count, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return count, true
}
