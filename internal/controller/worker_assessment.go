package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var gvkMachineDeployment = schema.GroupVersionKind{Group: "cluster.x-k8s.io", Version: "v1beta1", Kind: "MachineDeployment"}
var gvkMachineSet = schema.GroupVersionKind{Group: "cluster.x-k8s.io", Version: "v1beta1", Kind: "MachineSet"}

const workerPoolAnnotation = "hypershift.openshift.io/nodePool"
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
	baseline, err := strconv.ParseInt(np.GetAnnotations()[workerLockGeneration], 10, 64)
	if owned && pause == "true" && err == nil && np.GetGeneration() >= baseline && np.GetGeneration() <= baseline+1 {
		observed.SetGeneration(baseline)
		// A held ConfigMap change is desired work, not necessarily delegated work.
		// Ignore it only while the verified config snapshot is unchanged; assessWorker
		// still proves the actual CAPI generation, bootstrap hash and population.
		snapshot := np.GetAnnotations()[workerLockConfig]
		if snapshot != "" && snapshot == np.GetAnnotations()[workerCurrentConfig] {
			conditions, _, _ := unstructured.NestedSlice(observed.Object, "status", "conditions")
			for _, item := range conditions {
				condition, _ := item.(map[string]interface{})
				if condition["type"] == "UpdatingConfig" {
					condition["status"] = "False"
				}
			}
			_ = unstructured.SetNestedSlice(observed.Object, conditions, "status", "conditions")
		}
	}
	image, _, _ := unstructured.NestedString(np.Object, "spec", "release", "image")
	return r.assessWorker(ctx, observed, hcu.Name, image)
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
		if rolloutCfg := np.GetAnnotations()[workerCurrentRolloutConfig]; rolloutCfg != "" {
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
	reason                string
	configUpdated         int32
	rolloutTarget         string
}

// assessWorkerForPlan adds configuration intent to the underlying quiescence
// proof. A same-version rollout cannot be proven by release counts alone.
func (r *HostedClusterUpgradeReconciler) assessWorkerForPlan(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, np *unstructured.Unstructured) (workerAssessment, error) {
	a, err := r.assessWorker(ctx, np, hcu.Name, hcu.Spec.TargetReleaseImage)
	if err != nil {
		return a, err
	}
	config, tuning := upgradev1alpha1.ResolveNodePoolDesiredConfig(hcu.Spec, nodePoolGroupName(np), np.GetName())
	if npConfigNeedsUpdate(np, config, tuning) {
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
	current := np.GetAnnotations()[workerCurrentRolloutConfig]
	inProgress := np.GetAnnotations()[workerInProgressRolloutConfig]
	if baseline != "" {
		a.updated = 0
		// Current/baseline exclude the release version. In-progress/target include
		// it, so compare only within each hash domain.
		if (current != "" && current != baseline) || (inProgress != "" && inProgress == a.rolloutTarget) {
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
	} else if inProgress != "" && inProgress == a.rolloutTarget {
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
	for _, item := range conditions {
		c, _ := item.(map[string]interface{})
		typ, _ := c["type"].(string)
		status, _ := c["status"].(string)
		reason, _ := c["reason"].(string)
		message, _ := c["message"].(string)
		switch {
		case (typ == "UpdatingConfig" || typ == "UpdatingVersion") && reason == "InplaceUpgradeFailed":
			condReason = "InPlace worker rollout failed: " + message
		case typ == "ValidMachineConfig" && status == "False":
			condReason = "Invalid NodePool config: " + message
		case typ == "ValidTuningConfig" && status == "False":
			condReason = "Invalid NodePool tuningConfig: " + message
		case typ == "performance.operator.openshift.io/Degraded" && status == "True":
			condReason = "NodePool performance profile degraded: " + message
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
			a.reason = condReason
		} else {
			a.reason = "Unsupported or missing worker upgrade strategy"
		}
		return a, nil
	}
	err := r.Get(ctx, client.ObjectKey{Namespace: WorkerControlPlaneNamespace(np.GetNamespace(), clusterName), Name: np.GetName()}, backing)
	if apierrors.IsNotFound(err) {
		if condReason != "" {
			a.reason = condReason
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
			a.reason = condReason
		} else {
			a.reason = "CAPI worker ownership mismatch or deletion in progress"
		}
		return a, nil
	}
	a.rolloutTarget = backing.GetAnnotations()[workerTargetRolloutConfig]
	desired, found, _ := unstructured.NestedInt64(backing.Object, "spec", "replicas")
	if !found || desired < 0 {
		if condReason != "" {
			a.reason = condReason
		}
		return a, nil
	}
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
					a.reason = condReason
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
				a.reason = condReason
				return a, nil
			}
			if olderSet != "" {
				a.reason = olderSet
				return a, nil
			}
			if desired > 0 {
				if currentMS == nil {
					a.reason = fmt.Sprintf("Waiting for child MachineSet with current revision %s to be created", currentRev)
					return a, nil
				}
				obsGen, found, _ := unstructured.NestedInt64(currentMS.Object, "status", "observedGeneration")
				if !found || obsGen < currentMS.GetGeneration() {
					a.reason = fmt.Sprintf("Child MachineSet %s has not observed its current generation", currentMS.GetName())
					return a, nil
				}
				avail, _, _ := unstructured.NestedInt64(currentMS.Object, "status", "availableReplicas")
				rep, _, _ := unstructured.NestedInt64(currentMS.Object, "status", "replicas")
				readyRep, _, _ := unstructured.NestedInt64(currentMS.Object, "status", "readyReplicas")
				if avail != desired || rep != desired || readyRep != desired {
					a.reason = fmt.Sprintf("Child MachineSet %s not fully ready (available: %d, desired: %d)", currentMS.GetName(), avail, desired)
					return a, nil
				}
			}
		}
		value, found, err := unstructured.NestedInt64(backing.Object, "status", "updatedReplicas")
		if err != nil || (!found && desired != 0) || value != desired {
			return a, nil
		}
	}
	if condReason != "" {
		a.reason = condReason
		return a, nil
	}
	if strategy == "InPlace" {
		if msg := backing.GetAnnotations()[workerInPlaceUpgradeFalse]; msg != "" {
			a.reason = "InPlace worker rollout degraded: " + msg
			return a, nil
		}
	}
	if replicas, found, _ := unstructured.NestedInt64(np.Object, "spec", "replicas"); found && replicas != desired {
		return a, nil
	}
	observed, found, _ := unstructured.NestedInt64(backing.Object, "status", "observedGeneration")
	if !found || observed < backing.GetGeneration() {
		return a, nil
	}
	for _, field := range []string{"replicas", "readyReplicas", "availableReplicas"} {
		// CAPI's scalar v1beta1 zero counts are omitted from JSON.
		value, found, err := unstructured.NestedInt64(backing.Object, "status", field)
		if err != nil || (!found && desired != 0) || value != desired {
			return a, nil
		}
	}
	if native, found, _ := unstructured.NestedMap(backing.Object, "status", "v1beta2"); found {
		fields := []string{"readyReplicas", "availableReplicas"}
		for _, field := range fields {
			value, found, _ := unstructured.NestedInt64(native, field)
			if !found || value != desired {
				return a, nil
			}
		}
	}
	if targetErr != nil || specImage != image || version != target {
		return a, nil
	}
	for typ, status := range map[string]string{"Ready": "True", "UpdatingVersion": "False", "UpdatingConfig": "False"} {
		if !workerCondition(np, typ, status, np.GetGeneration()) {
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
	for _, item := range conditions {
		c, _ := item.(map[string]interface{})
		if strings.HasPrefix(fmt.Sprint(c["type"]), "Updating") && c["status"] == "True" {
			return a, nil
		}
	}
	if targetRollout := backing.GetAnnotations()[workerTargetRolloutConfig]; targetRollout != "" {
		if np.GetAnnotations()[workerCurrentRolloutConfig] == "" {
			a.reason = "Waiting for NodePool rollout baseline annotation to be initialized"
			return a, nil
		}
		if np.GetAnnotations()[workerInProgressRolloutConfig] != "" {
			a.reason = "Waiting for NodePool rollout in-progress annotation to clear"
			return a, nil
		}
	}
	hash := np.GetAnnotations()[workerCurrentConfig]
	bootstrap, _, _ := unstructured.NestedString(backing.Object, "spec", "template", "spec", "bootstrap", "dataSecretName")
	if hash == "" || bootstrap != "user-data-"+np.GetName()+"-"+hash {
		return a, nil
	}
	if strategy == "InPlace" {
		// HCCO writes current=target only after every guest node completes its MCD
		// config hash. This is stronger than per-Machine version annotations, whose
		// last-machine update can be skipped by HCCO's early completion return.
		if backing.GetAnnotations()[workerTargetConfig] != hash || backing.GetAnnotations()[workerCurrentConfig] != hash {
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
			return a, nil
		}
		a.updated, a.ready = int32(desired), int32(desired)
	}
	if a.updated != int32(desired) || a.ready != int32(desired) || a.total != int32(desired) {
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
