package controller

import (
	"context"
	"fmt"
	"strings"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	configv1 "github.com/openshift/api/config/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

var gvkHCP = gvkHC.GroupVersion().WithKind("HostedControlPlane")

// In OpenShift, ClusterVersionUpgradeable gates minor/major version upgrades,
// never z-stream patch updates within the same minor release.
func canInitiateControlPlane(hc *unstructured.Unstructured, currentRelease, nextRelease string) error {
	currMajor, currMinor, currErr := upgradev1alpha1.GetMajorMinor(currentRelease)
	nextMajor, nextMinor, nextErr := upgradev1alpha1.GetMajorMinor(nextRelease)
	if currErr == nil && nextErr == nil && currMajor == nextMajor && currMinor == nextMinor {
		return nil
	}
	platform, _, _ := unstructured.NestedString(hc.Object, "spec", "platform", "type")
	conditions, _, _ := unstructured.NestedSlice(hc.Object, "status", "conditions")
	var reason, message string
	for _, item := range conditions {
		c, _ := item.(map[string]interface{})
		if c["type"] != "ClusterVersionUpgradeable" {
			continue
		}
		if c["status"] == "True" {
			return nil
		}
		reason, _ = c["reason"].(string)
		message, _ = c["message"].(string)
		// TODO(OCPBUGS-130965): Remove once OCP 4.22 backports OCPBUGS-130965 or 4.22 reaches EOL.
		if c["status"] == "False" && platform != "IBMCloud" && platform != "PowerVS" &&
			upgradev1alpha1.IsOCP422MigratorDeletesBug(currentRelease, reason, message) {
			return nil
		}
	}
	if reason != "" || message != "" {
		return fmt.Errorf("a minor control plane upgrade requires ClusterVersionUpgradeable=True (%s: %s)", reason, message)
	}
	return fmt.Errorf("a minor control plane upgrade requires ClusterVersionUpgradeable=True")
}

// Workers remain at their actual versions throughout all CP hops. A numerically
// valid CP path can still violate HyperShift's same-major n-3 worker skew.
func (r *HostedClusterUpgradeReconciler) validateControlPlaneWorkerSkew(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured) error {
	_, current := GetHostedClusterCurrentRelease(hc)
	path := []string{current}
	for _, image := range []string{hcu.Spec.IntermediateReleaseImage, hcu.Spec.TargetReleaseImage} {
		if image == "" {
			continue
		}
		version, err := upgradev1alpha1.ExtractVersion(image)
		if err != nil {
			return err
		}
		if upgradev1alpha1.IsUpstreamGreater(current, version) {
			path = append(path, version)
		}
	}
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
		version, _, _ := unstructured.NestedString(np.Object, "status", "version")
		versions := []string{version}
		buckets, found, err := unstructured.NestedSlice(np.Object, "status", "nodesInfo", "nodeVersions")
		if err != nil {
			return fmt.Errorf("NodePool %q has invalid status.nodesInfo.nodeVersions: %w", np.GetName(), err)
		}
		if !found || len(buckets) == 0 {
			if !r.isZeroScaledNodePool(ctx, &np, hcu.Name) {
				return fmt.Errorf("NodePool %q is missing actual node version buckets; cannot prove planned CP skew", np.GetName())
			}
		} else {
			for _, item := range buckets {
				bucket, _ := item.(map[string]interface{})
				version, _ := bucket["ocpVersion"].(string)
				versions = append(versions, version)
			}
		}
		for _, worker := range versions {
			workerNorm, err := upgradev1alpha1.GetNormalizedOCPMinor(worker)
			if _, versionErr := upgradev1alpha1.ExtractVersion(worker); err != nil || versionErr != nil {
				return fmt.Errorf("NodePool %q has missing or invalid actual worker version %q", np.GetName(), worker)
			}
			for _, cp := range path {
				cpNorm, err := upgradev1alpha1.GetNormalizedOCPMinor(cp)
				if err != nil || workerNorm > cpNorm || cpNorm-workerNorm > 3 || upgradev1alpha1.IsUpstreamGreater(cp, worker) {
					return fmt.Errorf("NodePool %q worker %s violates n-3 skew at planned CP %s", np.GetName(), worker, cp)
				}
			}
		}
	}
	return nil
}

// platformHasCloudNetworkConfigController returns true for platforms where CNO deploys
// cloud-network-config-controller (AWS, Azure, GCP, OpenStack).
// Non-cloud platforms (Agent, KubeVirt, None, IBMCloud, PowerVS) never deploy it.
func platformHasCloudNetworkConfigController(platform string) bool {
	switch platform {
	case "AWS", "Azure", "GCP", "OpenStack":
		return true
	default:
		return false
	}
}

// isUpstreamCNOBug checks for the known upstream HyperShift bug (fixed in commit 36afffc64f)
// where CPO expects cloud-network-config-controller on non-cloud platforms.
// TODO: Remove this workaround once managed clusters are upgraded to HyperShift incorporating commit 36afffc64f.
func isUpstreamCNOBug(componentName, compMsg, platform string, available bool) bool {
	if componentName != "cluster-network-operator" || !available {
		return false
	}
	if platformHasCloudNetworkConfigController(platform) {
		return false
	}
	return strings.Contains(compMsg, "cloud-network-config-controller")
}

// isControlPlaneVersionCNOBugTolerated tolerates controlPlaneVersion staying in Partial
// when caused by the upstream HyperShift CNO bug on non-cloud platforms.
// TODO: Remove this workaround once managed clusters run HyperShift with commit 36afffc64f.
func isControlPlaneVersionCNOBugTolerated(hc *unstructured.Unstructured, version, image string) bool {
	platform, _, _ := unstructured.NestedString(hc.Object, "spec", "platform", "type")
	if platformHasCloudNetworkConfigController(platform) {
		return false
	}
	cpLatest := latestRelease(hc, "controlPlaneVersion")
	if cpLatest["state"] != "Partial" {
		return false
	}
	// Verify guest ClusterVersion status is fully completed at the expected version and payload.
	latest := latestRelease(hc, "version")
	completed, _ := latest["image"].(string)
	if latest["state"] != "Completed" || latest["version"] != version || !samePayload(completed, image) {
		return false
	}
	// Verify controlPlaneVersion desired image matches expected image
	cpDesired, _, _ := unstructured.NestedString(hc.Object, "status", "controlPlaneVersion", "desired", "image")
	if cpDesired != "" && !samePayload(cpDesired, image) {
		return false
	}
	cpCompleted, _ := cpLatest["image"].(string)
	return cpLatest["version"] == version && samePayload(cpCompleted, image)
}

// Payload identity is independent of registry mirrors and human-readable tags.
// Never fall back to version equality when comparing immutable payloads.
func samePayload(a, b string) bool {
	return upgradev1alpha1.SamePayload(a, b)
}

func latestRelease(hc *unstructured.Unstructured, field string) map[string]interface{} {
	history, _, _ := unstructured.NestedSlice(hc.Object, "status", field, "history")
	if len(history) > 0 {
		entry, _ := history[0].(map[string]interface{})
		return entry
	}
	return nil
}

// lacksControlPlaneVersionStatus accepts only absent status or a zero-valued
// ControlPlaneVersionStatus{"desired": {"image": "", "version": ""}}. Incomplete
// or malformed management evidence must not select the legacy proof.
func lacksControlPlaneVersionStatus(obj *unstructured.Unstructured) bool {
	value, found, err := unstructured.NestedFieldNoCopy(obj.Object, "status", "controlPlaneVersion")
	if err != nil {
		return false
	}
	if !found {
		return true
	}
	cpv, isObject := value.(map[string]interface{})
	if !isObject {
		return false
	}
	for k, v := range cpv {
		if k != "desired" {
			return false
		}
		desired, ok := v.(map[string]interface{})
		if !ok {
			return false
		}
		for dk, dv := range desired {
			switch dk {
			case "image", "version", "url":
				if s, ok := dv.(string); !ok || s != "" {
					return false
				}
			case "channels":
				if ch, ok := dv.([]interface{}); !ok || len(ch) != 0 {
					return false
				}
			default:
				return false
			}
		}
	}
	return true
}

func isPreControlPlaneVersionBackport(version string) bool {
	major, _, err := upgradev1alpha1.GetMajorMinor(version)
	return err == nil && major == 4 && !upgradev1alpha1.IsUpstreamGreater("4.20.24", version)
}

// hcpConditionsFresh verifies HostedControlPlane generation freshness via Available=True
// and ReconciliationActive=True when neither resource has management history.
func hcpConditionsFresh(hcp *unstructured.Unstructured) bool {
	if hcp.GetGeneration() < 1 {
		return false
	}
	conds, found, _ := unstructured.NestedSlice(hcp.Object, "status", "conditions")
	if !found {
		return false
	}
	for _, required := range []string{"Available", "ReconciliationActive"} {
		matched := false
		for _, item := range conds {
			cm, ok := item.(map[string]interface{})
			if !ok || cm["type"] != required {
				continue
			}
			status, _ := cm["status"].(string)
			obs, hasObs, _ := unstructured.NestedInt64(cm, "observedGeneration")
			if status == "True" && hasObs && obs >= hcp.GetGeneration() {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// plannedControlPlaneRelease adopts only an active request on this plan, never
// selects a hop from historical Completed state over a newer external request.
func plannedControlPlaneRelease(hc *unstructured.Unstructured, hcu *upgradev1alpha1.HostedClusterUpgrade) (string, error) {
	baseline, current := GetHostedClusterCurrentRelease(hc)
	next := hcu.Spec.TargetReleaseImage
	intermediateActive := false
	if intermediate := hcu.Spec.IntermediateReleaseImage; intermediate != "" {
		v, _ := upgradev1alpha1.ExtractVersion(intermediate)
		if upgradev1alpha1.IsUpstreamGreater(current, v) {
			next = intermediate
			intermediateActive = true
		}
	}
	active := ""
	requests := []string{}
	desired, _, _ := unstructured.NestedString(hc.Object, "spec", "release", "image")
	requests = append(requests, desired)
	for _, field := range []string{"version", "controlPlaneVersion"} {
		image, _, _ := unstructured.NestedString(hc.Object, "status", field, "desired", "image")
		requests = append(requests, image)
		latest := latestRelease(hc, field)
		if latest["state"] == "Partial" {
			image, _ := latest["image"].(string)
			requests = append(requests, image)
		}
	}
	for _, image := range requests {
		if image == "" || samePayload(image, baseline) {
			continue
		}
		candidate := ""
		plannedCandidates := []string{hcu.Spec.TargetReleaseImage}
		if intermediateActive {
			plannedCandidates = []string{hcu.Spec.IntermediateReleaseImage, hcu.Spec.TargetReleaseImage}
		}
		for _, planned := range plannedCandidates {
			if samePayload(image, planned) {
				candidate = planned
			}
		}
		if candidate == "" || (active != "" && !samePayload(active, candidate)) {
			return "", fmt.Errorf("conflicting in-flight control plane payload; refusing to replace the current request")
		}
		active = candidate
	}
	if active != "" {
		return active, nil
	}
	targetVersion, _ := upgradev1alpha1.ExtractVersion(next)
	if current == targetVersion && !samePayload(baseline, next) {
		return "", fmt.Errorf("same-version control plane payload replacement is unsupported")
	}
	return next, nil
}

// isZeroScaledNodePool verifies that a NodePool with empty status.nodesInfo.nodeVersions
// legitimately has zero machines. Static spec.replicas=0 pools pass when status.replicas
// is 0 (and any existing CAPI workload also reports 0 desired/actual replicas). Scale-from-zero
// autoscaled pools (spec.autoScaling.min=0, where CEL forbids spec.replicas) must be
// positively proven empty via their authoritative CAPI MachineDeployment/MachineSet.
func (r *HostedClusterUpgradeReconciler) isZeroScaledNodePool(ctx context.Context, np *unstructured.Unstructured, clusterName string) bool {
	if np == nil {
		return false
	}
	statusRep, hasStatusRep, _ := unstructured.NestedInt64(np.Object, "status", "replicas")
	if hasStatusRep && statusRep != 0 {
		return false
	}
	specRep, hasSpecRep, _ := unstructured.NestedInt64(np.Object, "spec", "replicas")
	autoMin, hasAutoMin, _ := unstructured.NestedInt64(np.Object, "spec", "autoScaling", "min")
	staticZero := hasSpecRep && specRep == 0
	autoZero := !hasSpecRep && hasAutoMin && autoMin == 0
	if !staticZero && !autoZero {
		return false
	}
	if r == nil || r.Client == nil || clusterName == "" {
		return staticZero
	}
	strategy, _, _ := unstructured.NestedString(np.Object, "spec", "management", "upgradeType")
	backing := &unstructured.Unstructured{}
	switch strategy {
	case "Replace":
		backing.SetGroupVersionKind(gvkMachineDeployment)
	case "InPlace":
		backing.SetGroupVersionKind(gvkMachineSet)
	default:
		return false
	}
	cpNS := WorkerControlPlaneNamespace(np.GetNamespace(), clusterName)
	err := r.Get(ctx, client.ObjectKey{Namespace: cpNS, Name: np.GetName()}, backing)
	if apierrors.IsNotFound(err) {
		return staticZero
	}
	if err != nil {
		return false
	}
	if backing.GetAnnotations()[workerPoolAnnotation] != client.ObjectKeyFromObject(np).String() || !backing.GetDeletionTimestamp().IsZero() {
		return false
	}
	desired, hasDesired, _ := unstructured.NestedInt64(backing.Object, "spec", "replicas")
	if !hasDesired || desired != 0 {
		return false
	}
	obsGen, hasObs, _ := unstructured.NestedInt64(backing.Object, "status", "observedGeneration")
	if !hasObs || obsGen < backing.GetGeneration() {
		return false
	}
	for _, field := range []string{"replicas", "readyReplicas", "availableReplicas"} {
		if val, found, fErr := unstructured.NestedInt64(backing.Object, "status", field); fErr != nil || (found && val != 0) {
			return false
		}
	}
	if strategy == "Replace" {
		msList := &unstructured.UnstructuredList{}
		msList.SetGroupVersionKind(gvkMachineSet)
		if err := r.List(ctx, msList, client.InNamespace(cpNS)); err != nil {
			return false
		}
		for i := range msList.Items {
			ms := &msList.Items[i]
			if ms.GetLabels()[workerDeploymentNameLabel] != backing.GetName() {
				continue
			}
			if !ms.GetDeletionTimestamp().IsZero() {
				return false
			}
			if cDesired, cFound, _ := unstructured.NestedInt64(ms.Object, "spec", "replicas"); !cFound || cDesired != 0 {
				return false
			}
			for _, field := range []string{"replicas", "readyReplicas", "availableReplicas"} {
				if val, found, fErr := unstructured.NestedInt64(ms.Object, "status", field); fErr != nil || (found && val != 0) {
					return false
				}
			}
		}
	}
	return true
}

func (r *HostedClusterUpgradeReconciler) nodePoolProvenAtOrAbove(ctx context.Context, np *unstructured.Unstructured, clusterName, minVer string) bool {
	if np == nil || minVer == "" {
		return false
	}
	specImg, _, _ := unstructured.NestedString(np.Object, "spec", "release", "image")
	specVer, specErr := upgradev1alpha1.ExtractVersion(specImg)
	if specErr == nil && upgradev1alpha1.IsUpstreamGreater(specVer, minVer) {
		return false
	}
	statusRaw, _, _ := unstructured.NestedString(np.Object, "status", "version")
	if statusRaw != "" {
		statusVer, err := upgradev1alpha1.ExtractVersion(statusRaw)
		if err != nil || upgradev1alpha1.IsUpstreamGreater(statusVer, minVer) {
			return false
		}
	} else if specErr != nil {
		return false
	}
	buckets, found, err := unstructured.NestedSlice(np.Object, "status", "nodesInfo", "nodeVersions")
	if err != nil {
		return false
	}
	if !found || len(buckets) == 0 {
		return r.isZeroScaledNodePool(ctx, np, clusterName)
	}
	for _, item := range buckets {
		bucket, ok := item.(map[string]interface{})
		if !ok {
			return false
		}
		ocpVer, _ := bucket["ocpVersion"].(string)
		v, err := upgradev1alpha1.ExtractVersion(ocpVer)
		if err != nil || upgradev1alpha1.IsUpstreamGreater(v, minVer) {
			return false
		}
	}
	return true
}

// resolveInitialVersion returns the lowest observed semantic version across the
// HostedCluster and its associated NodePools so adopting an already-advanced
// control plane over older workers preserves the true origin version for both
// intermediate virtualization gates and Prometheus version labels.
func (r *HostedClusterUpgradeReconciler) resolveInitialVersion(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured) string {
	if hc == nil {
		return ""
	}
	hcImg, origin := GetHostedClusterCurrentRelease(hc)
	if _, err := upgradev1alpha1.ExtractVersion(origin); err != nil {
		origin = ""
		specImg, _, _ := unstructured.NestedString(hc.Object, "spec", "release", "image")
		if hcImg == "" || samePayload(hcImg, specImg) {
			if v, sErr := upgradev1alpha1.ExtractVersion(specImg); sErr == nil {
				origin = v
			}
		}
	}
	if origin == "" || hcu == nil {
		return origin
	}
	pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return ""
	}
	for i := range pools.Items {
		np := &pools.Items[i]
		cluster, _, _ := unstructured.NestedString(np.Object, "spec", "clusterName")
		if cluster != hcu.Name {
			continue
		}
		consider := func(v string) {
			if v != "" && upgradev1alpha1.IsUpstreamGreater(v, origin) {
				origin = v
			}
		}
		specImg, _, _ := unstructured.NestedString(np.Object, "spec", "release", "image")
		specVer, specErr := upgradev1alpha1.ExtractVersion(specImg)
		if specErr == nil {
			consider(specVer)
		}
		statusRaw, _, _ := unstructured.NestedString(np.Object, "status", "version")
		if statusRaw != "" {
			statusVer, err := upgradev1alpha1.ExtractVersion(statusRaw)
			if err != nil {
				return ""
			}
			consider(statusVer)
		} else if specErr != nil {
			return ""
		}
		buckets, found, err := unstructured.NestedSlice(np.Object, "status", "nodesInfo", "nodeVersions")
		if err != nil {
			return ""
		}
		if !found || len(buckets) == 0 {
			if !r.isZeroScaledNodePool(ctx, np, hcu.Name) {
				return ""
			}
			continue
		}
		for _, item := range buckets {
			bucket, ok := item.(map[string]interface{})
			if !ok {
				return ""
			}
			ocpVer, _ := bucket["ocpVersion"].(string)
			v, vErr := upgradev1alpha1.ExtractVersion(ocpVer)
			if vErr != nil || v == "" {
				return ""
			}
			consider(v)
		}
	}
	return origin
}

// upgradeUsesIntermediate reports whether Spec.IntermediateReleaseImage is part of
// this upgrade's active or completed path. It fails closed (returns true) unless
// persisted origin, control plane, and all associated NodePools are positively
// proven to be at or above the intermediate version.
func (r *HostedClusterUpgradeReconciler) upgradeUsesIntermediate(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured) bool {
	if hcu == nil || hcu.Spec.IntermediateReleaseImage == "" {
		return false
	}
	intVer, err := upgradev1alpha1.ExtractVersion(hcu.Spec.IntermediateReleaseImage)
	if err != nil || intVer == "" {
		return true
	}
	if hcu.Status.InitialVersion != "" {
		initVer, err := upgradev1alpha1.ExtractVersion(hcu.Status.InitialVersion)
		if err != nil || upgradev1alpha1.IsUpstreamGreater(initVer, intVer) {
			return true
		}
	}
	if hc == nil {
		return hcu.Status.Phase != upgradev1alpha1.PhaseCompleted || hcu.Status.InitialVersion == ""
	}
	cpImg, cpVer := GetHostedClusterCurrentRelease(hc)
	if _, err := upgradev1alpha1.ExtractVersion(cpVer); err != nil {
		cpVer = ""
		specImg, _, _ := unstructured.NestedString(hc.Object, "spec", "release", "image")
		if cpImg == "" || samePayload(cpImg, specImg) {
			cpVer, _ = upgradev1alpha1.ExtractVersion(specImg)
		}
	}
	if cpVer == "" {
		return hcu.Status.Phase != upgradev1alpha1.PhaseCompleted || hcu.Status.InitialVersion == ""
	}
	if _, err := upgradev1alpha1.ExtractVersion(cpVer); err != nil || upgradev1alpha1.IsUpstreamGreater(cpVer, intVer) {
		return true
	}
	if hcu.Status.Phase == upgradev1alpha1.PhaseCompleted {
		return hcu.Status.InitialVersion == ""
	}
	pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return true
	}
	for i := range pools.Items {
		cluster, _, _ := unstructured.NestedString(pools.Items[i].Object, "spec", "clusterName")
		if cluster == hcu.Name && !r.nodePoolProvenAtOrAbove(ctx, &pools.Items[i], hcu.Name, intVer) {
			return true
		}
	}
	return false
}

func (r *HostedClusterUpgradeReconciler) verifyControlPlane(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured, image string) error {
	_, err := r.verifyControlPlaneProof(ctx, hcu, hc, image)
	return err
}

func (r *HostedClusterUpgradeReconciler) verifyControlPlaneReleaseSettled(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured, image string) error {
	_, err := r.verifyControlPlaneProofWithOptions(ctx, hcu, hc, image, false)
	return err
}

func isControlPlaneVersionRolloutActive(hc *unstructured.Unstructured, requested string) bool {
	if hc == nil || requested == "" {
		return false
	}
	baseline, _ := GetHostedClusterCurrentRelease(hc)
	if !samePayload(baseline, requested) {
		return true
	}
	version, err := upgradev1alpha1.ExtractVersion(requested)
	if err != nil {
		return false
	}
	if isPreControlPlaneVersionBackport(version) && lacksControlPlaneVersionStatus(hc) {
		return false
	}
	latest := latestRelease(hc, "controlPlaneVersion")
	completed, _ := latest["image"].(string)
	if latest["state"] == "Completed" && latest["version"] == version && samePayload(completed, requested) {
		return false
	}
	if latest["state"] == "Partial" && isControlPlaneVersionCNOBugTolerated(hc, version, requested) {
		return false
	}
	return true
}

// A proof describes the exact objects used by management verification, not fresh
// metadata sampled later. It stays local to one gate/action, never a reconciler.
type managementProof struct {
	hcUID, hcpUID               types.UID
	hcGeneration, hcpGeneration int64
}

func (r *HostedClusterUpgradeReconciler) verifyControlPlaneProof(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured, image string) (managementProof, error) {
	return r.verifyControlPlaneProofWithOptions(ctx, hcu, hc, image, true)
}

func (r *HostedClusterUpgradeReconciler) verifyControlPlaneProofWithOptions(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured, image string, checkMirrors bool) (managementProof, error) {
	var proof managementProof
	if hc.GetUID() == "" || hc.GetGeneration() < 1 {
		return proof, fmt.Errorf("HostedCluster identity/generation unavailable")
	}
	if err := rejectUnsupportedClusterModes(hc); err != nil {
		return proof, err
	}
	if installing, err := r.checkControlPlaneRolloutHealth(hc); err != nil {
		return proof, err
	} else if installing {
		return proof, fmt.Errorf("HostedCluster installation is not complete")
	}
	version, err := upgradev1alpha1.ExtractVersion(image)
	if err != nil {
		baseline, baselineVersion := GetHostedClusterCurrentRelease(hc)
		if !samePayload(baseline, image) || baselineVersion == "" {
			return proof, err
		}
		version = baselineVersion
	}
	desired, _, _ := unstructured.NestedString(hc.Object, "spec", "release", "image")
	if !samePayload(desired, image) {
		return proof, fmt.Errorf("HostedCluster requested payload does not match expected release")
	}
	// Releases <= 4.20.24 shipped before the CNTRLPLANE-2914 backport (2483fff7a1).
	// A missing HC field alone is not legacy evidence: propagation can lag HCP.
	legacyNoCPVersion := isPreControlPlaneVersionBackport(version) && lacksControlPlaneVersionStatus(hc)
	fields := []string{"version", "controlPlaneVersion"}
	if legacyNoCPVersion {
		fields = []string{"version"}
	}
	for _, field := range fields {
		latest := latestRelease(hc, field)
		completed, _ := latest["image"].(string)
		if latest["state"] != "Completed" || latest["version"] != version || !samePayload(completed, image) {
			if field == "controlPlaneVersion" && latest["state"] == "Partial" && isControlPlaneVersionCNOBugTolerated(hc, version, image) {
				// Upstream HyperShift bug (fixed in 36afffc64f): on non-cloud platforms,
				// controlPlaneVersion remains Partial because CNO expects cloud-network-config-controller.
				// Guest version is Completed at expected payload and version.
				continue
			}
			return proof, fmt.Errorf("waiting for latest %s Completed history with exact expected payload and version", field)
		}
		if requested, _, _ := unstructured.NestedString(hc.Object, "status", field, "desired", "image"); requested != "" && !samePayload(requested, image) {
			return proof, fmt.Errorf("%s desired payload conflicts with expected release", field)
		}
	}
	if _, err := r.checkClusterInstallingAndHealth(hc); err != nil {
		return proof, err
	}
	hcp := &unstructured.Unstructured{}
	hcp.SetGroupVersionKind(gvkHCP)
	if err := r.Get(ctx, client.ObjectKey{Namespace: WorkerControlPlaneNamespace(hcu.Namespace, hcu.Name), Name: hcu.Name}, hcp); err != nil {
		return proof, fmt.Errorf("waiting for HostedControlPlane: %w", err)
	}
	effective, _, _ := unstructured.NestedString(hcp.Object, "spec", "releaseImage")
	management, found, managementErr := unstructured.NestedString(hcp.Object, "spec", "controlPlaneReleaseImage")
	if managementErr != nil || (found && !samePayload(management, image)) {
		return proof, fmt.Errorf("HCP management release override conflicts with expected payload")
	}
	if err := upgradev1alpha1.RejectAutoNode(hcp); err != nil {
		return proof, err
	}
	observed, _, _ := unstructured.NestedInt64(hc.Object, "status", "controlPlaneVersion", "observedGeneration")
	freshManagement := observed >= hcp.GetGeneration()
	if legacyNoCPVersion {
		if !lacksControlPlaneVersionStatus(hcp) {
			return proof, fmt.Errorf("waiting for HostedControlPlane controlPlaneVersion status to propagate to HostedCluster")
		}
		freshManagement = hcpConditionsFresh(hcp)
	}
	if hcp.GetUID() == "" || hcp.GetGeneration() < 1 || !samePayload(effective, image) || !freshManagement || !hcp.GetDeletionTimestamp().IsZero() {
		return proof, fmt.Errorf("waiting for effective HCP payload and fresh management version status")
	}
	if err := r.aggregateControlPlaneStatus(ctx, hcu, version); err != nil {
		return proof, err
	}
	if hcu.Status.ControlPlaneStatus.TotalComponents == 0 || hcu.Status.ControlPlaneStatus.UpgradedComponents != hcu.Status.ControlPlaneStatus.TotalComponents {
		return proof, fmt.Errorf("waiting for fresh, ready control plane components at %s", version)
	}
	if checkMirrors {
		if !hcImageContentSourcesMatch(hc, hcu.Spec.ControlPlane.ImageContentSources) {
			// Only pre-mutation gates may verify the old control-plane baseline.
			if hcu.Status.Phase != upgradev1alpha1.PhasePreflightChecks && hcu.Status.Phase != upgradev1alpha1.PhaseUpgradingControlPlane {
				return proof, fmt.Errorf("HostedCluster imageContentSources do not match the upgrade plan")
			}
		} else if err := r.verifyCPOImageContentSourcesConfigMap(ctx, hcu); err != nil {
			return proof, err
		}
	}
	return managementProof{hcUID: hc.GetUID(), hcGeneration: hc.GetGeneration(), hcpUID: hcp.GetUID(), hcpGeneration: hcp.GetGeneration()}, nil
}

const imageContentSourcesIgnitionConfigMap = "ignition-config-40-image-content-source"

func (r *HostedClusterUpgradeReconciler) verifyCPOImageContentSourcesConfigMap(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade) error {
	desired := hcu.Spec.ControlPlane.ImageContentSources
	if desired == nil {
		return nil
	}
	cpNamespace := WorkerControlPlaneNamespace(hcu.Namespace, hcu.Name)
	cm := &corev1.ConfigMap{}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	err := reader.Get(ctx, client.ObjectKey{Namespace: cpNamespace, Name: imageContentSourcesIgnitionConfigMap}, cm)
	if len(*desired) == 0 {
		if err == nil {
			return fmt.Errorf("waiting for CPO to remove %s ConfigMap", imageContentSourcesIgnitionConfigMap)
		}
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("waiting for CPO to materialize %s ConfigMap", imageContentSourcesIgnitionConfigMap)
	}
	if err != nil {
		return err
	}
	if !cm.DeletionTimestamp.IsZero() || cm.Labels["hypershift.openshift.io/core-ignition-config"] != "true" {
		return fmt.Errorf("%s is terminating or missing core-ignition-config label", imageContentSourcesIgnitionConfigMap)
	}
	var rendered configv1.ImageDigestMirrorSet
	if err := yaml.UnmarshalStrict([]byte(cm.Data["config"]), &rendered); err != nil {
		return fmt.Errorf("invalid rendered image digest mirrors: %w", err)
	}
	if rendered.APIVersion != "config.openshift.io/v1" || rendered.Kind != "ImageDigestMirrorSet" || len(rendered.Spec.ImageDigestMirrors) != len(*desired) {
		return fmt.Errorf("waiting for CPO to render the desired image digest mirrors")
	}
	for i, source := range *desired {
		actual := rendered.Spec.ImageDigestMirrors[i]
		if actual.Source != source.Source || actual.MirrorSourcePolicy != "" || len(actual.Mirrors) != len(source.Mirrors) {
			return fmt.Errorf("waiting for CPO to render image digest mirrors for %q", source.Source)
		}
		for j, mirror := range source.Mirrors {
			if string(actual.Mirrors[j]) != mirror {
				return fmt.Errorf("waiting for CPO to render image digest mirrors for %q", source.Source)
			}
		}
	}
	return nil
}
