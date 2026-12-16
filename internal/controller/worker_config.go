package controller

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"maps"
)

// extractLocalRefs extracts []corev1.LocalObjectReference from an unstructured spec field.
func extractLocalRefs(obj *unstructured.Unstructured, fields ...string) []corev1.LocalObjectReference {
	if obj == nil {
		return nil
	}
	slice, found, _ := unstructured.NestedSlice(obj.Object, fields...)
	if !found {
		return nil
	}
	var refs []corev1.LocalObjectReference
	for _, item := range slice {
		if m, ok := item.(map[string]interface{}); ok {
			if name, ok := m["name"].(string); ok && name != "" {
				refs = append(refs, corev1.LocalObjectReference{Name: name})
			}
		}
	}
	return refs
}

// equalLocalRefs returns true if both slices contain the same reference names in the same order.
func equalLocalRefs(a, b []corev1.LocalObjectReference) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name {
			return false
		}
	}
	return true
}

// npConfigNeedsUpdate returns true if live NodePool config or tuningConfig differs from non-nil desired targets.
func npConfigNeedsUpdate(obj *unstructured.Unstructured, desiredConfig, desiredTuning *[]corev1.LocalObjectReference) bool {
	if obj == nil {
		return false
	}
	if desiredConfig != nil {
		live := extractLocalRefs(obj, "spec", "config")
		if !equalLocalRefs(live, *desiredConfig) {
			return true
		}
	}
	if desiredTuning != nil {
		live := extractLocalRefs(obj, "spec", "tuningConfig")
		if !equalLocalRefs(live, *desiredTuning) {
			return true
		}
	}
	return false
}

// applyNodePoolDesiredConfig mutates obj.spec.config and obj.spec.tuningConfig in-memory
// according to non-nil desired targets. A nil target leaves the existing field untouched.
func applyNodePoolDesiredConfig(obj *unstructured.Unstructured, desiredConfig, desiredTuning *[]corev1.LocalObjectReference) {
	if obj == nil {
		return
	}
	if desiredConfig != nil {
		if len(*desiredConfig) == 0 {
			unstructured.RemoveNestedField(obj.Object, "spec", "config")
		} else {
			var slice []interface{}
			for _, ref := range *desiredConfig {
				slice = append(slice, map[string]interface{}{"name": ref.Name})
			}
			_ = unstructured.SetNestedSlice(obj.Object, slice, "spec", "config")
		}
	}
	if desiredTuning != nil {
		if len(*desiredTuning) == 0 {
			unstructured.RemoveNestedField(obj.Object, "spec", "tuningConfig")
		} else {
			var slice []interface{}
			for _, ref := range *desiredTuning {
				slice = append(slice, map[string]interface{}{"name": ref.Name})
			}
			_ = unstructured.SetNestedSlice(obj.Object, slice, "spec", "tuningConfig")
		}
	}
}

// hcImageContentSourcesMatch returns true if the HostedCluster's spec.imageContentSources
// matches the desired target (or desired is nil/unmanaged).
func hcImageContentSourcesMatch(uHC *unstructured.Unstructured, desired *[]upgradev1alpha1.ImageContentSource) bool {
	if desired == nil {
		return true
	}
	slice, found, _ := unstructured.NestedSlice(uHC.Object, "spec", "imageContentSources")
	if !found || len(slice) == 0 {
		return len(*desired) == 0
	}
	if len(slice) != len(*desired) {
		return false
	}
	for i, item := range slice {
		m, ok := item.(map[string]interface{})
		if !ok {
			return false
		}
		source, _ := m["source"].(string)
		if source != (*desired)[i].Source {
			return false
		}
		var liveMirrors []string
		if rawMirrors, ok := m["mirrors"].([]interface{}); ok {
			for _, r := range rawMirrors {
				if s, ok := r.(string); ok {
					liveMirrors = append(liveMirrors, s)
				}
			}
		}
		desiredMirrors := (*desired)[i].Mirrors
		if len(liveMirrors) != len(desiredMirrors) {
			return false
		}
		for j := range liveMirrors {
			if liveMirrors[j] != desiredMirrors[j] {
				return false
			}
		}
	}
	return true
}

// applyHCImageContentSources applies desired ImageContentSources to the HostedCluster in-memory.
func applyHCImageContentSources(uHC *unstructured.Unstructured, desired *[]upgradev1alpha1.ImageContentSource) {
	if desired == nil {
		return
	}
	if len(*desired) == 0 {
		unstructured.RemoveNestedField(uHC.Object, "spec", "imageContentSources")
		return
	}
	var slice []interface{}
	for _, ics := range *desired {
		var mirrors []interface{}
		for _, m := range ics.Mirrors {
			mirrors = append(mirrors, m)
		}
		entry := map[string]interface{}{
			"source": ics.Source,
		}
		if len(mirrors) > 0 {
			entry["mirrors"] = mirrors
		}
		slice = append(slice, entry)
	}
	_ = unstructured.SetNestedSlice(uHC.Object, slice, "spec", "imageContentSources")
}

func hcImageContentSourcesDigest(uHC *unstructured.Unstructured) string {
	type canonicalMirror struct {
		Source  string   `json:"source"`
		Mirrors []string `json:"mirrors,omitempty"`
	}
	entries := []canonicalMirror{}
	if uHC != nil {
		slice, found, _ := unstructured.NestedSlice(uHC.Object, "spec", "imageContentSources")
		if found {
			for _, item := range slice {
				m, ok := item.(map[string]interface{})
				if !ok {
					continue
				}
				source, _ := m["source"].(string)
				var mirrors []string
				if rawMirrors, ok := m["mirrors"].([]interface{}); ok {
					for _, r := range rawMirrors {
						if s, ok := r.(string); ok {
							mirrors = append(mirrors, s)
						}
					}
				}
				entries = append(entries, canonicalMirror{Source: source, Mirrors: mirrors})
			}
		}
	}
	data, _ := json.Marshal(entries)
	sum := sha256.Sum256(data)
	return fmt.Sprintf("%x", sum[:16])
}

// Persist worker proof requirements before changing a cluster-wide ignition input.
// Otherwise a restart between the HC write and status write can adopt old ready
// NodePools and release every group at once.
func (r *HostedClusterUpgradeReconciler) recordMirrorRolloutBaselines(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, uHC *unstructured.Unstructured) error {
	pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return err
	}
	liveMirrorHash := hcImageContentSourcesDigest(uHC)
	for _, np := range pools.Items {
		baseline := nodePoolMirrorRolloutBaseline(&np)
		if baseline == "" {
			return fmt.Errorf("NodePool %q has no rollout baseline for image mirror change", np.GetName())
		}
		idx := -1
		for i := range hcu.Status.NodePoolStatuses {
			if hcu.Status.NodePoolStatuses[i].Name == np.GetName() {
				idx = i
				break
			}
		}
		if idx < 0 {
			hcu.Status.NodePoolStatuses = append(hcu.Status.NodePoolStatuses, upgradev1alpha1.NodePoolUpgradeStatus{Name: np.GetName()})
			idx = len(hcu.Status.NodePoolStatuses) - 1
		}
		status := &hcu.Status.NodePoolStatuses[idx]
		if status.BaselineRolloutConfig == "" || status.BaselineRolloutConfig != baseline {
			status.BaselineRolloutConfig = baseline
			status.BaselineMirrorHash = liveMirrorHash
		}
		status.ConfigRollout = true
		status.Phase = "WaitingForGroup"
		status.StartTime = nil
		status.TargetReleaseImage = hcu.Spec.TargetReleaseImage
	}
	return r.persistUpgradeStatus(ctx, hcu)
}

func specHasManagedConfigFields(spec upgradev1alpha1.HostedClusterUpgradeSpec) bool {
	for _, g := range spec.NodePoolGroups {
		if g.Config != nil || g.TuningConfig != nil {
			return true
		}
	}
	for _, p := range spec.NodePoolConfigs {
		if p.Config != nil || p.TuningConfig != nil {
			return true
		}
	}
	return false
}

func (r *HostedClusterUpgradeReconciler) specPlanDigests(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade) (map[string]string, error) {
	if !specHasManagedConfigFields(hcu.Spec) {
		return nil, nil
	}
	return upgradev1alpha1.ComputePlanDigests(ctx, r.configReader(), hcu)
}

// clearRevertedMirrorRolloutBaselines drops the rollout-hash advance requirement when
// HostedCluster.spec.imageContentSources matches the mirror set that produced the pool's
// current rollout hash (e.g. reverted spec after a failed HC write or while workers were locked).
func clearRevertedMirrorRolloutBaselines(hcu *upgradev1alpha1.HostedClusterUpgrade, uHC *unstructured.Unstructured, clusterNodePools []unstructured.Unstructured, cmDigests map[string]string) {
	if !hcImageContentSourcesMatch(uHC, hcu.Spec.ControlPlane.ImageContentSources) {
		return
	}
	liveMirrorHash := hcImageContentSourcesDigest(uHC)
	byName := make(map[string]*unstructured.Unstructured, len(clusterNodePools))
	for i := range clusterNodePools {
		byName[clusterNodePools[i].GetName()] = &clusterNodePools[i]
	}
	for i := range hcu.Status.NodePoolStatuses {
		status := &hcu.Status.NodePoolStatuses[i]
		if status.BaselineRolloutConfig == "" || status.BaselineMirrorHash == "" || status.BaselineMirrorHash != liveMirrorHash {
			continue
		}
		np := byName[status.Name]
		if np == nil || nodePoolCurrentMirrorRolloutHash(np, status.BaselineRolloutConfig) != status.BaselineRolloutConfig {
			continue
		}
		status.BaselineRolloutConfig = ""
		status.BaselineMirrorHash = ""
		desiredCfg, desiredTuning, complete := upgradev1alpha1.ResolveNodePoolSnapshotConfig(hcu.Name, hcu.Spec, nodePoolGroupName(np), np.GetName(), cmDigests)
		if complete && !npConfigNeedsUpdate(np, desiredCfg, desiredTuning) {
			status.ConfigRollout = false
		}
	}
}

func (r *HostedClusterUpgradeReconciler) hasUnappliedNodePoolConfigs(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade) (bool, error) {
	if !specHasManagedConfigFields(hcu.Spec) {
		return false, nil
	}
	cmDigests, err := r.specPlanDigests(ctx, hcu)
	if err != nil {
		return false, err
	}
	pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return false, err
	}
	for i := range pools.Items {
		np := &pools.Items[i]
		desiredCfg, desiredTuning, complete := upgradev1alpha1.ResolveNodePoolSnapshotConfig(hcu.Name, hcu.Spec, nodePoolGroupName(np), np.GetName(), cmDigests)
		if !complete || npConfigNeedsUpdate(np, desiredCfg, desiredTuning) {
			return true, nil
		}
	}
	return false, nil
}

// Completion is published only after both validation and snapshot garbage collection succeed.
func (r *HostedClusterUpgradeReconciler) completeConfigurationPlan(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, cmDigests map[string]string) (bool, error) {
	digests, err := upgradev1alpha1.ValidateUpgradePlanConfigs(ctx, r.configReader(), hcu)
	if err != nil {
		return false, err
	}
	if !(len(digests) == 0 && len(cmDigests) == 0 || maps.Equal(digests, cmDigests)) {
		return false, nil
	}
	snapshotDigests, err := r.reconcileConfigSnapshots(ctx, hcu, true)
	if err != nil {
		return false, err
	}
	if !maps.Equal(snapshotDigests, cmDigests) {
		return false, nil
	}
	hcu.Status.CompletedPlanHash = upgradev1alpha1.ComputePlanHash(hcu.Spec, digests)
	return true, nil
}
