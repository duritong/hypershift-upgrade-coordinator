package controller

import (
	"context"
	"fmt"
	"slices"
	"sort"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	configSnapshotLabel            = upgradev1alpha1.ManagedConfigSnapshotLabel
	configSnapshotOwnerAnnotation  = "upgrade.huc.0xshift.dev/owner"
	configSnapshotSourceAnnotation = "upgrade.huc.0xshift.dev/source-configmap"
)

func (r *HostedClusterUpgradeReconciler) configReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func collectSpecConfigMaps(spec upgradev1alpha1.HostedClusterUpgradeSpec) map[string]bool {
	specSet := make(map[string]bool)
	for _, g := range spec.NodePoolGroups {
		if g.Config != nil {
			for _, ref := range *g.Config {
				if ref.Name != "" {
					specSet[ref.Name] = true
				}
			}
		}
		if g.TuningConfig != nil {
			for _, ref := range *g.TuningConfig {
				if ref.Name != "" {
					specSet[ref.Name] = true
				}
			}
		}
	}
	for _, p := range spec.NodePoolConfigs {
		if p.Config != nil {
			for _, ref := range *p.Config {
				if ref.Name != "" {
					specSet[ref.Name] = true
				}
			}
		}
		if p.TuningConfig != nil {
			for _, ref := range *p.TuningConfig {
				if ref.Name != "" {
					specSet[ref.Name] = true
				}
			}
		}
	}
	return specSet
}

type sourceConfigRole struct {
	name     string
	isTuning bool
}

type desiredConfigSnapshot struct {
	name       string
	sourceName string
	isTuning   bool
	payload    string
}

func collectSpecConfigRoles(spec upgradev1alpha1.HostedClusterUpgradeSpec) []sourceConfigRole {
	seen := make(map[sourceConfigRole]bool)
	addRefs := func(refs *[]corev1.LocalObjectReference, isTuning bool) {
		if refs == nil {
			return
		}
		for _, ref := range *refs {
			if ref.Name != "" {
				seen[sourceConfigRole{name: ref.Name, isTuning: isTuning}] = true
			}
		}
	}
	for _, g := range spec.NodePoolGroups {
		addRefs(g.Config, false)
		addRefs(g.TuningConfig, true)
	}
	for _, p := range spec.NodePoolConfigs {
		addRefs(p.Config, false)
		addRefs(p.TuningConfig, true)
	}
	roles := make([]sourceConfigRole, 0, len(seen))
	for role := range seen {
		roles = append(roles, role)
	}
	sort.Slice(roles, func(i, j int) bool {
		if roles[i].name != roles[j].name {
			return roles[i].name < roles[j].name
		}
		return !roles[i].isTuning && roles[j].isTuning
	})
	return roles
}

func collectNodePoolConfigRefs(pools []unstructured.Unstructured) map[string]bool {
	refs := make(map[string]bool)
	for i := range pools {
		for _, r := range extractLocalRefs(&pools[i], "spec", "config") {
			refs[r.Name] = true
		}
		for _, r := range extractLocalRefs(&pools[i], "spec", "tuningConfig") {
			refs[r.Name] = true
		}
	}
	return refs
}

// liveClusterConfigRefs bypasses the cache before destructive snapshot cleanup.
func (r *HostedClusterUpgradeReconciler) liveClusterConfigRefs(ctx context.Context, namespace, cluster string) (map[string]bool, error) {
	pools := &unstructured.UnstructuredList{}
	pools.SetGroupVersionKind(gvkNP)
	if err := r.configReader().List(ctx, pools, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	clusterPools := pools.Items[:0]
	for i := range pools.Items {
		name, _, err := unstructured.NestedString(pools.Items[i].Object, "spec", "clusterName")
		if err != nil {
			return nil, err
		}
		if name == cluster {
			clusterPools = append(clusterPools, pools.Items[i])
		}
	}
	return collectNodePoolConfigRefs(clusterPools), nil
}

type capturedConfigSources map[client.ObjectKey]*corev1.ConfigMap

func (sources capturedConfigSources) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return fmt.Errorf("captured config sources only support ConfigMaps")
	}
	source, ok := sources[key]
	if !ok {
		return apierrors.NewNotFound(corev1.Resource("configmaps"), key.Name)
	}
	// Validation only reads the payload; retain the captured maps without copying.
	*cm = *source
	return nil
}

func (capturedConfigSources) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return fmt.Errorf("captured config sources do not support listing")
}

func verifyOwnedConfigSnapshot(cm *corev1.ConfigMap, owner string, isTuning bool, wantPayload string) error {
	if cm.Labels[configSnapshotLabel] != "true" {
		return fmt.Errorf("existing ConfigMap %q in namespace %q lacks coordinator snapshot label %s=true", cm.Name, cm.Namespace, configSnapshotLabel)
	}
	if cm.Annotations[configSnapshotOwnerAnnotation] != owner {
		return fmt.Errorf("existing ConfigMap %q in namespace %q lacks coordinator owner annotation %s=%q", cm.Name, cm.Namespace, configSnapshotOwnerAnnotation, owner)
	}
	if cm.Immutable == nil || !*cm.Immutable {
		return fmt.Errorf("existing snapshot ConfigMap %q in namespace %q is not immutable", cm.Name, cm.Namespace)
	}
	if !cm.DeletionTimestamp.IsZero() {
		return fmt.Errorf("existing snapshot ConfigMap %q in namespace %q is terminating", cm.Name, cm.Namespace)
	}
	wantKey := "config"
	if isTuning {
		wantKey = "tuning"
	}
	val, ok := cm.Data[wantKey]
	if len(cm.BinaryData) != 0 || len(cm.Data) != 1 || !ok || val != wantPayload {
		return fmt.Errorf("existing snapshot ConfigMap %q in namespace %q does not match expected %q payload", cm.Name, cm.Namespace, wantKey)
	}
	return nil
}

// reconcileConfigSnapshots materializes immutable coordinator-owned snapshot ConfigMaps
// with write-ahead status inventory tracking, and garbage-collects superseded snapshots
// once all cluster NodePools have converged.
func (r *HostedClusterUpgradeReconciler) reconcileConfigSnapshots(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, allConverged bool) (map[string]string, error) {
	roles := collectSpecConfigRoles(hcu.Spec)
	if !specHasManagedConfigFields(hcu.Spec) && len(hcu.Status.ManagedConfigMaps) == 0 {
		return nil, nil
	}

	reader := r.configReader()
	owner := hcu.Namespace + "/" + hcu.Name

	sources := make(capturedConfigSources, len(roles))
	for _, role := range roles {
		key := client.ObjectKey{Namespace: hcu.Namespace, Name: role.name}
		if _, ok := sources[key]; ok {
			continue
		}
		srcCM := &corev1.ConfigMap{}
		if err := reader.Get(ctx, key, srcCM); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("referenced ConfigMap %q in namespace %q not found", role.name, hcu.Namespace)
			}
			return nil, err
		}
		sources[key] = srcCM
	}
	// Aggregate constraints and snapshot names must use the same captured bytes.
	digests, err := upgradev1alpha1.ValidateUpgradePlanConfigs(ctx, sources, hcu)
	if err != nil {
		return nil, err
	}
	desiredByName := make(map[string]desiredConfigSnapshot, len(roles))
	for _, role := range roles {
		srcCM := sources[client.ObjectKey{Namespace: hcu.Namespace, Name: role.name}]
		snapName := upgradev1alpha1.SnapshotConfigMapName(hcu.Name, role.name, role.isTuning, digests[role.name])
		payload := srcCM.Data["config"]
		if role.isTuning {
			payload = srcCM.Data["tuning"]
		}
		desiredByName[snapName] = desiredConfigSnapshot{
			name:       snapName,
			sourceName: role.name,
			isTuning:   role.isTuning,
			payload:    payload,
		}
	}

	desiredNames := make([]string, 0, len(desiredByName))
	for snapName := range desiredByName {
		desiredNames = append(desiredNames, snapName)
	}
	sort.Strings(desiredNames)

	pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return nil, err
	}
	liveRefs := collectNodePoolConfigRefs(pools.Items)

	inventorySet := make(map[string]bool, len(hcu.Status.ManagedConfigMaps)+len(desiredNames))
	for _, name := range hcu.Status.ManagedConfigMaps {
		if name != "" {
			inventorySet[name] = true
		}
	}
	for _, name := range desiredNames {
		inventorySet[name] = true
	}
	liveRefNames := make([]string, 0, len(liveRefs))
	for name := range liveRefs {
		if !inventorySet[name] {
			liveRefNames = append(liveRefNames, name)
		}
	}
	sort.Strings(liveRefNames)
	for _, name := range liveRefNames {
		cm := &corev1.ConfigMap{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: name}, cm); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, err
		}
		if cm.Labels[configSnapshotLabel] == "true" && cm.Annotations[configSnapshotOwnerAnnotation] == owner {
			inventorySet[name] = true
		}
	}

	var nextInventory []string
	if len(inventorySet) > 0 {
		nextInventory = make([]string, 0, len(inventorySet))
		for name := range inventorySet {
			nextInventory = append(nextInventory, name)
		}
		sort.Strings(nextInventory)
	}

	// 1. Write-ahead status inventory before creating any snapshot ConfigMap
	if !slices.Equal(nextInventory, hcu.Status.ManagedConfigMaps) {
		previous := hcu.Status.ManagedConfigMaps
		hcu.Status.ManagedConfigMaps = nextInventory
		if err := r.persistUpgradeStatus(ctx, hcu); err != nil {
			hcu.Status.ManagedConfigMaps = previous
			return nil, fmt.Errorf("failed to persist ConfigMap snapshot inventory: %w", err)
		}
	}

	// 2. Materialize desired immutable snapshot ConfigMaps
	for _, snapName := range desiredNames {
		snap := desiredByName[snapName]
		existing := &corev1.ConfigMap{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: snap.name}, existing); err == nil {
			if err := verifyOwnedConfigSnapshot(existing, owner, snap.isTuning, snap.payload); err != nil {
				return nil, err
			}
			continue
		} else if !apierrors.IsNotFound(err) {
			return nil, err
		}

		immutable := true
		data := map[string]string{"config": snap.payload}
		if snap.isTuning {
			data = map[string]string{"tuning": snap.payload}
		}
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: hcu.Namespace,
				Name:      snap.name,
				Labels: map[string]string{
					configSnapshotLabel: "true",
				},
				Annotations: map[string]string{
					configSnapshotOwnerAnnotation:  owner,
					configSnapshotSourceAnnotation: snap.sourceName,
				},
			},
			Immutable: &immutable,
			Data:      data,
		}
		if err := r.Client.Create(ctx, cm); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return nil, fmt.Errorf("failed to create snapshot ConfigMap %q: %w", snap.name, err)
			}
			fresh := &corev1.ConfigMap{}
			if getErr := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: snap.name}, fresh); getErr != nil {
				return nil, getErr
			}
			if vErr := verifyOwnedConfigSnapshot(fresh, owner, snap.isTuning, snap.payload); vErr != nil {
				return nil, vErr
			}
		}
	}

	// 3. Garbage-collect superseded snapshots once all cluster NodePools are converged
	if allConverged {
		liveRefs, err := r.liveClusterConfigRefs(ctx, hcu.Namespace, hcu.Name)
		if err != nil {
			return nil, err
		}
		keepSet := make(map[string]bool, len(desiredByName)+len(liveRefs))
		for name := range desiredByName {
			keepSet[name] = true
		}
		for name := range liveRefs {
			keepSet[name] = true
		}

		var remaining []string
		for _, snapName := range hcu.Status.ManagedConfigMaps {
			if keepSet[snapName] {
				remaining = append(remaining, snapName)
				continue
			}
			cm := &corev1.ConfigMap{}
			if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: snapName}, cm); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return nil, err
			}
			if cm.Labels[configSnapshotLabel] == "true" && cm.Annotations[configSnapshotOwnerAnnotation] == owner {
				if err := r.Client.Delete(ctx, cm, client.Preconditions{UID: &cm.UID, ResourceVersion: &cm.ResourceVersion}); err != nil && !apierrors.IsNotFound(err) {
					return nil, fmt.Errorf("failed to delete superseded snapshot ConfigMap %q: %w", snapName, err)
				}
			}
		}
		sort.Strings(remaining)
		if !slices.Equal(remaining, hcu.Status.ManagedConfigMaps) {
			previous := hcu.Status.ManagedConfigMaps
			hcu.Status.ManagedConfigMaps = remaining
			if err := r.persistUpgradeStatus(ctx, hcu); err != nil {
				hcu.Status.ManagedConfigMaps = previous
				return nil, fmt.Errorf("failed to persist released ConfigMap snapshot inventory: %w", err)
			}
		}
	}

	return digests, nil
}

// cleanupUnusedConfigSnapshotsOnDelete deletes coordinator-owned snapshot ConfigMaps
// that are not actively mounted by any live NodePool of this cluster during HCU deletion.
func (r *HostedClusterUpgradeReconciler) cleanupUnusedConfigSnapshotsOnDelete(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade) error {
	if len(hcu.Status.ManagedConfigMaps) == 0 {
		return nil
	}
	liveRefs, err := r.liveClusterConfigRefs(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return err
	}
	owner := hcu.Namespace + "/" + hcu.Name
	reader := r.configReader()

	names := make([]string, len(hcu.Status.ManagedConfigMaps))
	copy(names, hcu.Status.ManagedConfigMaps)
	sort.Strings(names)

	for _, snapName := range names {
		if snapName == "" || liveRefs[snapName] {
			continue
		}
		cm := &corev1.ConfigMap{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: snapName}, cm); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if cm.Labels[configSnapshotLabel] == "true" && cm.Annotations[configSnapshotOwnerAnnotation] == owner {
			if err := r.Client.Delete(ctx, cm, client.Preconditions{UID: &cm.UID, ResourceVersion: &cm.ResourceVersion}); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("failed to delete unused snapshot ConfigMap %q during deletion: %w", snapName, err)
			}
		}
	}
	return nil
}
