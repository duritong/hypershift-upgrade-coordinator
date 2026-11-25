package controller

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sort"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// configInUseFinalizer returns a deterministic, multi-cluster-isolated finalizer key
// for ConfigMaps referenced by a specific HostedCluster in a shared namespace.
func configInUseFinalizer(namespace, name string) string {
	sum := sha256.Sum256([]byte(namespace + "/" + name))
	return fmt.Sprintf("upgrade.huc.0xshift.dev/in-use-%x", sum[:8])
}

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

// getDesiredProtectedConfigMaps returns all ConfigMap names referenced by hcu spec
// or currently in-use by any NodePool belonging to this cluster on HCU-managed fields.
func (r *HostedClusterUpgradeReconciler) getDesiredProtectedConfigMaps(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade) ([]string, map[string]bool, error) {
	specSet := collectSpecConfigMaps(hcu.Spec)
	set := make(map[string]struct{}, len(specSet))
	for name := range specSet {
		set[name] = struct{}{}
	}
	pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return nil, nil, err
	}
	for _, pool := range pools.Items {
		desiredCfg, desiredTuning := upgradev1alpha1.ResolveNodePoolDesiredConfig(hcu.Spec, nodePoolGroupName(&pool), pool.GetName())
		if desiredCfg != nil {
			configs, _, _ := unstructured.NestedSlice(pool.Object, "spec", "config")
			for _, item := range configs {
				if m, ok := item.(map[string]interface{}); ok {
					if name, ok := m["name"].(string); ok && name != "" {
						set[name] = struct{}{}
					}
				}
			}
		}
		if desiredTuning != nil {
			tunings, _, _ := unstructured.NestedSlice(pool.Object, "spec", "tuningConfig")
			for _, item := range tunings {
				if m, ok := item.(map[string]interface{}); ok {
					if name, ok := m["name"].(string); ok && name != "" {
						set[name] = struct{}{}
					}
				}
			}
		}
	}

	var result []string
	for name := range set {
		result = append(result, name)
	}
	sort.Strings(result)
	return result, specSet, nil
}

// reconcileConfigProtection ensures that in-use ConfigMaps are protected against
// premature pruning by ArgoCD, and outgoing ConfigMaps are released once safely converged.
func (r *HostedClusterUpgradeReconciler) reconcileConfigProtection(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, allConverged bool) error {
	fin := configInUseFinalizer(hcu.Namespace, hcu.Name)
	desired, specSet, err := r.getDesiredProtectedConfigMaps(ctx, hcu)
	if err != nil {
		return err
	}

	// 1. Record newly protected ConfigMaps in status before mutating finalizers
	desiredSet := make(map[string]bool, len(desired))
	for _, name := range desired {
		desiredSet[name] = true
	}

	statusSet := make(map[string]bool, len(hcu.Status.ProtectedConfigMaps))
	for _, name := range hcu.Status.ProtectedConfigMaps {
		statusSet[name] = true
	}

	previous := hcu.Status.ProtectedConfigMaps
	statusChanged := false
	for _, name := range desired {
		if !statusSet[name] {
			if !statusChanged {
				hcu.Status.ProtectedConfigMaps = make([]string, len(previous), len(previous)+len(desired))
				copy(hcu.Status.ProtectedConfigMaps, previous)
			}
			hcu.Status.ProtectedConfigMaps = append(hcu.Status.ProtectedConfigMaps, name)
			statusChanged = true
		}
	}
	if statusChanged {
		sort.Strings(hcu.Status.ProtectedConfigMaps)
		if err := r.persistUpgradeStatus(ctx, hcu); err != nil {
			hcu.Status.ProtectedConfigMaps = previous
			return fmt.Errorf("failed to persist ConfigMap protection inventory: %w", err)
		}
	}

	// 2. Attach finalizer to all desired ConfigMaps
	reader := r.configReader()
	for _, cmName := range desired {
		cm := &corev1.ConfigMap{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: cmName}, cm); err != nil {
			if apierrors.IsNotFound(err) {
				if specSet[cmName] {
					return fmt.Errorf("referenced ConfigMap %q in namespace %q not found", cmName, hcu.Namespace)
				}
				continue
			}
			return err
		}
		if !controllerutil.ContainsFinalizer(cm, fin) {
			if !cm.DeletionTimestamp.IsZero() {
				if specSet[cmName] {
					return fmt.Errorf("referenced ConfigMap %q in namespace %q is terminating without coordinator protection", cmName, hcu.Namespace)
				}
				continue
			}
			if err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
				fresh := &corev1.ConfigMap{}
				if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: cmName}, fresh); err != nil {
					if apierrors.IsNotFound(err) && specSet[cmName] {
						return err
					}
					return client.IgnoreNotFound(err)
				}
				if controllerutil.ContainsFinalizer(fresh, fin) {
					return nil
				}
				if !fresh.DeletionTimestamp.IsZero() {
					if specSet[cmName] {
						return fmt.Errorf("referenced ConfigMap %q in namespace %q is terminating without coordinator protection", cmName, hcu.Namespace)
					}
					return nil
				}
				patchBase := client.MergeFromWithOptions(fresh.DeepCopy(), client.MergeFromWithOptimisticLock{})
				controllerutil.AddFinalizer(fresh, fin)
				return r.Client.Patch(ctx, fresh, patchBase)
			}); err != nil {
				return fmt.Errorf("failed to add finalizer to ConfigMap %q: %w", cmName, err)
			}
		}
	}

	// 3. Release finalizer from outgoing ConfigMaps once all cluster NodePools are converged
	if allConverged {
		var remaining []string
		for _, cmName := range hcu.Status.ProtectedConfigMaps {
			if desiredSet[cmName] {
				remaining = append(remaining, cmName)
				continue
			}
			cm := &corev1.ConfigMap{}
			if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: cmName}, cm); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return err
			}
			if controllerutil.ContainsFinalizer(cm, fin) {
				if err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
					fresh := &corev1.ConfigMap{}
					if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: cmName}, fresh); err != nil {
						return client.IgnoreNotFound(err)
					}
					if !controllerutil.ContainsFinalizer(fresh, fin) {
						return nil
					}
					patchBase := client.MergeFromWithOptions(fresh.DeepCopy(), client.MergeFromWithOptimisticLock{})
					controllerutil.RemoveFinalizer(fresh, fin)
					return r.Client.Patch(ctx, fresh, patchBase)
				}); err != nil {
					return fmt.Errorf("failed to remove finalizer from ConfigMap %q: %w", cmName, err)
				}
			}
		}
		if len(remaining) != len(hcu.Status.ProtectedConfigMaps) {
			previous := hcu.Status.ProtectedConfigMaps
			sort.Strings(remaining)
			hcu.Status.ProtectedConfigMaps = remaining
			if err := r.persistUpgradeStatus(ctx, hcu); err != nil {
				hcu.Status.ProtectedConfigMaps = previous
				return fmt.Errorf("failed to persist released ConfigMap protection inventory: %w", err)
			}
		}
	}

	return nil
}

// cleanupAllConfigProtection removes all ConfigMap finalizers owned by this HostedClusterUpgrade
// during coordinator deletion.
func (r *HostedClusterUpgradeReconciler) cleanupAllConfigProtection(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade) error {
	fin := configInUseFinalizer(hcu.Namespace, hcu.Name)
	toClean := make(map[string]struct{})
	for _, name := range hcu.Status.ProtectedConfigMaps {
		toClean[name] = struct{}{}
	}
	desired, _, err := r.getDesiredProtectedConfigMaps(ctx, hcu)
	if err != nil {
		return err
	}
	for _, name := range desired {
		toClean[name] = struct{}{}
	}

	names := make([]string, 0, len(toClean))
	for name := range toClean {
		names = append(names, name)
	}
	sort.Strings(names)
	reader := r.configReader()
	for _, cmName := range names {
		cm := &corev1.ConfigMap{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: cmName}, cm); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if controllerutil.ContainsFinalizer(cm, fin) {
			if err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
				fresh := &corev1.ConfigMap{}
				if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: cmName}, fresh); err != nil {
					return client.IgnoreNotFound(err)
				}
				if !controllerutil.ContainsFinalizer(fresh, fin) {
					return nil
				}
				patchBase := client.MergeFromWithOptions(fresh.DeepCopy(), client.MergeFromWithOptimisticLock{})
				controllerutil.RemoveFinalizer(fresh, fin)
				return r.Client.Patch(ctx, fresh, patchBase)
			}); err != nil {
				return fmt.Errorf("failed to remove finalizer from ConfigMap %q during deletion: %w", cmName, err)
			}
		}
	}
	return nil
}
