package controller

import (
	"context"
	"fmt"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func (r *HostedClusterUpgradeReconciler) validateUpgradePlan(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, uHC *unstructured.Unstructured) error {
	if err := upgradev1alpha1.ValidateUpgradeSpecFields(hcu.Spec); err != nil {
		return err
	}
	groups := map[string]bool{"default": true}
	for _, group := range hcu.Spec.NodePoolGroups {
		groups[group.Name] = true
	}
	pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return err
	}
	validPools := make(map[string]bool, len(pools.Items))
	unappliedPoolConfigs := false
	for i := range pools.Items {
		pool := &pools.Items[i]
		validPools[pool.GetName()] = true
		group := pool.GetLabels()["upgrade.huc.0xshift.dev/group"]
		if group != "" && !groups[group] {
			return fmt.Errorf("NodePool %q references unknown group %q", pool.GetName(), group)
		}
		desiredCfg, desiredTuning := upgradev1alpha1.ResolveNodePoolDesiredConfig(hcu.Spec, nodePoolGroupName(pool), pool.GetName())
		if npConfigNeedsUpdate(pool, desiredCfg, desiredTuning) {
			unappliedPoolConfigs = true
		}
	}
	for _, p := range hcu.Spec.NodePoolConfigs {
		if !validPools[p.Name] {
			return fmt.Errorf("spec.nodePoolConfigs references NodePool %q which does not exist for cluster %q in namespace %q", p.Name, hcu.Name, hcu.Namespace)
		}
	}
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	isCompleted := hcu.Status.Phase == upgradev1alpha1.PhaseCompleted ||
		(hcu.Status.Phase == upgradev1alpha1.PhasePaused && hcu.Status.PhaseBeforePause == upgradev1alpha1.PhaseCompleted) ||
		(hcu.Status.Phase == upgradev1alpha1.PhaseBlocked && hcu.Status.PhaseBeforeBlock == upgradev1alpha1.PhaseCompleted)
	if isCompleted && hcu.Status.CompletedPlanHash != "" && !unappliedPoolConfigs && (uHC == nil || hcImageContentSourcesMatch(uHC, hcu.Spec.ControlPlane.ImageContentSources)) {
		digests, err := upgradev1alpha1.ComputePlanDigests(ctx, reader, hcu)
		if err != nil {
			return err
		}
		if upgradev1alpha1.ComputePlanHash(hcu.Spec, digests) == hcu.Status.CompletedPlanHash {
			return nil
		}
	}
	if _, err := upgradev1alpha1.ValidateUpgradePlanConfigs(ctx, reader, hcu); err != nil {
		return err
	}
	return nil
}
