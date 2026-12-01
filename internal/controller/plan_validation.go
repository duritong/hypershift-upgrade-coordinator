package controller

import (
	"context"
	"fmt"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func (r *HostedClusterUpgradeReconciler) validateUpgradePlan(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, _ *unstructured.Unstructured) error {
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
	for i := range pools.Items {
		pool := &pools.Items[i]
		validPools[pool.GetName()] = true
		group := pool.GetLabels()["upgrade.huc.0xshift.dev/group"]
		if group != "" && !groups[group] {
			return fmt.Errorf("NodePool %q references unknown group %q", pool.GetName(), group)
		}
	}
	for _, p := range hcu.Spec.NodePoolConfigs {
		if !validPools[p.Name] {
			return fmt.Errorf("spec.nodePoolConfigs references NodePool %q which does not exist for cluster %q in namespace %q", p.Name, hcu.Name, hcu.Namespace)
		}
	}
	if _, err := upgradev1alpha1.ValidateUpgradePlanConfigs(ctx, r.configReader(), hcu); err != nil {
		return err
	}
	return nil
}
