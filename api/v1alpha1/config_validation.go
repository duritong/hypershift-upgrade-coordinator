package v1alpha1

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	hypershiftv1beta1 "github.com/openshift/hypershift/api/hypershift/v1beta1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ManagedConfigSnapshotLabel marks immutable snapshot ConfigMaps created by HUC.
const ManagedConfigSnapshotLabel = "upgrade.huc.0xshift.dev/managed-config-snapshot"

type configTypeMeta struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
}

// ValidateConfigMapPayload ensures referenced source ConfigMaps exist, are not terminating,
// and contain valid supported YAML manifests for their role. Source ConfigMaps may be mutable
// or immutable; HUC snapshots their payloads into coordinator-managed immutable ConfigMaps.
func ValidateConfigMapPayload(cm *corev1.ConfigMap, isTuning bool) error {
	if cm == nil {
		return fmt.Errorf("configmap cannot be nil")
	}
	if !cm.DeletionTimestamp.IsZero() {
		return fmt.Errorf("referenced ConfigMap %q in namespace %q is terminating", cm.Name, cm.Namespace)
	}
	if cm.Labels[ManagedConfigSnapshotLabel] == "true" {
		return fmt.Errorf("referenced ConfigMap %q in namespace %q is a coordinator-managed snapshot (%s=true); reference the source ConfigMap instead", cm.Name, cm.Namespace, ManagedConfigSnapshotLabel)
	}
	if !isTuning {
		raw, ok := cm.Data["config"]
		if !ok || strings.TrimSpace(raw) == "" {
			return fmt.Errorf("referenced ConfigMap %q in namespace %q is missing non-empty 'config' data key", cm.Name, cm.Namespace)
		}
		return validateNodePoolConfigYAML(cm.Name, raw)
	}
	raw, ok := cm.Data["tuning"]
	if !ok || strings.TrimSpace(raw) == "" {
		return fmt.Errorf("referenced ConfigMap %q in namespace %q is missing non-empty 'tuning' data key", cm.Name, cm.Namespace)
	}
	return validateNodePoolTuningYAML(cm.Name, raw)
}

func validateNodePoolConfigYAML(cmName, raw string) error {
	kubeletCount, err := parseNodePoolConfigYAML(cmName, raw)
	if err != nil {
		return err
	}
	if kubeletCount > 1 {
		return fmt.Errorf("ConfigMap %q contains %d KubeletConfig documents; HyperShift supports at most 1 KubeletConfig per NodePool", cmName, kubeletCount)
	}
	return nil
}

func parseNodePoolConfigYAML(cmName, raw string) (int, error) {
	reader := yaml.NewYAMLReader(bufio.NewReader(strings.NewReader(raw)))
	docCount := 0
	kubeletCount := 0
	for {
		doc, err := reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return 0, fmt.Errorf("ConfigMap %q has invalid YAML document: %w", cmName, err)
		}
		trimmed := strings.TrimSpace(string(doc))
		if trimmed == "" {
			continue
		}
		docCount++
		var meta configTypeMeta
		if err := yaml.Unmarshal(doc, &meta); err != nil {
			return 0, fmt.Errorf("ConfigMap %q has invalid YAML document: %w", cmName, err)
		}
		if meta.Kind == "ImageTagMirrorSet" {
			return 0, fmt.Errorf("ConfigMap %q contains unsupported ImageTagMirrorSet; HyperShift NodePool spec.config supports ImageDigestMirrorSet and ImageContentSourcePolicy, not ImageTagMirrorSet", cmName)
		}
		if !isSupportedNodePoolConfig(meta.APIVersion, meta.Kind) {
			return 0, fmt.Errorf("ConfigMap %q contains unsupported config %s/%s; expected MachineConfig, KubeletConfig, ContainerRuntimeConfig, ImageDigestMirrorSet, ImageContentSourcePolicy, or ClusterImagePolicy", cmName, meta.APIVersion, meta.Kind)
		}
		if meta.Kind == "KubeletConfig" {
			kubeletCount++
		}
	}
	if docCount == 0 {
		return 0, fmt.Errorf("ConfigMap %q has no valid YAML documents in 'config' key", cmName)
	}
	return kubeletCount, nil
}

func isSupportedNodePoolConfig(apiVersion, kind string) bool {
	switch apiVersion {
	case "machineconfiguration.openshift.io/v1":
		return kind == "MachineConfig" || kind == "KubeletConfig" || kind == "ContainerRuntimeConfig"
	case "config.openshift.io/v1":
		return kind == "ImageDigestMirrorSet" || kind == "ClusterImagePolicy"
	case "config.openshift.io/v1alpha1":
		return kind == "ClusterImagePolicy"
	case "operator.openshift.io/v1alpha1":
		return kind == "ImageContentSourcePolicy"
	default:
		return false
	}
}

func validateNodePoolTuningYAML(cmName, raw string) error {
	_, err := parseNodePoolTuningYAML(cmName, raw)
	return err
}

// ConfigMapHasPerformanceProfile reports whether a tuning ConfigMap contains a PerformanceProfile document.
func ConfigMapHasPerformanceProfile(cm *corev1.ConfigMap) bool {
	if cm == nil {
		return false
	}
	raw, ok := cm.Data["tuning"]
	if !ok || strings.TrimSpace(raw) == "" {
		return false
	}
	count, err := parseNodePoolTuningYAML(cm.Name, raw)
	return err == nil && count > 0
}

func parseNodePoolTuningYAML(cmName, raw string) (int, error) {
	reader := yaml.NewYAMLReader(bufio.NewReader(strings.NewReader(raw)))
	docCount := 0
	perfProfileCount := 0
	for {
		doc, err := reader.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return 0, fmt.Errorf("ConfigMap %q has invalid YAML document in 'tuning' key: %w", cmName, err)
		}
		docCount++
		if docCount > 1 {
			return 0, fmt.Errorf("ConfigMap %q must contain exactly one YAML document in 'tuning' key", cmName)
		}
		var meta configTypeMeta
		if err := yaml.Unmarshal(doc, &meta); err != nil {
			return 0, fmt.Errorf("ConfigMap %q has invalid YAML document in 'tuning' key: %w", cmName, err)
		}
		if !isSupportedTuningConfig(meta.APIVersion, meta.Kind) {
			return 0, fmt.Errorf("ConfigMap %q contains unsupported tuning config %s/%s; expected Tuned or PerformanceProfile", cmName, meta.APIVersion, meta.Kind)
		}
		if meta.Kind == "PerformanceProfile" {
			perfProfileCount++
		}
	}
	if docCount == 0 {
		return 0, fmt.Errorf("ConfigMap %q has no valid YAML documents in 'tuning' key", cmName)
	}
	return perfProfileCount, nil
}

func isSupportedTuningConfig(apiVersion, kind string) bool {
	switch apiVersion {
	case "tuned.openshift.io/v1":
		return kind == "Tuned"
	case "performance.openshift.io/v2":
		return kind == "PerformanceProfile"
	default:
		return false
	}
}

// ConfigMapContentDigest returns a deterministic SHA-256 hex digest of a ConfigMap's
// config and tuning payloads, independent of object UID or metadata.
func ConfigMapContentDigest(cm *corev1.ConfigMap) string {
	if cm == nil {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(cm.Data["config"]))
	h.Write([]byte{0})
	h.Write([]byte(cm.Data["tuning"]))
	return fmt.Sprintf("%x", h.Sum(nil))
}

// SnapshotConfigMapName returns the deterministic HUC-managed immutable snapshot
// ConfigMap name (<= 63 chars, DNS-1123 subdomain valid) for a source ConfigMap
// and its content digest, isolated per HostedCluster, source name, and role.
func SnapshotConfigMapName(clusterName, sourceName string, isTuning bool, contentDigest string) string {
	base := strings.TrimSpace(sourceName)
	cluster := strings.TrimSpace(clusterName)
	if cluster != "" && base != cluster && !strings.HasPrefix(base, cluster+"-") {
		base = cluster + "-" + base
	}
	if len(base) > 48 {
		base = strings.TrimRight(base[:48], "-.")
	}
	if base == "" {
		base = "cfg"
	}
	h := sha256.New()
	h.Write([]byte(cluster))
	h.Write([]byte{0})
	h.Write([]byte(sourceName))
	h.Write([]byte{0})
	if isTuning {
		h.Write([]byte("tuning"))
	} else {
		h.Write([]byte("config"))
	}
	h.Write([]byte{0})
	h.Write([]byte(contentDigest))
	short := fmt.Sprintf("%x", h.Sum(nil))[:10]
	return base + "-huc-" + short
}

// ResolveNodePoolSnapshotConfig resolves the desired HUC-managed snapshot ConfigMap
// references for a NodePool from source ConfigMap digests (sourceName -> contentDigest).
// Nil return slices mean the field is unmanaged; a missing digest for any referenced
// source ConfigMap marks complete=false and leaves an empty Name sentinel so callers
// never treat an unmaterialized/missing source ConfigMap as matching live NodePool refs.
func ResolveNodePoolSnapshotConfig(clusterName string, spec HostedClusterUpgradeSpec, groupName, poolName string, cmDigests map[string]string) (*[]corev1.LocalObjectReference, *[]corev1.LocalObjectReference, bool) {
	srcCfg, srcTuning := ResolveNodePoolDesiredConfig(spec, groupName, poolName)
	complete := true
	mapRefs := func(src *[]corev1.LocalObjectReference, isTuning bool) *[]corev1.LocalObjectReference {
		if src == nil {
			return nil
		}
		out := make([]corev1.LocalObjectReference, len(*src))
		for i, ref := range *src {
			digest := cmDigests[ref.Name]
			if digest == "" {
				complete = false
				out[i] = corev1.LocalObjectReference{Name: ""}
				continue
			}
			out[i] = corev1.LocalObjectReference{
				Name: SnapshotConfigMapName(clusterName, ref.Name, isTuning, digest),
			}
		}
		return &out
	}
	return mapRefs(srcCfg, false), mapRefs(srcTuning, true), complete
}

// ComputePlanHash generates a canonical SHA-256 digest over release, IDMS,
// and resolved NodePool config/tuningConfig names along with their ConfigMap content digests.
func ComputePlanHash(spec HostedClusterUpgradeSpec, cmDigests map[string]string) string {
	type groupConfigEntry struct {
		Name         string    `json:"name"`
		Configs      *[]string `json:"configs,omitempty"`
		TuningConfig *[]string `json:"tuningConfig,omitempty"`
	}
	type poolConfigEntry struct {
		Name         string    `json:"name"`
		Configs      *[]string `json:"configs,omitempty"`
		TuningConfig *[]string `json:"tuningConfig,omitempty"`
	}
	type planCanonical struct {
		TargetRelease       string                `json:"targetRelease"`
		IntermediateRelease string                `json:"intermediateRelease,omitempty"`
		ImageContentSources *[]ImageContentSource `json:"imageContentSources,omitempty"`
		Groups              []groupConfigEntry    `json:"groups,omitempty"`
		PoolConfigs         []poolConfigEntry     `json:"poolConfigs,omitempty"`
		CMDigests           map[string]string     `json:"cmDigests,omitempty"`
	}

	plan := planCanonical{
		TargetRelease:       spec.TargetReleaseImage,
		IntermediateRelease: spec.IntermediateReleaseImage,
		CMDigests:           cmDigests,
	}
	if spec.ControlPlane.ImageContentSources != nil {
		ics := make([]ImageContentSource, len(*spec.ControlPlane.ImageContentSources))
		copy(ics, *spec.ControlPlane.ImageContentSources)
		plan.ImageContentSources = &ics
	}

	for _, g := range spec.NodePoolGroups {
		if g.Config == nil && g.TuningConfig == nil {
			continue
		}
		entry := groupConfigEntry{Name: g.Name}
		if g.Config != nil {
			configs := make([]string, 0, len(*g.Config))
			for _, ref := range *g.Config {
				configs = append(configs, ref.Name)
			}
			entry.Configs = &configs
		}
		if g.TuningConfig != nil {
			tunings := make([]string, 0, len(*g.TuningConfig))
			for _, ref := range *g.TuningConfig {
				tunings = append(tunings, ref.Name)
			}
			entry.TuningConfig = &tunings
		}
		plan.Groups = append(plan.Groups, entry)
	}
	sort.Slice(plan.Groups, func(i, j int) bool { return plan.Groups[i].Name < plan.Groups[j].Name })

	for _, p := range spec.NodePoolConfigs {
		if p.Config == nil && p.TuningConfig == nil {
			continue
		}
		entry := poolConfigEntry{Name: p.Name}
		if p.Config != nil {
			configs := make([]string, 0, len(*p.Config))
			for _, ref := range *p.Config {
				configs = append(configs, ref.Name)
			}
			entry.Configs = &configs
		}
		if p.TuningConfig != nil {
			tunings := make([]string, 0, len(*p.TuningConfig))
			for _, ref := range *p.TuningConfig {
				tunings = append(tunings, ref.Name)
			}
			entry.TuningConfig = &tunings
		}
		plan.PoolConfigs = append(plan.PoolConfigs, entry)
	}
	sort.Slice(plan.PoolConfigs, func(i, j int) bool { return plan.PoolConfigs[i].Name < plan.PoolConfigs[j].Name })
	data, _ := json.Marshal(plan)
	sum := sha256.Sum256(data)
	return fmt.Sprintf("%x", sum)
}

// ValidateUpgradePlanConfigs validates all ConfigMap references and nodePoolConfigs names.
func ValidateUpgradePlanConfigs(ctx context.Context, reader client.Reader, hcu *HostedClusterUpgrade) (map[string]string, error) {
	if reader == nil {
		return nil, fmt.Errorf("client reader must not be nil")
	}
	if hcu == nil {
		return nil, fmt.Errorf("HostedClusterUpgrade must not be nil")
	}
	cmDigests := make(map[string]string)
	cmChecked := make(map[string]bool)
	singletonCounts := make(map[string]int)

	checkCM := func(name string, isTuning bool) (int, error) {
		key := fmt.Sprintf("%s:%t", name, isTuning)
		if cmChecked[key] {
			return singletonCounts[key], nil
		}
		cm := &corev1.ConfigMap{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: name}, cm); err != nil {
			if apierrors.IsNotFound(err) {
				return 0, fmt.Errorf("referenced ConfigMap %q not found in namespace %q", name, hcu.Namespace)
			}
			return 0, fmt.Errorf("failed to fetch referenced ConfigMap %q: %w", name, err)
		}
		if err := ValidateConfigMapPayload(cm, isTuning); err != nil {
			return 0, err
		}
		var count int
		var err error
		if !isTuning {
			count, err = parseNodePoolConfigYAML(cm.Name, cm.Data["config"])
		} else {
			count, err = parseNodePoolTuningYAML(cm.Name, cm.Data["tuning"])
		}
		if err != nil {
			return 0, err
		}
		cmDigests[name] = ConfigMapContentDigest(cm)
		cmChecked[key] = true
		singletonCounts[key] = count
		return count, nil
	}

	checkList := func(refs *[]corev1.LocalObjectReference, isTuning bool, path string) error {
		if refs == nil {
			return nil
		}
		totalSingletons := 0
		for _, ref := range *refs {
			count, err := checkCM(ref.Name, isTuning)
			if err != nil {
				return err
			}
			totalSingletons += count
		}
		if totalSingletons > 1 {
			if !isTuning {
				return fmt.Errorf("%s resolves %d KubeletConfig documents; HyperShift supports at most 1 KubeletConfig per NodePool", path, totalSingletons)
			}
			return fmt.Errorf("%s resolves %d PerformanceProfile documents; HyperShift supports at most 1 PerformanceProfile per NodePool", path, totalSingletons)
		}
		return nil
	}

	for i, g := range hcu.Spec.NodePoolGroups {
		if err := checkList(g.Config, false, fmt.Sprintf("spec.nodePoolGroups[%d].config", i)); err != nil {
			return nil, err
		}
		if err := checkList(g.TuningConfig, true, fmt.Sprintf("spec.nodePoolGroups[%d].tuningConfig", i)); err != nil {
			return nil, err
		}
	}

	for i, p := range hcu.Spec.NodePoolConfigs {
		if err := checkList(p.Config, false, fmt.Sprintf("spec.nodePoolConfigs[%d].config", i)); err != nil {
			return nil, err
		}
		if err := checkList(p.TuningConfig, true, fmt.Sprintf("spec.nodePoolConfigs[%d].tuningConfig", i)); err != nil {
			return nil, err
		}
	}

	return cmDigests, nil
}

// ComputePlanDigests reads referenced ConfigMaps and returns ConfigMapContentDigest(cm)
// even if cm.DeletionTimestamp is non-zero (for PhaseCompleted hash comparison while
// active ConfigMaps retain HUC's in-use finalizer). Missing ConfigMaps are omitted
// without error, whereas non-NotFound API errors are returned.
func ComputePlanDigests(ctx context.Context, reader client.Reader, hcu *HostedClusterUpgrade) (map[string]string, error) {
	if reader == nil {
		return nil, fmt.Errorf("client reader must not be nil")
	}
	if hcu == nil {
		return nil, fmt.Errorf("HostedClusterUpgrade must not be nil")
	}
	cmDigests := make(map[string]string)
	seen := make(map[string]bool)

	readRefs := func(refs *[]corev1.LocalObjectReference) error {
		if refs == nil {
			return nil
		}
		for _, ref := range *refs {
			if seen[ref.Name] {
				continue
			}
			seen[ref.Name] = true
			cm := &corev1.ConfigMap{}
			if err := reader.Get(ctx, client.ObjectKey{Namespace: hcu.Namespace, Name: ref.Name}, cm); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return fmt.Errorf("failed to fetch referenced ConfigMap %q: %w", ref.Name, err)
			}
			cmDigests[ref.Name] = ConfigMapContentDigest(cm)
		}
		return nil
	}

	for _, g := range hcu.Spec.NodePoolGroups {
		if err := readRefs(g.Config); err != nil {
			return nil, err
		}
		if err := readRefs(g.TuningConfig); err != nil {
			return nil, err
		}
	}
	for _, p := range hcu.Spec.NodePoolConfigs {
		if err := readRefs(p.Config); err != nil {
			return nil, err
		}
		if err := readRefs(p.TuningConfig); err != nil {
			return nil, err
		}
	}
	return cmDigests, nil
}

// ValidateNodePoolConfigMembership verifies that every pool named in spec.nodePoolConfigs
// belongs to the target cluster in the specified namespace.
func ValidateNodePoolConfigMembership(ctx context.Context, cli client.Reader, hcu *HostedClusterUpgrade) error {
	if cli == nil {
		return fmt.Errorf("client reader must not be nil")
	}
	if hcu == nil {
		return fmt.Errorf("HostedClusterUpgrade must not be nil")
	}
	if len(hcu.Spec.NodePoolConfigs) == 0 {
		return nil
	}
	pools := &unstructured.UnstructuredList{}
	pools.SetGroupVersionKind(hypershiftv1beta1.GroupVersion.WithKind("NodePool"))
	if err := cli.List(ctx, pools, client.InNamespace(hcu.Namespace)); err != nil {
		return fmt.Errorf("failed to list NodePools for membership validation: %w", err)
	}

	validPools := make(map[string]bool)
	for _, item := range pools.Items {
		cluster, _, _ := unstructured.NestedString(item.Object, "spec", "clusterName")
		if cluster == hcu.Name {
			validPools[item.GetName()] = true
		}
	}

	for _, p := range hcu.Spec.NodePoolConfigs {
		if !validPools[p.Name] {
			return fmt.Errorf("spec.nodePoolConfigs references NodePool %q which does not exist for cluster %q in namespace %q", p.Name, hcu.Name, hcu.Namespace)
		}
	}
	return nil
}
