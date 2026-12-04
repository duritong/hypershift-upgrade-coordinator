package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"

	upgradev1alpha1 "github.com/duritong/hypershift-upgrade-coordinator/api/v1alpha1"
	hypershiftv1beta1 "github.com/openshift/hypershift/api/hypershift/v1beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// verifyReleasePayloads gates every active reconciliation, including recovery
// directly into a rollout phase. Never propagate registry or Secret error text:
// remote endpoints and credential parsers may include sensitive data in errors.
func (r *HostedClusterUpgradeReconciler) verifyReleasePayloads(ctx context.Context, hcu *upgradev1alpha1.HostedClusterUpgrade, hc *unstructured.Unstructured) error {
	if r.ReleaseResolver == nil {
		return fmt.Errorf("release metadata resolver is not configured")
	}
	var pullSecret []byte
	ref, specified, err := unstructured.NestedMap(hc.Object, "spec", "pullSecret")
	if err != nil {
		return fmt.Errorf("HostedCluster pullSecret reference is malformed")
	}
	if specified {
		name, ok := ref["name"].(string)
		if !ok || name == "" {
			return fmt.Errorf("HostedCluster pullSecret reference must name a Secret")
		}
		if r.APIReader == nil {
			return fmt.Errorf("uncached pull-secret reader is not configured")
		}
		secret := &corev1.Secret{}
		if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: hc.GetNamespace(), Name: name}, secret); err != nil {
			return fmt.Errorf("cannot read HostedCluster pull Secret")
		}
		pullSecret = secret.Data[corev1.DockerConfigJsonKey]
		if len(pullSecret) == 0 {
			return fmt.Errorf("HostedCluster pull Secret has missing or empty .dockerconfigjson")
		}
	}

	var caBundle []byte
	if trustRef, found, _ := unstructured.NestedMap(hc.Object, "spec", "additionalTrustBundle"); found && trustRef != nil {
		if name, ok := trustRef["name"].(string); ok && name != "" && r.APIReader != nil {
			cm := &corev1.ConfigMap{}
			if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: hc.GetNamespace(), Name: name}, cm); err == nil && cm.Data != nil {
				if certs, ok := cm.Data["ca-bundle.crt"]; ok && certs != "" {
					caBundle = []byte(certs)
				}
			}
		}
	}

	_, targetArch, err := upgradev1alpha1.ParseReleaseImageMetadata(hcu.Spec.TargetReleaseImage)
	if err != nil {
		return fmt.Errorf("target release image claim is invalid")
	}
	pools, err := r.listClusterNodePools(ctx, hcu.Namespace, hcu.Name)
	if err != nil {
		return fmt.Errorf("cannot observe worker architectures for release validation")
	}
	for _, pool := range pools.Items {
		arch, _, err := unstructured.NestedString(pool.Object, "spec", "arch")
		if arch == "" {
			arch = "amd64"
		}
		if err != nil || hypershiftv1beta1.ArchAliases[arch] != targetArch {
			return fmt.Errorf("NodePool %q architecture %q is incompatible with target payload architecture %q", pool.GetName(), arch, targetArch)
		}
	}
	images := []struct{ step, image string }{{"target", hcu.Spec.TargetReleaseImage}}
	if intermediate := hcu.Spec.IntermediateReleaseImage; intermediate != "" {
		version, arch, err := upgradev1alpha1.ParseReleaseImageMetadata(intermediate)
		if err != nil {
			return fmt.Errorf("intermediate release image claim is invalid")
		}
		current, currentVersion := GetHostedClusterCurrentRelease(hc)
		if currentVersion != "" {
			current = currentVersion
		}
		if _, err := upgradev1alpha1.ExtractVersion(current); err != nil {
			specImg, _, _ := unstructured.NestedString(hc.Object, "spec", "release", "image")
			if current == "" || samePayload(current, specImg) {
				current = specImg
			}
		}
		_, currentErr := upgradev1alpha1.ExtractVersion(current)
		if currentErr != nil || upgradev1alpha1.IsUpstreamGreater(current, version) {
			if arch != targetArch {
				return fmt.Errorf("intermediate and target release architectures must match")
			}
			images = append(images, struct{ step, image string }{"intermediate", intermediate})
		}
	}
	var clusterMirrorMaps []map[string][]string
	if hcu != nil && hcu.Spec.ControlPlane.ImageContentSources != nil {
		clusterMirrorMaps = append(clusterMirrorMaps, hcuSpecMirrors(hcu))
	} else {
		clusterMirrorMaps = append(clusterMirrorMaps, hostedClusterMirrors(hc))
	}
	clusterMirrorMaps = append(clusterMirrorMaps, r.managementClusterMirrors(ctx))
	reqLogger := log.FromContext(ctx)

	for _, candidate := range images {
		version, arch, err := upgradev1alpha1.ParseReleaseImageMetadata(candidate.image)
		if err != nil {
			return fmt.Errorf("%s release image claim is invalid", candidate.step)
		}

		candidatesToTry := resolveImageCandidates(candidate.image, clusterMirrorMaps...)
		var verifiedMetadata *ReleaseMetadata
		var lastResolveErr error
		var attempted []string

		for _, imageRef := range candidatesToTry {
			attempted = append(attempted, imageRef)
			var metadata ReleaseMetadata
			var resolveErr error
			if caResolver, ok := r.ReleaseResolver.(ReleaseMetadataResolverWithCA); ok && len(caBundle) > 0 {
				metadata, resolveErr = caResolver.ResolveWithCA(ctx, imageRef, pullSecret, caBundle)
			} else {
				metadata, resolveErr = r.ReleaseResolver.Resolve(ctx, imageRef, pullSecret)
			}

			if resolveErr != nil {
				lastResolveErr = resolveErr
				reqLogger.Info("Release payload candidate resolution failed",
					"step", candidate.step,
					"candidate", imageRef,
					"error", resolveErr.Error())
				continue
			}
			if metadata.Version != version {
				lastResolveErr = fmt.Errorf("release payload version %q does not match claimed tag %q", metadata.Version, version)
				reqLogger.Info("Release payload version mismatch on candidate",
					"step", candidate.step,
					"candidate", imageRef,
					"resolvedVersion", metadata.Version,
					"claimedVersion", version)
				continue
			}
			if metadata.Architecture != arch {
				lastResolveErr = fmt.Errorf("release payload architecture %q does not match claimed tag %q", metadata.Architecture, arch)
				reqLogger.Info("Release payload architecture mismatch on candidate",
					"step", candidate.step,
					"candidate", imageRef,
					"resolvedArchitecture", metadata.Architecture,
					"claimedArchitecture", arch)
				continue
			}

			verifiedMetadata = &metadata
			if imageRef != candidate.image {
				reqLogger.Info("Verified release payload via registry mirror",
					"step", candidate.step,
					"claimedImage", candidate.image,
					"resolvedMirror", imageRef,
					"version", metadata.Version,
					"architecture", metadata.Architecture)
			}
			break
		}

		if verifiedMetadata == nil {
			if lastResolveErr != nil {
				reqLogger.Info("All release payload candidate resolutions failed", "step", candidate.step, "error", lastResolveErr.Error())
			}
			return fmt.Errorf("%s release payload could not be verified (attempted %d candidate(s): %s); check registry access, credentials, digest integrity, and payload metadata", candidate.step, len(attempted), strings.Join(attempted, ", "))
		}
	}
	return nil
}

func hcuSpecMirrors(hcu *upgradev1alpha1.HostedClusterUpgrade) map[string][]string {
	if hcu == nil || hcu.Spec.ControlPlane.ImageContentSources == nil || len(*hcu.Spec.ControlPlane.ImageContentSources) == 0 {
		return nil
	}
	mirrorsMap := make(map[string][]string, len(*hcu.Spec.ControlPlane.ImageContentSources))
	for _, entry := range *hcu.Spec.ControlPlane.ImageContentSources {
		source := strings.TrimRight(strings.TrimSpace(entry.Source), "/")
		if source == "" {
			continue
		}
		for _, m := range entry.Mirrors {
			mirrorStr := strings.TrimSpace(m)
			if mirrorStr != "" {
				mirrorsMap[source] = append(mirrorsMap[source], mirrorStr)
			}
		}
	}
	return mirrorsMap
}

// hostedClusterMirrors extracts source-to-mirrors mappings from HostedCluster spec.imageContentSources.
func hostedClusterMirrors(hc *unstructured.Unstructured) map[string][]string {
	if hc == nil {
		return nil
	}
	sources, found, _ := unstructured.NestedSlice(hc.Object, "spec", "imageContentSources")
	if !found || len(sources) == 0 {
		return nil
	}
	mirrorsMap := make(map[string][]string)
	for _, item := range sources {
		entry, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		source, _ := entry["source"].(string)
		source = strings.TrimRight(strings.TrimSpace(source), "/")
		if source == "" {
			continue
		}
		rawMirrors, _, _ := unstructured.NestedSlice(entry, "mirrors")
		for _, m := range rawMirrors {
			mirrorStr, _ := m.(string)
			mirrorStr = strings.TrimSpace(mirrorStr)
			if mirrorStr != "" {
				mirrorsMap[source] = append(mirrorsMap[source], mirrorStr)
			}
		}
	}
	return mirrorsMap
}

// managementClusterMirrors queries cluster-scoped ImageDigestMirrorSet and ImageContentSourcePolicy on the management cluster.
func (r *HostedClusterUpgradeReconciler) managementClusterMirrors(ctx context.Context) map[string][]string {
	if r.Client == nil {
		return nil
	}
	mirrorsMap := make(map[string][]string)

	// 1. Try ImageDigestMirrorSet (config.openshift.io/v1)
	idmsList := &unstructured.UnstructuredList{}
	idmsList.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "config.openshift.io",
		Version: "v1",
		Kind:    "ImageDigestMirrorSet",
	})
	if err := r.Client.List(ctx, idmsList); err == nil {
		sort.Slice(idmsList.Items, func(i, j int) bool { return idmsList.Items[i].GetName() < idmsList.Items[j].GetName() })
		for _, item := range idmsList.Items {
			entries, found, _ := unstructured.NestedSlice(item.Object, "spec", "imageDigestMirrors")
			if !found {
				continue
			}
			for _, entry := range entries {
				m, ok := entry.(map[string]interface{})
				if !ok {
					continue
				}
				source, _ := m["source"].(string)
				source = strings.TrimRight(strings.TrimSpace(source), "/")
				if source == "" {
					continue
				}
				rawMirrors, _, _ := unstructured.NestedSlice(m, "mirrors")
				for _, rawMirror := range rawMirrors {
					mirrorStr, _ := rawMirror.(string)
					mirrorStr = strings.TrimSpace(mirrorStr)
					if mirrorStr != "" {
						mirrorsMap[source] = append(mirrorsMap[source], mirrorStr)
					}
				}
			}
		}
	}

	// 2. Try ImageContentSourcePolicy (operator.openshift.io/v1alpha1)
	icspList := &unstructured.UnstructuredList{}
	icspList.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "operator.openshift.io",
		Version: "v1alpha1",
		Kind:    "ImageContentSourcePolicy",
	})
	if err := r.Client.List(ctx, icspList); err == nil {
		sort.Slice(icspList.Items, func(i, j int) bool { return icspList.Items[i].GetName() < icspList.Items[j].GetName() })
		for _, item := range icspList.Items {
			entries, found, _ := unstructured.NestedSlice(item.Object, "spec", "repositoryDigestMirrors")
			if !found {
				continue
			}
			for _, entry := range entries {
				m, ok := entry.(map[string]interface{})
				if !ok {
					continue
				}
				source, _ := m["source"].(string)
				source = strings.TrimRight(strings.TrimSpace(source), "/")
				if source == "" {
					continue
				}
				rawMirrors, _, _ := unstructured.NestedSlice(m, "mirrors")
				for _, rawMirror := range rawMirrors {
					mirrorStr, _ := rawMirror.(string)
					mirrorStr = strings.TrimSpace(mirrorStr)
					if mirrorStr != "" {
						mirrorsMap[source] = append(mirrorsMap[source], mirrorStr)
					}
				}
			}
		}
	}

	return mirrorsMap
}

// refMatchingPrefix implements containers/image pkg/sysregistriesv2 prefix matching:
// returns the matched prefix length in image when prefix matches a registry host,
// wildcard subdomain (*.example.com), repository namespace, or full repository, or -1.
// Unlike raw strings.HasPrefix, ':' is only accepted after the repository path so
// "example.com" never mis-matches "example.com:5000/repo".
func refMatchingPrefix(image, prefix string) int {
	if strings.HasPrefix(prefix, "*.") {
		if len(prefix) <= 2 || strings.ContainsAny(prefix[2:], "*/:@") {
			return -1
		}
		beforeAt, _, _ := strings.Cut(image, "@")
		hostPort, _, _ := strings.Cut(beforeAt, "/")
		host, _, _ := strings.Cut(hostPort, ":")
		domainSuffix := prefix[1:] // ".example.com"
		if len(host) > len(domainSuffix) && strings.HasSuffix(host, domainSuffix) {
			return len(host)
		}
		return -1
	}
	if len(image) < len(prefix) || !strings.HasPrefix(image, prefix) {
		return -1
	}
	if len(image) == len(prefix) {
		return len(prefix)
	}
	c := image[len(prefix)]
	if c == '/' || c == '@' || (c == ':' && !strings.Contains(image[len(prefix):], "/")) {
		return len(prefix)
	}
	return -1
}

// resolveImageCandidates generates candidate image pullspecs following containers/image
// pkg/sysregistriesv2 FindRegistry longest-prefix-first semantics:
//  1. More specific (longer concrete) source prefixes ALWAYS take precedence over shorter
//     registry/namespace/wildcard prefixes (e.g. "quay.io/openshift-release-dev/ocp-release"
//     always precedes "quay.io/openshift-release-dev" and "quay.io", and exact "a.example.com"
//     precedes "*.example.com").
//  2. Equal-specificity prefixes preserve mirrorMaps priority order and lexicographical source order.
//  3. The original image is always appended last as the final fallback.
func resolveImageCandidates(image string, mirrorMaps ...map[string][]string) []string {
	seen := make(map[string]bool)
	var candidates []string

	addCandidate := func(candidate string) {
		candidate = strings.TrimSpace(candidate)
		if candidate != "" && !seen[candidate] {
			seen[candidate] = true
			candidates = append(candidates, candidate)
		}
	}

	type matchedRule struct {
		source      string
		prefixLen   int
		concreteLen int
		isWildcard  bool
		mapPriority int
		mirrors     []string
	}
	var matches []matchedRule

	for mapIdx, mirrors := range mirrorMaps {
		rawSources := make([]string, 0, len(mirrors))
		for source := range mirrors {
			rawSources = append(rawSources, source)
		}
		sort.Strings(rawSources)
		normalizedMap := make(map[string][]string, len(mirrors))
		for _, source := range rawSources {
			cleanSource := strings.TrimRight(strings.TrimSpace(source), "/")
			if cleanSource != "" {
				normalizedMap[cleanSource] = append(normalizedMap[cleanSource], mirrors[source]...)
			}
		}
		for cleanSource, mirrorList := range normalizedMap {
			matchLen := refMatchingPrefix(image, cleanSource)
			if matchLen == -1 {
				continue
			}
			wildcard := strings.HasPrefix(cleanSource, "*.")
			concrete := len(cleanSource)
			if wildcard {
				concrete = len(cleanSource) - 1
			}
			matches = append(matches, matchedRule{
				source:      cleanSource,
				prefixLen:   matchLen,
				concreteLen: concrete,
				isWildcard:  wildcard,
				mapPriority: mapIdx,
				mirrors:     mirrorList,
			})
		}
	}

	sort.Slice(matches, func(i, j int) bool {
		if matches[i].concreteLen != matches[j].concreteLen {
			return matches[i].concreteLen > matches[j].concreteLen
		}
		if matches[i].isWildcard != matches[j].isWildcard {
			return !matches[i].isWildcard
		}
		if matches[i].mapPriority != matches[j].mapPriority {
			return matches[i].mapPriority < matches[j].mapPriority
		}
		return matches[i].source < matches[j].source
	})

	for _, m := range matches {
		suffix := image[m.prefixLen:]
		for _, mirror := range m.mirrors {
			cleanMirror := strings.TrimRight(strings.TrimSpace(mirror), "/")
			if cleanMirror == "" {
				continue
			}
			// Wildcard host matches preserve ":port/..." in suffix; do not concatenate
			// a port suffix onto a mirror that already specifies a path or port.
			if m.isWildcard && strings.HasPrefix(suffix, ":") && strings.Contains(suffix, "/") && (strings.Contains(cleanMirror, "/") || strings.Contains(cleanMirror, ":")) {
				continue
			}
			addCandidate(cleanMirror + suffix)
		}
	}

	addCandidate(image)
	return candidates
}
