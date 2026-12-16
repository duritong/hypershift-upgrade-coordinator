/*
Copyright 2026 mh@immerda.ch

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"golang.org/x/mod/semver"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// ImagePattern matches: registry.domain.com/path:version-arch@sha256:digest
var ImagePattern = regexp.MustCompile(`^(\S+)/(\S+):([0-9]+\.[0-9]+\.[0-9]+-[a-zA-Z0-9_][a-zA-Z0-9_.-]*)@sha256:([a-fA-F0-9]{64})$`)

// ParseVersionFromPullspec extracts the semantic version from the tag slice: <version>-<arch>
func ParseVersionFromPullspec(pullspec string) (string, error) {
	version, _, err := ParseReleaseImageMetadata(pullspec)
	return version, err
}

// ParseReleaseImageMetadata extracts the full semantic version and final architecture
// suffix from a digest-pinned release tag. It does not inspect the image payload.
func ParseReleaseImageMetadata(pullspec string) (version, arch string, err error) {
	matches := ImagePattern.FindStringSubmatch(pullspec)
	if len(matches) < 4 {
		return "", "", fmt.Errorf("invalid pullspec format: must match registry.domain.com/path:version-arch@sha256:digest")
	}
	tag := matches[3] // e.g. "4.20.44-x86_64", "4.16.0-rc.1-x86_64"
	idx := strings.LastIndex(tag, "-")
	version, arch = tag[:idx], tag[idx+1:]
	if !semver.IsValid("v" + version) {
		return "", "", fmt.Errorf("invalid semantic version extracted from pullspec: %s", version)
	}
	if arch == "" {
		return "", "", fmt.Errorf("missing architecture suffix in pullspec")
	}
	return version, arch, nil
}

// SamePayload compares two image pullspecs by immutable digest reference.
// Mirror repositories and tags may differ; payload identity is determined by digest.
func SamePayload(a, b string) bool {
	_, ad, aok := strings.Cut(a, "@")
	_, bd, bok := strings.Cut(b, "@")
	return aok && bok && ad != "" && ad == bd
}

// GetHostedClusterCurrentRelease extracts the current release image and semantic version from HostedCluster status or spec.
func GetHostedClusterCurrentRelease(uHC *unstructured.Unstructured) (string, string) {
	if uHC == nil {
		return "", ""
	}
	history, found, _ := unstructured.NestedSlice(uHC.Object, "status", "version", "history")
	if found && len(history) > 0 {
		for _, item := range history {
			hMap, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			state, _ := hMap["state"].(string)
			if state == "Completed" {
				img, _ := hMap["image"].(string)
				ver, _ := hMap["version"].(string)
				if img != "" || ver != "" {
					if ver == "" {
						ver, _ = ExtractVersion(img)
					}
					return img, ver
				}
			}
		}
		if hMap, ok := history[0].(map[string]interface{}); ok {
			img, _ := hMap["image"].(string)
			ver, _ := hMap["version"].(string)
			if img != "" || ver != "" {
				if ver == "" {
					ver, _ = ExtractVersion(img)
				}
				return img, ver
			}
		}
	}

	desiredImg, foundImg, _ := unstructured.NestedString(uHC.Object, "status", "version", "desired", "image")
	desiredVer, _, _ := unstructured.NestedString(uHC.Object, "status", "version", "desired", "version")
	if foundImg && desiredImg != "" {
		if desiredVer == "" {
			desiredVer, _ = ExtractVersion(desiredImg)
		}
		return desiredImg, desiredVer
	}

	specImg, _, _ := unstructured.NestedString(uHC.Object, "spec", "release", "image")
	specVer, _ := ExtractVersion(specImg)
	return specImg, specVer
}

// OCP5MinorOffset maps OCP 5.x minors onto the continuous 4.x minor timeline.
// Upstream HyperShift dual-versions OCP 5.0 with OCP 4.23 (both Kubernetes 1.36),
// so 5.x corresponds to normalized minor 23 + x (5.0 -> 23, 5.1 -> 24, 5.2 -> 25).
const OCP5MinorOffset = 23

// GetNormalizedOCPMinor parses a version or pullspec string and returns its
// continuous minor index across the supported OCP 4.x / 5.x release series
// (4.y -> y for 0 <= y <= 23, 5.x -> 23 + x for x >= 0).
func GetNormalizedOCPMinor(versionInput string) (int, error) {
	major, minor, err := GetMajorMinor(versionInput)
	if err != nil {
		return 0, err
	}
	if minor < 0 {
		return 0, fmt.Errorf("invalid negative minor version: %d", minor)
	}
	switch major {
	case 4:
		if minor > OCP5MinorOffset {
			return 0, fmt.Errorf("unsupported OpenShift 4.x minor version %d.%d above the 4.23/5.0 major version bridge", major, minor)
		}
		return minor, nil
	case 5:
		return OCP5MinorOffset + minor, nil
	default:
		return 0, fmt.Errorf("invalid major version %d: only OpenShift 4.x and 5.x are supported", major)
	}
}

// ValidateUpgradePath validates release images and forward upgrade hops across
// OpenShift 4.x and 5.x (where OCP 5.0 == 4.23, allowing 4.22 -> 4.23, 4.22 -> 5.0,
// and 4.23 -> 5.0, with at most one normalized minor hop per step).
// currentRelease may be a version or pullspec; intermediatePullspec may be empty.
// allowTargetEqualCurrent permits target equality when recovering an upgrade whose
// control plane reached target. Admission (allowTargetEqualCurrent=false) allows
// target equality only when the target pullspec has the identical immutable payload digest.
// An intermediate at or behind current is skipped, but must still precede target.
func ValidateUpgradePath(currentRelease, targetPullspec, intermediatePullspec string, allowTargetEqualCurrent bool) error {
	return validateUpgradePath(currentRelease, currentRelease, targetPullspec, intermediatePullspec, allowTargetEqualCurrent)
}

func validateUpgradePath(currentVersion, currentImage, targetPullspec, intermediatePullspec string, allowTargetEqualCurrent bool) error {
	currentVersion, err := ExtractVersion(currentVersion)
	if err != nil {
		return fmt.Errorf("current cluster release image format is invalid: %w", err)
	}
	targetVersion, err := ParseVersionFromPullspec(targetPullspec)
	if err != nil {
		return fmt.Errorf("spec.targetReleaseImage format is invalid (%q): %w", targetPullspec, err)
	}
	var intermediateVersion string
	if intermediatePullspec != "" {
		intermediateVersion, err = ParseVersionFromPullspec(intermediatePullspec)
		if err != nil {
			return fmt.Errorf("spec.intermediateReleaseImage format is invalid (%q): %w", intermediatePullspec, err)
		}
	}

	currNorm, err := GetNormalizedOCPMinor(currentVersion)
	if err != nil {
		return err
	}
	tgtNorm, err := GetNormalizedOCPMinor(targetVersion)
	if err != nil {
		return err
	}
	var intNorm int
	if intermediateVersion != "" {
		intNorm, err = GetNormalizedOCPMinor(intermediateVersion)
		if err != nil {
			return err
		}
	}

	comparison := semver.Compare("v"+currentVersion, "v"+targetVersion)
	if comparison > 0 || tgtNorm < currNorm {
		return fmt.Errorf("invalid version progression: target version '%s' is not strictly greater than current version '%s'", targetVersion, currentVersion)
	}
	if comparison == 0 && !allowTargetEqualCurrent {
		if !SamePayload(currentImage, targetPullspec) {
			return fmt.Errorf("invalid version progression: target version '%s' is not strictly greater than current version '%s' (equality allowed only with identical payload digest)", targetVersion, currentVersion)
		}
		if intermediateVersion != "" {
			if !IsUpstreamGreater(intermediateVersion, targetVersion) || intNorm > tgtNorm {
				return fmt.Errorf("invalid version progression: target version '%s' is not strictly greater than intermediate version '%s'", targetVersion, intermediateVersion)
			}
		}
		return nil
	}
	if intermediateVersion != "" {
		if !IsUpstreamGreater(intermediateVersion, targetVersion) || intNorm > tgtNorm {
			return fmt.Errorf("invalid version progression: target version '%s' is not strictly greater than intermediate version '%s'", targetVersion, intermediateVersion)
		}
		if IsUpstreamGreater(currentVersion, intermediateVersion) {
			if intNorm-currNorm > 1 {
				return fmt.Errorf("invalid minor version jump: intermediate version '%s' is more than 1 minor version ahead of current version '%s'", intermediateVersion, currentVersion)
			}
			if tgtNorm-intNorm > 1 {
				return fmt.Errorf("invalid minor version jump: target version '%s' is more than 1 minor version ahead of intermediate version '%s'", targetVersion, intermediateVersion)
			}
			return nil
		}
	}
	if tgtNorm-currNorm > 1 {
		return fmt.Errorf("unsupported direct multi-minor jump: target version '%s' is more than 1 minor version ahead of current version '%s'", targetVersion, currentVersion)
	}
	return nil
}

// ExtractVersion preserves the full semantic version from a release pullspec or raw status version.
func ExtractVersion(input string) (string, error) {
	if input == "" {
		return "", fmt.Errorf("empty version string")
	}

	if strings.Contains(input, "@sha256:") || strings.Contains(input, "/") {
		return ParseVersionFromPullspec(input)
	}

	v := strings.TrimPrefix(input, "v")
	core, _, _ := strings.Cut(v, "-")
	core, _, _ = strings.Cut(core, "+")
	if !semver.IsValid("v"+v) || len(strings.Split(core, ".")) != 3 {
		return "", fmt.Errorf("invalid semantic version: %s", input)
	}
	return v, nil
}

// IsUpstreamGreater compares two version/pullspec strings to ensure vNext is strictly greater than vPrev.
func IsUpstreamGreater(vPrev, vNext string) bool {
	pVer, errPrev := ExtractVersion(vPrev)
	nVer, errNext := ExtractVersion(vNext)
	if errPrev != nil || errNext != nil {
		return false
	}
	return semver.Compare("v"+pVer, "v"+nVer) < 0
}

// GetMajorMinor parses a version or pullspec string and returns major, minor as integers.
func GetMajorMinor(versionInput string) (int, int, error) {
	version, err := ExtractVersion(versionInput)
	if err != nil {
		return 0, 0, err
	}

	parts := strings.Split(version, ".")
	if len(parts) < 2 {
		return 0, 0, fmt.Errorf("invalid semantic version format (expected major.minor.patch): %s", version)
	}

	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, fmt.Errorf("failed to parse major version: %v", err)
	}

	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, fmt.Errorf("failed to parse minor version: %v", err)
	}

	return major, minor, nil
}

// IsOCP422MigratorDeletesBug detects the upstream HyperShift 4.22 bug (OCPBUGS-130965)
// where CVO's 0000_01_cleanup.yaml deletes kube-storage-version-migrator-operator and
// migrator deployments without omitting the 0000_50 operator deployment manifest on
// release-4.22, leaving Upgradeable=False (Reason=ResourceDeletesInProgress) permanently.
// It matches only when OCP is 4.22.x, Reason is strictly "ResourceDeletesInProgress"
// (never "MultipleReasons"), and every resource listed after "; resources=" is one of
// the two migrator deployments.
// TODO(OCPBUGS-130965): Remove once OCP 4.22 backports OCPBUGS-130965 or 4.22 reaches EOL.
func IsOCP422MigratorDeletesBug(versionInput, reason, message string) bool {
	if reason != "ResourceDeletesInProgress" {
		return false
	}
	major, minor, err := GetMajorMinor(versionInput)
	if err != nil || major != 4 || minor != 22 {
		return false
	}
	_, rawResources, ok := strings.Cut(strings.TrimSpace(message), "; resources=")
	if !ok {
		return false
	}
	items := strings.Split(strings.TrimSpace(rawResources), ",")
	if len(items) == 0 {
		return false
	}
	for _, item := range items {
		trimmed := strings.TrimSpace(item)
		switch trimmed {
		case `deployment "openshift-kube-storage-version-migrator-operator/kube-storage-version-migrator-operator"`,
			`deployment "openshift-kube-storage-version-migrator/migrator"`:
		default:
			return false
		}
	}
	return true
}

// ResolveNodePoolDesiredConfig resolves the desired config and tuningConfig for a given NodePool,
// applying precedence: explicit pool override (spec.nodePoolConfigs) > group-level configuration (spec.nodePoolGroups).
// A nil return value indicates the field is unmanaged by HUC.
func ResolveNodePoolDesiredConfig(spec HostedClusterUpgradeSpec, groupName, poolName string) (*[]corev1.LocalObjectReference, *[]corev1.LocalObjectReference) {
	var desiredConfig *[]corev1.LocalObjectReference
	var desiredTuningConfig *[]corev1.LocalObjectReference

	for _, g := range spec.NodePoolGroups {
		if g.Name == groupName {
			desiredConfig = g.Config
			desiredTuningConfig = g.TuningConfig
			break
		}
	}

	for _, p := range spec.NodePoolConfigs {
		if p.Name == poolName {
			if p.Config != nil {
				desiredConfig = p.Config
			}
			if p.TuningConfig != nil {
				desiredTuningConfig = p.TuningConfig
			}
			break
		}
	}

	return desiredConfig, desiredTuningConfig
}

// FormatShortReleaseImage shortens a release pullspec for `oc get` table output:
//   - Tagged + digested ("quay.io/.../ocp-release:4.21.42-x86_64@sha256:22222222...") -> "4.21.42-x86_64@sha256:22222222"
//   - Digest-only ("quay.io/.../ocp-release@sha256:22222222...") -> "ocp-release@sha256:22222222"
//   - Tag-only ("quay.io/.../ocp-release:4.21.42-x86_64") -> "4.21.42-x86_64"
func FormatShortReleaseImage(pullspec string) string {
	s := strings.TrimSpace(pullspec)
	if s == "" {
		return ""
	}
	beforeAt, digest, hasDigest := strings.Cut(s, "@")
	var shortDigest string
	if hasDigest && digest != "" {
		if algo, hex, ok := strings.Cut(digest, ":"); ok && len(hex) > 8 {
			shortDigest = algo + ":" + hex[:8]
		} else {
			shortDigest = digest
		}
	}

	lastSlash := strings.LastIndex(beforeAt, "/")
	lastColon := strings.LastIndex(beforeAt, ":")
	var base string
	if lastColon > lastSlash {
		// Has an explicit tag after any registry host:port
		base = beforeAt[lastColon+1:]
	} else if lastSlash != -1 {
		base = beforeAt[lastSlash+1:]
	} else {
		base = beforeAt
	}

	const maxSummaryLen = 128
	if shortDigest != "" {
		if base != "" {
			suffix := "@" + shortDigest
			if len(base)+len(suffix) > maxSummaryLen {
				keep := maxSummaryLen - len(suffix)
				if keep <= 0 {
					return truncateUTF8String(shortDigest, maxSummaryLen)
				}
				base = truncateUTF8String(base, keep)
			}
			return base + suffix
		}
		return truncateUTF8String(shortDigest, maxSummaryLen)
	}
	return truncateUTF8String(base, maxSummaryLen)
}

func truncateUTF8String(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && (s[maxBytes]&0xC0) == 0x80 {
		maxBytes--
	}
	return s[:maxBytes]
}
