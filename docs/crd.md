# HostedClusterUpgrade Custom Resource Specification

This document details all configuration fields inside the `HostedClusterUpgrade` Custom Resource (CR) spec and explains the observed telemetry fields reported in status.

---

## 1. Specification Fields (`.spec`)

| Field | Type | Required / Optional | Description |
| :--- | :--- | :--- | :--- |
| **`targetReleaseImage`** | `string` | **Required** | The target OpenShift release payload image. Must include the version tag and immutable SHA-256 digest (e.g. `quay.io/openshift-release-dev/ocp-release:4.14.0-x86_64@sha256:...`). |
| **`intermediateReleaseImage`** | `string` | *Optional* | A single intermediate release image used for 2-minor EUS jumps (e.g. moving from `4.12` to `4.14` via `4.13`). |
| **`pausedUntil`** | `string` | *Optional* | Pauses coordinator actions. Set to `"true"` for indefinite pausing, or an RFC3339 timestamp for a scheduled pause. Set to `"false"` or omit to resume active reconciliation. |
| **`controlPlane.startAt`** | `string` | *Optional* | An RFC3339 timestamp specifying the earliest time the control plane upgrade may start. If omitted, the control plane upgrades immediately after preflight checks pass. |
| **`controlPlane.imageContentSources`** | `array` | *Optional* | List of image mirror sources (`source` and `mirrors[]`) managing `HostedCluster.spec.imageContentSources`. `nil` (omitted) leaves the field unmanaged; an explicit empty list (`[]`) clears existing mirrors after locking workers. |
| **`rolloutPolicy.maxParallelNodePools`** | `integer` | *Optional* | Maximum number of NodePools within the active group that can upgrade concurrently. Defaults to `1`. |
| **`nodePoolGroups`** | `array` | *Optional* | Ordered list of NodePool rollout groups. Groups execute sequentially in list order. Each entry requires a `name` and optional `startAt`, `config` (`[]LocalObjectReference`), and `tuningConfig` (`[]LocalObjectReference`). Unlabeled pools belong to group `"default"`, which is automatically appended last if not defined. Referenced source ConfigMaps must exist in `<hc_namespace>` (mutable or immutable); HUC snapshots them into `immutable: true` ConfigMaps (`<base>-huc-<10hex>`) on live NodePools. |
| **`nodePoolConfigs`** | `array` | *Optional* | Per-NodePool config overrides when pools in the same group require distinct configurations. Each entry requires `name` (matching a NodePool in the cluster) and optional `config` and `tuningConfig`. |

Each `config` or `tuningConfig` list accepts at most 10 distinct source ConfigMap references in `<hc_namespace>` (standard mutable or immutable, non-terminating). A `config` ConfigMap contains valid `MachineConfig`, `KubeletConfig` (at most one per NodePool), `ContainerRuntimeConfig`, `ImageDigestMirrorSet`, `ImageContentSourcePolicy`, or `ClusterImagePolicy` YAML in `data.config`; a `tuningConfig` ConfigMap contains a single `tuned.openshift.io/v1` `Tuned` or `performance.openshift.io/v2` `PerformanceProfile` document (at most one `PerformanceProfile` per NodePool) in `data.tuning`. Live `NodePool.spec.config` and `spec.tuningConfig` reference only HUC's immutable snapshot ConfigMaps (`<base>-huc-<10hex>`). Omitted lists remain unmanaged; explicit empty lists clear the managed field.

---

## 2. Status Telemetry Fields (`.status`)

| Field | Type | Description |
| :--- | :--- | :--- |
| **`phase`** | `string` | Current upgrade state machine phase: `PreflightChecks`, `PendingSchedule`, `UpgradingControlPlane`, `VerifyingControlPlane`, `UpgradingNodePools`, `Completed`, `Blocked`, or `Paused`. |
| **`message`** | `string` | Human-readable explanation of current activity, schedule countdowns, or active blockers. |
| **`startTime`** | `string` | RFC3339 timestamp when the upgrade process actively started (transitioned past `Idle`). |
| **`completionTime`** | `string` | RFC3339 timestamp when the entire upgrade process completed. |
| **`aggregatedNodeStatus`** | `object` | Summary of `total`, `updated`, `ready`, `draining`, and `drainBlocked` worker nodes summed across all NodePools (e.g. `{"total": 12, "updated": 4, "ready": 10, "draining": 1, "drainBlocked": 1}`). |
| **`nodeBlockersSummary`** | `string` | Concise cluster-level overview printed in `oc get hostedclusterupgrade` (`NODE-BLOCKERS` column), summarizing blocked CAPI drains (with `nodeDrainTimeout` cutoff countdowns), blocked NodePools, or HCCO drain eviction failures (`"None"` when clear). |
| **`targetReleaseSummary`** | `string` | Compact target release tag and 8-char digest printed in `oc get hostedclusterupgrade` (`TARGET-IMAGE` column, e.g. `4.21.42-x86_64@sha256:e2c70fca`); use `-o wide` (`TARGET-PULLSPEC`) for the full registry pullspec and 64-char digest. |
| **`controlPlaneStatus`** | `object` | Detailed control plane component rollout status: active target image, total components, upgraded components, and component-specific blockers. |
| **`nodePoolStatuses`** | `array` | Per-NodePool status entries detailing pool phase (`Scheduled`, `Upgrading`, `Completed`, `Blocked`), node counts, active CAPI Machine `drains` (`machine`, `node`, `phase`, `blocked`, `startedAt`, `timeout`, `forceDrainAt`, `message`), schedules, and blockers. |
| **`drainDiagnostics`** | `object` | Best-effort cluster-level drain/eviction hints collected from HCCO logs (primarily surfacing `InPlace` MCD/HCCO drain blocks), including collection availability and recent messages. |
| **`guestAccess`** | `object` | Summary of observer credential lifecycle: maintenance readiness, credential availability, expiration timestamp, and delivery secret name. |
| **`guestAssessment`** | `object` | Result of guest cluster health assessment: verdict state (`Ready`, `Converging`, `Unhealthy`, `Unavailable`, `AccessDenied`), reason, expected version, operator summaries, and active blockers. |
| **`guestAssessment.virtualization`** | `object` | Dedicated summary of OpenShift Virtualization operator name and version (reported separately from in-tree ClusterOperators). |
| **`workerAdmission`** | `object` | Record of worker admission authorization, binding the upgrade plan to target release identity and admission timestamp. |
| **`completedPlanHash`** | `string` | SHA-256 digest of the certified upgrade plan (release image, IDMS, and per-NodePool source ConfigMap names + UID-independent content digests). Any plan or source ConfigMap content change re-enters `PreflightChecks` even when `targetReleaseImage` is unchanged. |
| **`managedConfigMaps`** | `array` | Write-ahead inventory of HUC-managed `immutable: true` snapshot ConfigMap names (`<base>-huc-<10hex>`) in `<hc_namespace>`. Persisted before snapshot creation; superseded snapshots no longer referenced by any cluster NodePool are automatically deleted (and pruned from status) once all NodePools converge, and unused snapshots are deleted on `HostedClusterUpgrade` deletion while active snapshots referenced by live NodePools are left intact. |
| **`nodePoolStatuses[].baselineRolloutConfig`** | `string` | Pre-actuation version-independent NodePool config hash (`hypershift.openshift.io/nodePoolCurrentRolloutConfig` on HyperShift 4.24+, or `cfg:<hypershift.openshift.io/nodePoolCurrentConfig>` on HyperShift 4.20–4.23) recorded prior to `controlPlane.imageContentSources` mirror changes, requiring the same-domain hash to advance alongside fresh HyperShift/CAPI completion evidence. Cleared on completion or mirror revert. |
| **`nodePoolStatuses[].baselineMirrorHash`** | `string` | Canonical `HostedCluster.spec.imageContentSources` digest paired with `baselineRolloutConfig` prior to actuating an image mirror change. Cleared on completion or mirror revert. |
| **`nodePoolStatuses[].configRollout`** | `boolean` | Tracks a pending or active `controlPlane.imageContentSources` mirror rollout or per-NodePool `config`/`tuningConfig` rollout (including pools waiting for their group or schedule). Cleared after verified completion. |

---

## 3. Status Conditions

The coordinator maintains standard Kubernetes conditions in `status.conditions`:

- **`Ready`:** `True` when the upgrade has reached `Completed`.
- **`Progressing`:** `True` while an upgrade is actively rolling out or waiting on a schedule/convergence gate.
- **`Failing`:** `True` when `status.phase` is `Blocked`.
- **`GuestAccessMaintenanceReady`:** Indicates whether guest observer credentials and RBAC are maintained and ready for rotation.
- **`GuestCredentialAvailable`:** Reflects whether a valid, unexpired observer bearer token is delivered and usable.
- **`GuestAssessmentReady`:** Reports whether the latest scoped guest health assessment passed for the active upgrade purpose.

For state-transition diagrams and a complete table mapping `status.phase` and `status.message` patterns to green-path recovery actions, see [State Machine, Status Messages & Recovery Paths](user-guide.md#7-state-machine-status-messages--recovery-paths).

---

## 4. GitOps Integration

For detailed instructions on integrating `HostedClusterUpgrade` resources with ArgoCD, setting drift ignore rules, and registering custom health checks, see the [GitOps Integration Guide](gitops.md).
