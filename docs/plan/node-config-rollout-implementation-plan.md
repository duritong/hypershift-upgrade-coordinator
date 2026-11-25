# Node Configuration & IDMS Rollout Orchestration — Implementation Plan

- **Status:** Ready for Implementation (Handoff Specification)
- **Target API:** `upgrade.0xshift.dev/v1alpha1` (`HostedClusterUpgrade`)
- **Primary Packages:** `api/v1alpha1/`, `internal/controller/`, `cmd/main.go`, `config/rbac/`, `docs/`
- **Immutable Contract:** Do **not** modify `docs/vision.md` or upstream reference material in `tmp/hypershift`.

---

## 1. Problem Statement & Goals

Upstream HyperShift triggers worker rollouts not only when `NodePool.spec.release.image` changes, but also when node-level configuration or image mirror configuration changes:
1. **Per-NodePool configuration:** `NodePool.spec.config[]` (`MachineConfig`, `KubeletConfig`, `ContainerRuntimeConfig`, `ImageDigestMirrorSet`, `ImageContentSourcePolicy`, `ClusterImagePolicy`) and `NodePool.spec.tuningConfig[]` (`Tuned`, `PerformanceProfile`).
2. **Cluster-wide configuration:** `HostedCluster.spec.imageContentSources[]` (propagated to guest `ImageDigestMirrorSet/cluster` by HCCO and to `<hc_ns>-<hc_name>/ignition-config-image-content-sources` by CPO, altering every `NodePool`'s rollout hash simultaneously).

Without coordinator orchestration, merging a configuration or IDMS update in GitOps immediately triggers concurrent node replacements or in-place MCD drains across NodePools during business hours, and Kustomize hash rotation with ArgoCD `prune: true` prematurely deletes outgoing `ConfigMap`s while waiting NodePools still reference them.

### Goals
1. **Single-Singleton Orchestration:** Extend `HostedClusterUpgrade` (keeping its 1:1 `HostedCluster` naming/UID lock model) to orchestrate **config-only rollouts** (`samePayload` release image) and **combined release + config rollouts** (single reboot/replacement per node) across `spec.nodePoolGroups` schedules and `spec.rolloutPolicy.maxParallelNodePools`.
2. **Safe Cluster Bootstrapping & Brownfield Adoption:** Support Day-1 cluster creation (zero mutations during `Phase: Installing`, zero-rollout adoption once installed), incremental brownfield onboarding (`nil` pointer slices = unmanaged), and Day-$N$ new `NodePool` additions via single-source GitOps templating.
3. **In-Use `ConfigMap` Finalizer Protection:** Protect referenced `ConfigMap`s against premature ArgoCD `prune: true` deletion using a deterministic per-HCU finalizer without requiring cluster-wide `ConfigMap` `list`/`watch` permissions or informers.
4. **Zero-Trust Config Completion & CAPI v1.14+ Compatibility:** Prove config rollout convergence via HyperShift rollout/payload hashes, CAPI child `MachineSet` revisions (replacing broken CAPI v1.14+ `v1beta2.upToDateReplicas`), `InPlace` MCD failure detection, and CPO core-config materialization gates.

### Explicit Non-Goals
- **No second CRD:** A separate CRD would contend with `HostedClusterUpgrade` over `NodePool.spec.pausedUntil`, `worker-lock-owner` UID annotations, guest-observer Secrets, and Prometheus gauge series.
- **No steady-state `pausedUntil: "true"` at rest:** In HyperShift (`capi.go:395-427`), `NodePool.spec.pausedUntil` stamps `cluster.x-k8s.io/paused: "true"` onto `MachineDeployment` and `MachineSet`, which freezes Cluster Autoscaler, replica scaling, and `MachineHealthCheck` auto-repair. Worker locks must exist only during active HUC rollouts and be restored upon `Completed` or HCU deletion.
- **No `ImageTagMirrorSet` (`ITMS`) in `NodePool.spec.config`:** Upstream `defaultAndValidateConfigManifest` (`hypershift-operator/controllers/nodepool/config.go:448-484`) rejects `ImageTagMirrorSet`.
- **No fleet-wide `ConfigMap` informer/cache:** All `ConfigMap` reads/patches must bypass the controller-runtime cache.

---

## 2. Upstream HyperShift Mechanics Reference

Implementers must preserve compatibility with these verified upstream `NodePoolReconciler` (`tmp/hypershift/hypershift-operator/controllers/nodepool/`) and HCCO (`tmp/hypershift/control-plane-operator/hostedclusterconfigoperator/`) invariants:

1. **Two-Hash Model (`config.go:196-221`, `token.go:199-241`)**:
   - `RolloutHash()` / `RolloutHashWithoutVersion()`: hashes spec-driven rollout inputs (`rolloutMcoRawConfig`, `pullSecret.name`, `additionalTrustBundle.name`, `rolloutGlobalConfig`, non-default `rhelStream`, `endpointConfig`, plus `releaseImage.Version()` in `RolloutHash()`).
     - Completed baseline on `NodePool`: `hypershift.openshift.io/nodePoolCurrentRolloutConfig` (`RolloutHashWithoutVersion()`).
     - Active target on `NodePool`: `hypershift.openshift.io/nodePoolInProgressRolloutConfig` (`RolloutHash()`).
     - Active target persisted atomically with CAPI `dataSecretName` on `MachineDeployment`/`MachineSet`: `hypershift.openshift.io/nodePoolTargetRolloutConfig` (`RolloutHash()`, `capi.go:672,745`).
   - `Hash()`: full payload hash (adds management-side HAProxy static pod images and status-derived `noProxy` defaults). Names `token-<np>-<hash>` and `user-data-<np>-<hash>` Secrets in `<hc_ns>-<hc_name>`. Completed hash on `NodePool`: `hypershift.openshift.io/nodePoolCurrentConfigVersion`. Management-only drift sets `ConfigUpdatePending=True` (`Reason: ManagementConfigDrift`) without rolling nodes.
2. **Execution Order Around `pausedUntil` (`nodepool_controller.go:351-507`)**:
   - **Before line 465 (`IsReconciliationPaused`)**:
     - `signalConditions` runs: `ValidMachineConfig` (`True`/`False`), `UpdatingConfig=True` (when `RolloutHashWithoutVersion() != nodePoolCurrentRolloutConfig`), and `ValidGeneratedPayload=False (NotFound)` / `ReachedIgnitionEndpoint=False (NotFound)` (because `token-<np>-<newHash>` is not created until unpaused).
     - `ntoReconcile` (`nto.go:494-597`) runs: mirrors `KubeletConfig`, `ContainerRuntimeConfig`, `Tuned`, and `PerformanceProfile` ConfigMaps to `<hc_ns>-<hc_name>`. Consequently, **per-pool `spec.config`/`tuningConfig` must not be mutated on waiting groups until each group's window opens**, rather than mutating all pools upfront behind `pausedUntil`.
   - **At line 465 (when paused)**: `capi.Pause()` sets `cluster.x-k8s.io/paused: "true"` on `MachineDeployment`/`MachineSet` and returns early before `token.Reconcile()` and `capi.Reconcile()`.
   - **Reactive pausing does not stop `InPlace` (`inplaceupgrader.go:80-107`)**: Once `nodePoolTargetConfigVersion` is written to a `MachineSet`, HCCO's `inplaceupgrader` ignores `cluster.x-k8s.io/paused` and drains/updates all nodes in that pool. Cluster-wide `HostedCluster` config mutations **must** lock all `NodePool`s *before* mutating `HostedCluster.spec`.
3. **CPO Core-Config Materialization (`hostedcontrolplane_controller.go:2633-2655`, `config.go:335-364`)**:
   - `HostedCluster.spec.imageContentSources` is reconciled asynchronously by CPO into ConfigMap `ignition-config-image-content-sources` (label `hypershift.openshift.io/core-ignition-config: "true"`) in `<hc_ns>-<hc_name>` (or deleted when empty). `NodePoolReconciler` wakes immediately on `HostedCluster` events—potentially *before* CPO writes `ignition-config-image-content-sources`—and `enqueueNodePoolsForConfig` (`nodepool_controller.go:1134-1147`) has an upstream namespace mismatch (`cm.Namespace` vs `<hc_ns>`). HUC must fence worker rollout entry until CPO materializes (or deletes) `ignition-config-image-content-sources`.
4. **Sysctl-Only `Tuned` vs Boot/Kernel `TuningConfig` (`config.go:245-252`, `nto.go:349-416`)**:
   - `ConfigGenerator` hashes `hypershift.openshift.io/nto-generated-machine-config: "true"` ConfigMaps, **not** `NodePool.spec.tuningConfig` directly. A daemon/sysctl-only `Tuned` change updates guest `Tuned` pods without changing `RolloutHashWithoutVersion()` or `nodePoolCurrentConfigVersion`, whereas `PerformanceProfile` / boot `Tuned` changes emit `nto-generated-machine-config` ConfigMaps and surface `performance.operator.openshift.io/Progressing` and `/Degraded` conditions on the `NodePool`.
5. **CAPI v1.14+ `Replace` Completion (`nodepool_controller.go:957-1019`)**:
   - CAPI v1.14+ compares `Node.status.nodeInfo.kubeletVersion` (`v1.33.x`) against `Machine.spec.version` (`4.20.x`), leaving `MachineDeployment.status.v1beta2.upToDateReplicas` at `0` permanently for `Replace` pools. Upstream HyperShift verifies child `MachineSet` revisions (`MachineDeploymentComplete`) instead.
6. **`InPlace` Failure Reporting (`inplaceupgrader.go:224-265`, `conditions.go:479-490`)**:
   - When a guest node enters `machineconfiguration.openshift.io/state: Degraded`, HCCO sets `MachineSet.annotations["hypershift.openshift.io/nodePoolUpgradeInProgressFalse"] = "Node <n> in nodepool degraded: <reason>"`, and HyperShift sets `UpdatingConfig=False` with `Reason: InplaceUpgradeFailed`. While in progress, HCCO sets `hypershift.openshift.io/nodePoolUpgradeInProgressTrue = "Nodepool update in progress. Target Config version: <hash>. Total Nodes: <T>. Upgraded: <U>"`.

---

## 3. API & Schema Changes (`api/v1alpha1/`)

### 3.1 Spec Additions (`hostedclusterupgrade_types.go`)

Use pointer slices (`*[]...`) everywhere so `nil` means **"unmanaged by HUC"** (preserve live resource field) and `&[]...{}` means **"explicitly empty / clear target field"**.

```go
// ImageContentSource mirrors hypershiftv1beta1.ImageContentSource wire format
// without pulling external CEL/CRD markers into HUC's generated CRD schema.
type ImageContentSource struct {
	// Source is the repository that users refer to in image pull specifications.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=255
	Source string `json:"source"`

	// Mirrors are one or more repositories that may also contain the same images.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=255
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=255
	Mirrors []string `json:"mirrors,omitempty"`
}

type ControlPlaneUpgradeSpec struct {
	// StartAt is the earliest time control plane release or cluster-wide config changes may begin.
	// +optional
	StartAt *metav1.Time `json:"startAt,omitempty"`

	// ImageContentSources optionally manages HostedCluster.spec.imageContentSources.
	// Nil leaves HostedCluster.spec.imageContentSources unmanaged; an empty slice ([]ImageContentSource{})
	// removes existing imageContentSources after locking worker NodePools.
	// +optional
	// +nullable
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=255
	ImageContentSources *[]ImageContentSource `json:"imageContentSources,omitempty"`
}

type NodePoolGroupSpec struct {
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// +optional
	StartAt *metav1.Time `json:"startAt,omitempty"`

	// Config optionally manages NodePool.spec.config for pools in this group
	// unless overridden for a specific pool in spec.nodePoolConfigs.
	// Referenced ConfigMaps must exist in the HostedCluster namespace and set immutable: true.
	// +optional
	// +nullable
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Config *[]corev1.LocalObjectReference `json:"config,omitempty"`

	// TuningConfig optionally manages NodePool.spec.tuningConfig for pools in this group
	// unless overridden for a specific pool in spec.nodePoolConfigs.
	// Referenced ConfigMaps must exist in the HostedCluster namespace and set immutable: true.
	// +optional
	// +nullable
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	TuningConfig *[]corev1.LocalObjectReference `json:"tuningConfig,omitempty"`
}

type NodePoolConfigSpec struct {
	// Name is the exact metadata.name of a NodePool belonging to this HostedCluster.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Config overrides the group-level Config for this specific NodePool when non-nil.
	// +optional
	// +nullable
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	Config *[]corev1.LocalObjectReference `json:"config,omitempty"`

	// TuningConfig overrides the group-level TuningConfig for this specific NodePool when non-nil.
	// +optional
	// +nullable
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=64
	TuningConfig *[]corev1.LocalObjectReference `json:"tuningConfig,omitempty"`
}
```

Add to `HostedClusterUpgradeSpec`:
```go
	// NodePoolConfigs defines optional per-NodePool config/tuningConfig overrides
	// when pools within the same schedule group require distinct configurations.
	// +optional
	// +nullable
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=128
	NodePoolConfigs []NodePoolConfigSpec `json:"nodePoolConfigs,omitempty"`
```

**Resolution Precedence (`ResolveNodePoolDesiredConfig` helper in `api/v1alpha1/helpers.go`)**:
- For a `NodePool` in group $G$:
  - `desiredConfig`: if a matching `spec.nodePoolConfigs[name]` has `Config != nil`, use it; else use `groupSpec[G].Config` (`nil` if group $G$ was implicitly appended `"default"` or had `Config == nil`).
  - `desiredTuningConfig`: if a matching `spec.nodePoolConfigs[name]` has `TuningConfig != nil`, use it; else use `groupSpec[G].TuningConfig`.

### 3.2 Status Additions (`hostedclusterupgrade_types.go`)

Add to `HostedClusterUpgradeStatus`:
```go
	// CompletedPlanHash records the canonical SHA-256 plan digest certified at PhaseCompleted.
	// A mismatch between the current desired plan digest and CompletedPlanHash re-enters PreflightChecks
	// even when TargetReleaseImage is unchanged (same-version config/IDMS rollout).
	// +optional
	// +kubebuilder:validation:MaxLength=64
	CompletedPlanHash string `json:"completedPlanHash,omitempty"`

	// ProtectedConfigMaps lists ConfigMap names in the HostedCluster namespace on which
	// this coordinator may currently hold an in-use finalizer. Persisted before adding
	// finalizers so cleanup never requires cluster-wide ConfigMap list permissions.
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=256
	ProtectedConfigMaps []string `json:"protectedConfigMaps,omitempty"`
```

Add to `NodePoolUpgradeStatus`:
```go
	// BaselineRolloutConfig records hypershift.openshift.io/nodePoolCurrentRolloutConfig
	// prior to actuating a rollout that must produce a new RolloutHashWithoutVersion
	// (e.g. HostedCluster imageContentSources or NodePool.spec.config MachineConfig changes).
	// Cleared when the pool completes.
	// +optional
	// +kubebuilder:validation:MaxLength=64
	BaselineRolloutConfig string `json:"baselineRolloutConfig,omitempty"`

	// ConfigRollout tracks whether this pool is actively rolling out a configuration change
	// so node progress telemetry uses config-hash counts rather than OCP version counts alone.
	// +optional
	ConfigRollout bool `json:"configRollout,omitempty"`
```

Run `make manifests generate` after editing `api/v1alpha1/` to regenerate CRDs and `zz_generated.deepcopy.go`.

---

## 4. Validation Rules (Webhook & Controller Safety Gates)

Both admission (`api/v1alpha1/hostedclusterupgrade_webhook.go`) and controller pre-mutation gates (`internal/controller/plan_validation.go`) must enforce the same invariants (since admission may be bypassed or `ConfigMap`s/pools may change after admission).

### 4.1 Pure Local Validation (`ValidateUpgradeSpecFields` in `hostedclusterupgrade_webhook.go`)
1. **`controlPlane.imageContentSources` (when non-nil)**:
   - Reject empty/whitespace `source` or duplicate `source` entries.
   - Reject empty/whitespace entries in `mirrors`.
2. **`nodePoolGroups[].config` / `tuningConfig` and `nodePoolConfigs[]`**:
   - Reject duplicate `nodePoolConfigs[].name`.
   - Reject empty `LocalObjectReference.Name` or duplicate `ConfigMap` names within the same `config` list or within the same `tuningConfig` list.

### 4.2 Cluster-Aware Validation (`validateUpgradeSpec` & `validateUpgradePlan`)
1. **Webhook `ValidateUpdate` fix (`hostedclusterupgrade_webhook.go:68-82`)**:
   - Currently, `ValidateUpdate` only calls `v.validateUpgradeSpec` when `TargetReleaseImage` or `IntermediateReleaseImage` changes. Update `ValidateUpdate` to **always** validate config/pool references when `controlPlane.imageContentSources`, `nodePoolGroups`, or `nodePoolConfigs` change (and keep `validateUpgradePath` gated on release changes or run against current HC state with `samePayload` allowed when `IntermediateReleaseImage == ""`).
   - Reject non-empty `spec.intermediateReleaseImage` on same-version (`samePayload`) config rollouts (already enforced by `ValidateUpgradePath`; add explicit test).
2. **`nodePoolConfigs[].name` membership check**:
   - Every `name` in `spec.nodePoolConfigs` must match an existing `NodePool` in `hcu.Namespace` with `spec.clusterName == hcu.Name`. Reject unknown or foreign-cluster `NodePool` names so typos fail closed instead of silently skipping config rollout.
3. **Referenced `ConfigMap` Verification (`internal/controller/config_validation.go`, shared or mirrored in `api/v1alpha1`)**:
   For every `ConfigMap` referenced in desired `config` or `tuningConfig`:
   - Fetch `&corev1.ConfigMap{}` in `hcu.Namespace` via uncached reader.
   - Must exist (`NotFound` $\rightarrow$ reject/block).
   - Must have `cm.DeletionTimestamp.IsZero()` (`!IsZero()` $\rightarrow$ reject targeting a terminating `ConfigMap`).
   - Must set `cm.Immutable != nil && *cm.Immutable == true` (prevents out-of-band `.data` mutations from triggering uncoordinated HyperShift rollouts behind HUC's back).
   - **Payload key & GVK validation**:
     - If referenced in `config`: `cm.Data["config"]` must be non-empty multi-doc YAML where every non-empty YAML document decodes to a supported `apiVersion`/`kind`:
       - `machineconfiguration.openshift.io/v1`: `MachineConfig`, `KubeletConfig`, `ContainerRuntimeConfig`
       - `config.openshift.io/v1`: `ImageDigestMirrorSet`, `ClusterImagePolicy`
       - `config.openshift.io/v1alpha1`: `ClusterImagePolicy`
       - `operator.openshift.io/v1alpha1`: `ImageContentSourcePolicy`
       (Explicitly reject `ImageTagMirrorSet` with a clear message stating HyperShift `NodePool.spec.config` does not support `ImageTagMirrorSet`).
     - If referenced in `tuningConfig`: `cm.Data["tuning"]` must be non-empty multi-doc YAML where every non-empty document decodes to `tuned.openshift.io/v1` `Tuned` or `performance.openshift.io/v1` / `v2` `PerformanceProfile`.

---

## 5. Cache Routing, RBAC & In-Use `ConfigMap` Finalizer Lifecycle

### 5.1 Zero-Informer Cache Routing (`cmd/main.go`) & RBAC (`config/rbac/role.yaml`)
1. **`cmd/main.go:102`**: Configure `DisableFor` on the manager client so typed `&corev1.ConfigMap{}` `Get`/`Update`/`Patch` calls in both the webhook and reconciler go directly to the API server without starting a cluster-wide `ConfigMap` informer:
   ```go
   Client: client.Options{
       Cache: &client.CacheOptions{
           Unstructured: true,
           DisableFor:   []client.Object{&corev1.ConfigMap{}},
       },
   },
   ```
   *(Never access `ConfigMap`s as `*unstructured.Unstructured` through `r.Client`; always use typed `&corev1.ConfigMap{}` or `r.APIReader`.)*
2. **RBAC (`hostedclusterupgrade_controller.go:237`)**:
   - Change `//+kubebuilder:rbac:groups="",resources=configmaps,verbs=get` to:
     `//+kubebuilder:rbac:groups="",resources=configmaps,verbs=get;update;patch`
   - Do **not** add `list`, `watch`, `create`, or `delete` on `configmaps`.
   - Extend `internal/controller/rbac_config_test.go` to assert that `configmaps` in `config/rbac/role.yaml` has **only** `get`, `update`, `patch`.

### 5.2 Deterministic Per-HCU Finalizer Design (`internal/controller/config_protection.go`)
Multiple `HostedCluster`s live in the same namespace (e.g. `clusters`) and may share an immutable `ConfigMap` (e.g. `clusters/corp-chrony-v1`). A single global finalizer string would allow `cluster-a` to strip protection while `cluster-b` still needs the `ConfigMap`.

- **Finalizer key format:**
  ```go
  func configInUseFinalizer(namespace, name string) string {
      sum := sha256.Sum256([]byte(namespace + "/" + name))
      return fmt.Sprintf("upgrade.huc.0xshift.dev/in-use-%x", sum[:8]) // 47 chars (< 63 limit)
  }
  ```
  - Keying on `namespace/name` (rather than `UID`) is both multi-cluster-isolated and deterministic across `HostedClusterUpgrade` deletion/recreation.
- **Which `ConfigMap`s must be protected (`activeProtectedSet`)**:
  - `specSet`: all `ConfigMap` names referenced anywhere in `hcu.Spec.NodePoolGroups` and `hcu.Spec.NodePoolConfigs`.
  - `liveSet`: for every `NodePool` of `hcu.Name` where HUC manages `config` or `tuningConfig` (or holds an active lock/rollout), all `ConfigMap` names currently in `np.spec.config[]` and `np.spec.tuningConfig[]`.
  - `desiredProtected = union(specSet, liveSet)`.
- **Crash-Safe Two-Step Attach Protocol**:
  1. If `desiredProtected` contains any name not yet in `hcu.Status.ProtectedConfigMaps`:
     - Append and sort `hcu.Status.ProtectedConfigMaps = sortedUnion(hcu.Status.ProtectedConfigMaps, desiredProtected)` and persist via `r.persistUpgradeStatus(ctx, hcu)` **before** patching any `ConfigMap` finalizer. (Ensures `HCU` deletion can always discover and release every finalizer without `configmaps: list`).
  2. For each `cmName` in `desiredProtected`:
     - `GET` `&corev1.ConfigMap{Namespace: hcu.Namespace, Name: cmName}`.
     - If `cm.DeletionTimestamp.IsZero()` and `!controllerutil.ContainsFinalizer(cm, fin)`: add `fin` and `Patch` with optimistic concurrency (`client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})` inside `retry.RetryOnConflict`).
     - *(Note: Kubernetes API server forbids adding new finalizers to an object that already has `deletionTimestamp != nil`. Attaching the finalizer when `HCU` adopts/validates `cm-v1` happens **before** Day-2 PR merge sets `deletionTimestamp` on `cm-v1`.)*
- **Safe Release Protocol (Outgoing `ConfigMap`s)**:
  - Candidate release set: `candidates = hcu.Status.ProtectedConfigMaps \ desiredProtected`.
  - **Safety gate before removing `fin` from `cmName`:** Not only must `cmName` be absent from `desiredProtected` (meaning no `NodePool` of `hcu.Name` still lists `cmName` in `np.spec.config`/`tuningConfig`), **every `NodePool` of `hcu.Name` must also be positively converged (`assessments[np.Name].complete == true`)**—or at minimum no `NodePool` has an incomplete rollout—so HyperShift has already generated the replacement `token`/`user-data` Secrets and stopped reading `cmName`.
  - Once safe: `GET` `cmName`; if `IsNotFound`, remove `cmName` from `hcu.Status.ProtectedConfigMaps`; else remove `fin` via optimistic-concurrency `Patch`, then remove `cmName` from `hcu.Status.ProtectedConfigMaps`.
- **Pause & Deletion Rules**:
  - When `HostedClusterUpgrade` is paused (`spec.pausedUntil` active): **do not add or remove `ConfigMap` finalizers** (strict observe-only mode; existing finalizers stay intact so paused mid-rollout upgrades remain protected against ArgoCD pruning).
  - When `!hcu.DeletionTimestamp.IsZero()` (`hostedclusterupgrade_controller.go:273-299`):
    - Before removing `workerLocksFinalizer` (`upgrade.huc.0xshift.dev/worker-locks`) from `hcu`, iterate over `union(hcu.Status.ProtectedConfigMaps, specSet, allClusterNodePoolConfigRefs)` and remove `configInUseFinalizer(hcu.Namespace, hcu.Name)` from each existing `ConfigMap` (ignoring `IsNotFound`). Only remove `workerLocksFinalizer` after all `NodePool` locks are restored **and** all `ConfigMap` finalizers owned by `hcu` are removed.
    - Update the ArgoCD Lua `deletionMessage` in `docs/gitops.md` (and `argocd_health_test.go` / samples if asserted) if helpful, keeping the single `upgrade.huc.0xshift.dev/worker-locks` finalizer on `HostedClusterUpgrade` for backward compatibility with existing terminating resources.

---

## 6. State Machine, Bootstrapping & Control-Plane IDMS Flow

### 6.1 Canonical Plan Digest & `PhaseCompleted` Re-Entry
Define `computePlanHash(hcu, resolvedCMDigests)` in `internal/controller/`:
- Canonical JSON / SHA-256 over:
  1. `hcu.Spec.TargetReleaseImage`
  2. `hcu.Spec.IntermediateReleaseImage`
  3. Canonicalized `hcu.Spec.ControlPlane.ImageContentSources` (`nil` vs `[]` distinguished; `mirrors` sorted if HyperShift treats `mirrors` as set/ordered—preserve exact slice order for `source` and `mirrors` to match `HostedCluster` spec equality)
  4. Per-group (`nodePoolGroups[]`) and per-pool (`nodePoolConfigs[]`) `Config` and `TuningConfig` `LocalObjectReference` lists, **including each referenced `ConfigMap`'s `UID` + `sha256(data)`** (so even if an immutable `ConfigMap` is deleted and recreated with the same name, `computePlanHash` detects the change).
- **Re-entry check (`hostedclusterupgrade_controller.go:475-491`)**:
  - When `hcu.Status.Phase == PhaseCompleted`:
    - Re-enter (`reset status` preserving `GuestAccess` and foreign conditions, setting `InitialVersion` to current active version) if:
      - `completedImage != hcu.Spec.TargetReleaseImage`, **OR**
      - `hcu.Status.CompletedPlanHash != "" && hcu.Status.CompletedPlanHash != currentPlanHash`, **OR**
      - `hcu.Status.CompletedPlanHash == ""` (legacy `Completed` CR upgraded to new HUC binary) **and** live `HostedCluster`/`NodePool` managed config fields do not match `hcu.Spec`.
    - When `hcu.Status.CompletedPlanHash == ""` on a legacy `Completed` CR and no config fields are set (`nil`), back-fill `hcu.Status.CompletedPlanHash = currentPlanHash` in place without resetting `Completed`.
- **Mid-flight plan edits (`PhaseUpgradingNodePools`, lines 471–474)**:
  - Reset `PhaseUpgradingNodePools` $\rightarrow$ `PhasePreflightChecks` not only when `ControlPlaneStatus.TargetReleaseImage != Spec.TargetReleaseImage`, but **also** when `hcConfigNeedsChange(uHC, hcu.Spec.ControlPlane.ImageContentSources)` becomes `true` (a cluster-wide IDMS change added mid-flight must lock workers and update `HostedCluster` before releasing more pools).

### 6.2 Day-1 Cluster Bootstrapping & `PhaseInstalling` Fix
1. **Day-1 `PhaseInstalling` behavior**:
   - While `isInstalling == true` (`!hasCompletedVersionHistory(uHC)` or initial setup incomplete), HUC stays in `Phase: Installing` and **must not** acquire worker locks or mutate `HostedCluster` / `NodePool` specs (though `ConfigMap` in-use finalizers *may* be attached once `ConfigMap`s exist, or deferred until `PreflightChecks`—deferring finalizer writes until `PreflightChecks` keeps `Installing` 100% mutation-free on cluster objects, or attaching in `PreflightChecks` right as install finishes).
2. **Fix `PhaseInstalling` exit (`hostedclusterupgrade_controller.go:614-617`)**:
   - Change `if !isInstalling` transition from `PhasePendingSchedule` to **`PhasePreflightChecks`**:
     ```go
     if !isInstalling {
         hcu.Status.Phase = upgradev1alpha1.PhasePreflightChecks
         hcu.Status.Message = "HostedCluster installation complete. Running preflight checks."
     }
     ```
   - Why: On Day-1 bootstrap (`samePayload(requested, TargetReleaseImage)` and `!hcConfigNeedsChange(uHC, hcu)`), `PhasePreflightChecks` verifies `verifyControlPlane`, CPO `ignition-config-image-content-sources` (if managed), and `guestGate(WorkerEntry)`, then jumps **directly to `PhaseUpgradingNodePools`** without waiting on a stale `controlPlane.startAt` or locking already-converged `NodePool`s. In `reconcileNodePools`, every pool already matches `targetReleaseImage` + `config` + `tuningConfig`, `assessments[np.name].complete` is `true` (line 1453 skips `acquireWorkerLock`), `FinalUpgradeVerification` passes, `CompletedPlanHash` is recorded, and HUC transitions to `Phase: Completed` with **zero spec mutations and zero node restarts**.

### 6.3 Cluster-Wide `imageContentSources` Control-Plane Flow
Define helper `hcImageContentSourcesMatch(uHC *unstructured.Unstructured, desired *[]upgradev1alpha1.ImageContentSource) (bool, error)`:
- Returns `(true, nil)` immediately when `desired == nil` (unmanaged).
- Otherwise compares `uHC.spec.imageContentSources` against `*desired` (treating missing/empty slice on `uHC` as equal to `&[]ImageContentSource{}`).

When `!hcImageContentSourcesMatch` (either alone with `samePayload` release, or combined with a release upgrade):
1. **`PhasePreflightChecks`**:
   - Do **not** take the `samePayload` fast path at line 541 while `!hcImageContentSourcesMatch` or `!cpoIDMSConfigMaterialized`!
   - Run `validateControlPlaneWorkerSkew`, `verifyControlPlane(baseline)`, `WorkerPrerequisite(hcu)`, `guestGate(SourceBaseline)`, and **`lockClusterNodePools(ctx, hcu, uHC)`** (acquiring `pausedUntil: "true"` + recording both `worker-lock-quiescent-config` (`nodePoolCurrentConfigVersion`) and `worker-lock-quiescent-rollout-config` (`nodePoolCurrentRolloutConfig`) on every `NodePool`).
   - Transition to `PhasePendingSchedule`.
2. **`PhasePendingSchedule`**:
   - Evaluate `spec.controlPlane.startAt` (identical to release upgrades; update status message to mention control plane configuration/release rollout).
3. **`PhaseUpgradingControlPlane`**:
   - Re-verify `lockClusterNodePools`, `WorkerPrerequisite`, and `guestGate(BeforeControlPlaneRequest)`.
   - Apply `nextReleaseImage` (if changing) **and** `spec.imageContentSources` (if `nextReleaseImage == hcu.Spec.TargetReleaseImage`! **Important EUS rule:** during an **intermediate** EUS hop where `nextReleaseImage == IntermediateReleaseImage`, keep `imageContentSources` unchanged until the final `Target` hop—unless `imageContentSources` is needed for the intermediate release pull! Wait: in disconnected EUS upgrades, the mirror rules in `imageContentSources` are often needed by the control plane to pull the intermediate payload itself! Applying `imageContentSources` on the first `HostedCluster` mutation while all workers are locked is completely safe because workers stay locked across both EUS hops anyway!).
   - Persist `ControlPlaneStatus.StartTime` if `previousImage != nextReleaseImage` **or** `!previouslyMatchedIDMS`.
   - Transition to `PhaseVerifyingControlPlane`.
4. **`PhaseVerifyingControlPlane` (Closing the CPO Materialization Race)**:
   - Extend `verifyControlPlane` (in `controlplane_safety.go`) when `hcu.Spec.ControlPlane.ImageContentSources != nil`:
     1. Require `uHC.status.observedGeneration >= uHC.GetGeneration()` (where `status.conditions` report observedGeneration) and `HostedControlPlane` `metadata.generation` observed (`ValidHostedControlPlaneConfiguration=True` at current generation).
     2. **Verify CPO Core-Ignition `ConfigMap` (`verifyCPOImageContentSourcesConfigMap`)**:
        - Read `&corev1.ConfigMap{Namespace: WorkerControlPlaneNamespace(hcu.Namespace, hcu.Name), Name: "ignition-config-image-content-sources"}` via `r.APIReader`.
        - If `len(*desired) == 0`: require `apierrors.IsNotFound(err)` (wait if still present).
        - If `len(*desired) > 0`: require `err == nil`, label `hypershift.openshift.io/core-ignition-config == "true"`, decode `cm.Data["config"]` as `configv1.ImageDigestMirrorSet`, and verify its `spec.imageDigestMirrors` matches `*desired`!
     3. Verify all `ControlPlaneComponent`s report `Available=True` and `RolloutComplete=True`.
     4. Verify `guestGate(WorkerEntry)` (or `IntermediateVerification` on intermediate hop).
   - Only after all four checks pass does HUC transition to `PhaseUpgradingNodePools`.

---

## 7. Staggered NodePool Config Actuation & Worker Assessment

### 7.1 `reconcileNodePools` Actuation (`internal/controller/hostedclusterupgrade_controller.go`)
For each `NodePool` in group order:
1. Resolve `(desiredConfig, desiredTuningConfig)` via `ResolveNodePoolDesiredConfig(hcu.Spec, grpName, np.name)`.
2. Check whether `npConfigMatches(np.object, desiredConfig, desiredTuningConfig)` is true.
3. Determine if a **cluster-wide HC config rollout is pending** on this pool:
   - When `np.ownedLock` holds `worker-lock-quiescent-rollout-config` (`lockedRolloutCfg`) and HyperShift has already set `UpdatingConfig=True` on the paused pool (because CPO updated `ignition-config-image-content-sources`), `pendingHCConfigRollout = true`.
4. **Actuation step (when group active, `startAt` open, concurrency available, and `guestGate(WorkerGuard)` passes)**:
   - Determine whether actuation mutates rollout-hash-producing config (`configSpecDiffers` on `spec.config`, or `pendingHCConfigRollout`):
     - If `configSpecDiffers` (where new `spec.config` differs from live `spec.config`) or `pendingHCConfigRollout`: record `baselineRolloutConfig = np.Annotations["hypershift.openshift.io/nodePoolCurrentRolloutConfig"]` (falling back to `np.Annotations[workerLockRolloutConfig]`) and set `ConfigRollout = true` on `hcuStatuses[idx]`.
     - If only `tuningConfig` changed (which may be a sysctl-only `Tuned` that does **not** alter `RolloutHashWithoutVersion()`): set `ConfigRollout = true` for status visibility, **do not** set `BaselineRolloutConfig` (rely on `np.Generation` bump + `ValidTuningConfig=True` + `UpdatingConfig=False` + `performance.operator.openshift.io/*` checks at the new `observedGeneration`).
   - Mutate `np.object` in memory:
     - Set `spec.release.image = targetReleaseImage`.
     - If `desiredConfig != nil`: set `spec.config` (or `RemoveNestedField` when `len(*desiredConfig) == 0`).
     - If `desiredTuningConfig != nil`: set `spec.tuningConfig` (or `RemoveNestedField` when `len(*desiredTuningConfig) == 0`).
     - Call `restoreNodePoolLock(&np.object, hcu)`.
   - Persist in a **single** `r.Update(ctx, &np.object)` call (atomic spec + unpause write with `resourceVersion` optimistic concurrency).

### 7.2 Zero-Trust Worker Assessment (`internal/controller/worker_assessment.go`)

Refactor `assessWorker` signature to accept a structured `workerExpectation`:
```go
type workerExpectation struct {
	ReleaseImage          string
	Config                *[]corev1.LocalObjectReference
	TuningConfig          *[]corev1.LocalObjectReference
	BaselineRolloutConfig string // non-empty when RolloutHashWithoutVersion MUST advance from baseline
	ConfigRollout         bool   // true when rolling out config/IDMS on same or new version
}
```

Required checks inside `assessWorker`:

1. **Spec Match**:
   - `np.spec.release.image == exp.ReleaseImage` and `np.status.version == targetVer`.
   - If `exp.Config != nil`: live `np.spec.config` slice equals `*exp.Config`.
   - If `exp.TuningConfig != nil`: live `np.spec.tuningConfig` slice equals `*exp.TuningConfig`.
2. **Validation & Failure Conditions (Fast Blocker Surfacing)**:
   - Check `ValidMachineConfig`: if `Status == "False"` at `observedGeneration >= np.GetGeneration()`, return incomplete with `reason = "Invalid NodePool config: " + message`. Require `workerCondition(np, "ValidMachineConfig", "True", np.GetGeneration())` whenever `len(liveConfig) > 0 || exp.Config != nil`.
   - Check `ValidTuningConfig`: if `Status == "False"` at `observedGeneration >= np.GetGeneration()`, return incomplete with `reason = "Invalid NodePool tuningConfig: " + message`. Require `workerCondition(np, "ValidTuningConfig", "True", np.GetGeneration())` whenever `len(liveTuningConfig) > 0`.
   - Check `InPlace` MCD failure: if `strategy == "InPlace"` and `msg := backing.GetAnnotations()["hypershift.openshift.io/nodePoolUpgradeInProgressFalse"]; msg != ""`, return incomplete with `reason = "InPlace node config/upgrade degraded: " + msg`. Also surface `UpdatingConfig` / `UpdatingVersion` condition message when `Reason == "InplaceUpgradeFailed"`.
   - Check NTO `PerformanceProfile` conditions (`performance.operator.openshift.io/Progressing`, `performance.operator.openshift.io/Degraded`): if `Degraded == "True"`, return incomplete with its message; if `Progressing == "True"`, return incomplete (`Waiting for Node Tuning PerformanceProfile convergence`).
   - **Important:** Do **not** require `ValidGeneratedPayload=True` inside `assessWorkerQuiescence` while `pausedUntil == "true"` (upstream HyperShift sets `ValidGeneratedPayload=False (NotFound)` on paused pools with held pending config until unpaused). On unpaused pools, `ValidGeneratedPayload=False` with `Reason == "InvalidConfig"` can be surfaced as a descriptive reason while `UpdatingConfig=True`.
3. **Fresh Readiness & Updating Conditions**:
   - Require `Ready=True`, `UpdatingVersion=False`, `UpdatingConfig=False` at `observedGeneration >= np.GetGeneration()`.
   - Require no `Updating*` condition (`UpdatingPlatformMachineTemplate`, etc.) has `status == "True"`.
4. **Config Hash & Rollout Tracking Proof**:
   - `hash := np.GetAnnotations()["hypershift.openshift.io/nodePoolCurrentConfigVersion"]` must be non-empty.
   - `backing.spec.template.spec.bootstrap.dataSecretName` must equal `"user-data-" + np.GetName() + "-" + hash`.
   - If `targetRollout := backing.GetAnnotations()["hypershift.openshift.io/nodePoolTargetRolloutConfig"]; targetRollout != ""`:
     - Require `np.GetAnnotations()["hypershift.openshift.io/nodePoolCurrentRolloutConfig"]` non-empty.
     - Require `np.GetAnnotations()["hypershift.openshift.io/nodePoolInProgressRolloutConfig"] == ""` (HyperShift deletes `nodePoolInProgressRolloutConfig` only upon verified `MachineDeploymentComplete` / `machineSetInPlaceRolloutIsComplete`, `capi.go:828,1272`).
   - If `exp.BaselineRolloutConfig != ""`:
     - Require `np.GetAnnotations()["hypershift.openshift.io/nodePoolCurrentRolloutConfig"] != exp.BaselineRolloutConfig` (closes the window right after unpausing an IDMS-locked pool before `NodePoolReconciler` observes the unpause).
5. **CAPI v1.14+ `Replace` Completion Proof (Replacing `v1beta2.upToDateReplicas`)**:
   - In `worker_assessment.go:242-253`, **remove** `"upToDateReplicas"` from the `status.v1beta2` check on `Replace` `MachineDeployment`s.
   - Instead, list `MachineSet`s in `WorkerControlPlaneNamespace(np.GetNamespace(), clusterName)` matching label `cluster.x-k8s.io/deployment-name == backing.GetName()` (or filter cached `uMS` list in the HCP namespace by `metadata.labels["cluster.x-k8s.io/deployment-name"] == backing.GetName()`):
     - Read `currentRev := backing.GetAnnotations()["deployment.cluster.x-k8s.io/revision"]`.
     - If `currentRev != ""` (standard CAPI `MachineDeployment`; keep backward-compatible fallback for minimal unit-test fixtures only if zero child `MachineSet`s exist and `currentRev == ""`, **or** update `readyWorkerFixture` in tests to include the matching `MachineSet`—**preferred: update `readyWorkerFixture` so tests exercise the exact CAPI `MachineSet` invariant!**):
       - Every `MachineSet` with `revision != currentRev` must have `status.replicas == 0` (omitted or `0`).
       - If `desired > 0`: a `MachineSet` with `revision == currentRev` must exist and report `observedGeneration >= generation`, `replicas == desired`, `readyReplicas == desired`, and `availableReplicas == desired`.
6. **Config-Aware `Nodes.Updated` & `Nodes.Ready` Counts**:
   - During a config rollout (`exp.ConfigRollout == true` or `UpdatingConfig == True`):
     - **`Replace`**: `updated` = `status.replicas` (or `readyReplicas`) of the `MachineSet` at `currentRev` when its `spec.template.spec.bootstrap.dataSecretName` differs from old `MachineSet`s (or `0` before the new `MachineSet` is created, and `desired` once converged); `ready` = `availableReplicas` of the `currentRev` `MachineSet`.
     - **`InPlace`**: While `backing.Annotations[workerTargetConfig] != backing.Annotations[workerCurrentConfig]`, parse `Upgraded: (\d+)` from `backing.Annotations["hypershift.openshift.io/nodePoolUpgradeInProgressTrue"]` (clamped to `[0, desired]`) for `a.updated` and `a.ready`; when `target == current`, `a.updated = a.ready = desired`.

### 7.3 Quiescence & Lock Annotations (`assessWorkerQuiescence`, `acquireWorkerLock`)
- Add `const workerLockRolloutConfig = "upgrade.huc.0xshift.dev/worker-lock-quiescent-rollout-config"`.
- In `acquireWorkerLock`: when `a.complete` is true, also record `annotations[workerLockRolloutConfig] = np.GetAnnotations()["hypershift.openshift.io/nodePoolCurrentRolloutConfig"]`, and delete `workerLockRolloutConfig` in `restoreNodePoolLock`.
- In `assessWorkerQuiescence`: keep existing `workerLockConfig` check (`snapshot == np.GetAnnotations()[workerCurrentConfig]` $\rightarrow$ mask held `UpdatingConfig=True` to `"False"`), and also clear any `exp.Config` / `exp.TuningConfig` target mismatch expectation (quiescence checks whether the pool is idle on its **current** live spec, not whether it already has HUC's future desired spec).

---

## 8. Exhaustive Edge-Case Catalog & Verification Matrix

Every edge case below **must** have explicit automated test coverage (unit and/or `envtest`) before the feature is considered complete.

| # | Edge Case | Failure Mode Without Guard | Required Guard | Verification Test |
| :--- | :--- | :--- | :--- | :--- |
| **EC-1** | **Day-1 GitOps Cluster Bootstrap** (`HC` + `NPs` + immutable `CMs` + `HCU` created together while `HC` has empty `status.version.history`) | HUC locks `NodePool`s mid-install, mutates `HC`, or stalls in `PendingSchedule` after install finishes. | Stay in `Phase: Installing` with zero `HC`/`NP` mutations; transition `Installing` $\rightarrow$ `PreflightChecks`; adopt matching release + `imageContentSources` + `config`/`tuningConfig` straight into `Completed` with zero worker locks and zero node rollouts. | `TestDay1BootstrapWithConfigsAndIDMS` (`envtest` + flow harness): assert `f.c.writes` makes 0 `HC`/`NP` spec writes from `Installing` $\rightarrow$ `Completed`. |
| **EC-2** | **Kustomize Hash Rotation + ArgoCD `prune: true` Mid-Rollout** (`cm-v1` $\rightarrow$ `cm-v2` merged Day 0; ArgoCD calls `DELETE cm-v1` immediately while Group 2 waits until Day 2) | `cm-v1` is deleted from etcd; HyperShift `getUserConfigs` fails on Group 2 (`ValidMachineConfig=False`); autoscaler/token refresh breaks. | HUC attaches `upgrade.huc.0xshift.dev/in-use-<hex16>` to `cm-v1` & `cm-v2` before/during adoption; `DELETE cm-v1` sets `deletionTimestamp` but etcd retains `cm-v1`; HyperShift keeps reading `cm-v1`; HUC removes finalizer only after Group 2 completes rollout to `cm-v2`, allowing `cm-v1` GC. | `TestConfigMapInUseFinalizerSurvivesEarlyDelete` (`envtest`, real API server GC/deletionTimestamp): call `k8sClient.Delete(cmV1)` during Group 1 rollout; verify `cmV1` persists until Group 2 finishes, then disappears (`IsNotFound`). |
| **EC-3** | **Shared `ConfigMap` Across Two `HostedCluster`s in `clusters` Namespace** (`cluster-a` and `cluster-b` both use `shared-mc-v1`; `cluster-a` finishes `shared-mc-v2` while `cluster-b` is still scheduled/paused on `shared-mc-v1`) | `cluster-a` removes a shared finalizer string, deleting `shared-mc-v1` underneath `cluster-b`. | Per-HCU finalizer `upgrade.huc.0xshift.dev/in-use-<sha256(ns/name)[:16]>`. `cluster-a` removes only its own finalizer; `cluster-b`'s finalizer keeps `shared-mc-v1` alive until `cluster-b` also completes. | `TestSharedConfigMapAcrossTwoClusters` (`envtest`): delete `shared-mc-v1`, complete `cluster-a`, assert `shared-mc-v1` still exists with `cluster-b`'s finalizer, complete `cluster-b`, assert `shared-mc-v1` garbage-collected. |
| **EC-4** | **`HostedClusterUpgrade` Deleted Mid-Config-Rollout** (while holding both `NodePool` worker locks and `ConfigMap` finalizers, including on an outgoing `cm-v1` no longer in `hcu.Spec`) | `cm-v1` is stranded forever in `Terminating` state because `hcu.Spec` only lists `cm-v2` and HUC lacks `configmaps: list`. | `hcu.Status.ProtectedConfigMaps` persisted before attaching finalizers; HCU deletion handler removes `in-use-<hex16>` from union of `status.protectedConfigMaps` + `hcu.Spec` + live `NodePool` refs before removing `worker-locks`. | `TestDeletionReleasesAllProtectedConfigMaps` (unit + `envtest`): step `v1` $\rightarrow$ `v2` $\rightarrow$ `v3` mid-rollout, delete `cm-v1` and `hcu`, assert `cm-v1` is garbage-collected and `NodePool` original pause restored. |
| **EC-5** | **Mutable or Missing `ConfigMap` Referenced** (`immutable` unset/`false`, missing `data["config"]`/`data["tuning"]`, invalid YAML, or unsupported `ImageTagMirrorSet` GVK) | User edits `.data` in-place later, triggering uncoordinated fleet-wide HyperShift rollouts; or HyperShift stalls on `ValidMachineConfig=False`. | Webhook rejects `CREATE`/`UPDATE` and `validateUpgradePlan` blocks in controller before any mutation (`Phase: Blocked`). | `TestConfigValidationRejectsMutableMissingAndITMS` (webhook + controller unit tests). |
| **EC-6** | **CPO Core-Config Asynchronous Materialization Race on `HostedCluster.spec.imageContentSources`** (`HC` updated, CPO has not yet written `<hc_ns>-<hc_name>/ignition-config-image-content-sources`) | HUC transitions to `UpgradingNodePools`, unpauses Group 1 while `UpdatingConfig` is still `False`, marks Group 1 `Completed` prematurely, unpauses Groups 2..N, and CPO write blasts all groups at once. | `VerifyingControlPlane` blocks until `ignition-config-image-content-sources` exists with matching decoded IDMS mirrors (or `IsNotFound` when clearing mirrors to `[]`), **plus** `BaselineRolloutConfig` requires `nodePoolCurrentRolloutConfig` to advance on unpaused pools. | `TestIDMSRolloutWaitsForCPOCoreConfigMapMaterialization` & `TestIDMSClearingWaitsForCPOCoreConfigMapDeletion` (unit/flow tests). |
| **EC-7** | **Paused `NodePool` Condition Flips While Holding Cluster-Wide IDMS Change** (Groups 2..N are locked with `pausedUntil: "true"`; HyperShift sets `UpdatingConfig=True`, `ValidGeneratedPayload=False`, `ReachedIgnitionEndpoint=False`) | `reconcileNodePools` misclassifies Groups 2..N as `externalWork` (`Blocked: Externally started rollout`) instead of `WaitingForGroup` / `Scheduled`. | `assessWorkerQuiescence` masks held `UpdatingConfig=True` when `workerLockConfig == nodePoolCurrentConfigVersion` and does not require `ValidGeneratedPayload=True` while `pausedUntil == "true"`. | `TestHeldIDMSPendingConfigOnWaitingGroupsDoesNotBlockActiveGroup` (unit test extending `worker_quiescence_test.go`). |
| **EC-8** | **Sysctl-Only `Tuned` Update vs `PerformanceProfile` Boot Update (`tuningConfig`)** (`tuned-v1` $\rightarrow$ `tuned-v2` changes only sysctls so `nodePoolCurrentRolloutConfig` never changes; vs `PerformanceProfile` where NTO emits `nto-generated-machine-config` asynchronously) | Requiring `BaselineRolloutConfig` change hangs sysctl-only `Tuned` forever; ignoring `performance.operator.openshift.io/Progressing` completes `PerformanceProfile` before NTO generates the `MachineConfig`. | Do not set `BaselineRolloutConfig` when only `tuningConfig` changes; require `ValidTuningConfig=True` & `UpdatingConfig=False` at `observedGeneration >= np.Generation` and block while `performance.operator.openshift.io/Progressing == "True"` or `Degraded == "True"`. | `TestTuningConfigSysctlOnlyCompletesWithoutHashChange` & `TestTuningConfigPerformanceProfileWaitsForNTOProgressing` (unit tests). |
| **EC-9** | **CAPI v1.14+ `Replace` Pool Reporting `status.v1beta2.upToDateReplicas == 0`** | `Replace` pool stalls forever at 99% despite new `MachineSet` being 100% `Available` and old `MachineSet` scaled to `0`. | Remove `v1beta2.upToDateReplicas` requirement; verify `MachineDeploymentComplete` via child `MachineSet` revisions (`currentRevision` `availableReplicas == desired`, old revisions `replicas == 0`). | `TestReplaceAssessmentSucceedsWithZeroV1Beta2UpToDateReplicas` & `TestReplaceAssessmentBlocksWhileOldMachineSetHasReplicas` (unit tests in `worker_assessment_test.go`). |
| **EC-10** | **Same-Version Config Rollout Node Progress (`Nodes.Updated` & `hypershift_upgrade_nodepool_rollout_ratio`)** (`4.20.3` $\rightarrow$ `4.20.3` with new `KubeletConfig`) | `GetNodePoolNodeCounts` sees all old nodes on `4.20.3` and reports `Nodes-Updated: 6/6` (`rollout_ratio = 1.0`) while `0/6` nodes have the new `KubeletConfig`. | When `ConfigRollout == true`, derive `updated`/`ready` from `currentRevision` `MachineSet` (for `Replace`) and `nodePoolUpgradeInProgressTrue` `Upgraded: N` annotation (for `InPlace`). | `TestConfigOnlyRolloutNodeCountsAndMetrics` (`Replace` 0$\rightarrow$1$\rightarrow$2$\rightarrow$3 and `InPlace` `Upgraded: 1`$\rightarrow$`2`$\rightarrow$`3` assertions on status & Prometheus gauge). |
| **EC-11** | **`InPlace` MCD Node Degradation** (bad `MachineConfig`/`KubeletConfig` causes MCD `state=Degraded`; HCCO sets `nodePoolUpgradeInProgressFalse` and HyperShift flips `UpdatingConfig=False, Reason=InplaceUpgradeFailed`) | `UpdatingConfig=False` + `Ready=True` looks superficially healthy, or pool sits in `Upgrading` with a generic message instead of surfacing the degraded node & MCD reason. | `assessWorker` checks `nodePoolUpgradeInProgressFalse` and `Reason == InplaceUpgradeFailed`, surfacing exact node + MCD error in `NodePoolStatuses[].Blockers` and `nodeBlockersSummary`. | `TestInPlaceConfigDegradedSurfacesMCDReason` (unit test). |
| **EC-12** | **Combined OCP Release Upgrade + NodeConfig + IDMS Update in One Spec** (including EUS 2-minor path `4.20` $\rightarrow$ `4.21` $\rightarrow$ `4.22` + new `KubeletConfig` + new `imageContentSources`) | Workers reboot twice (once for version, once for config), or workers receive `4.22`-only `KubeletConfig` prematurely during `4.21` intermediate CP hop. | Workers stay locked during `4.21` intermediate and `4.22` target CP hops; `reconcileNodePools` writes `targetReleaseImage` + `config` + `tuningConfig` + unpause in **one** atomic `NodePool` `Update`, executing a single worker rollout per pool. | `TestCombinedEUSReleaseIDMSAndNodeConfigSingleWorkerRollout` (flow test verifying exactly 1 worker actuation write per pool). |
| **EC-13** | **Repeated Same-Version Config Updates (`Completed` $\rightarrow$ `v2` $\rightarrow$ `Completed` $\rightarrow$ `v3`)** | Because `TargetReleaseImage` never changed (`4.21.0` throughout), lines 475–491 leave `Phase: Completed` and ignore `v2` and `v3`. | `CompletedPlanHash` tracks release + IDMS + per-pool config/tuning refs + `ConfigMap` UIDs/data hashes; mismatch cleanly resets `Completed` $\rightarrow$ `PreflightChecks` and updates `ObservedGeneration`. | `TestConsecutiveSameVersionConfigRolloutsAndArgoCDHealth` (flow test + `argocd_health_test.go` Lua evaluation checking `Progressing` $\rightarrow$ `Healthy` across Day-2 generation bumps). |
| **EC-14** | **Heterogeneous Pools in Same Schedule Group** (`infra-a` and `infra-b` share `group: infra` and `startAt`, `infra-a` needs `[common-mc, kubelet-highmem]` while `infra-b` needs `[common-mc]`) | Group-only config would overwrite `infra-a`'s specialized `KubeletConfig` or force splitting coupled pools into separate sequential groups. | `spec.nodePoolConfigs` overrides `config`/`tuningConfig` for `infra-a` while `infra-b` inherits `nodePoolGroups[infra].config`, respecting shared `maxParallelNodePools`. | `TestGroupConfigWithPerNodePoolOverride` (unit test). |
| **EC-15** | **Brownfield Onboarding (`nil` Unmanaged vs `[]` Explicit Clear)** | Setting `config: nil` accidentally wipes existing `NodePool.spec.config` on brownfield clusters; or user has no way to remove the last `ConfigMap` / `imageContentSources`. | `nil` pointer leaves live `spec.config`/`tuningConfig`/`imageContentSources` untouched; explicit empty slice `config: []` / `imageContentSources: []` removes the field on schedule. | `TestUnmanagedNilPreservesExistingConfigAndEmptySliceClears` (unit test). |
| **EC-16** | **Coordinator Pause (`spec.pausedUntil`) & Independent User NodePool Pause** | Coordinator mutates `ConfigMap` finalizers, `HostedCluster.spec.imageContentSources`, or `NodePool.spec.config` while `hcu.Spec.PausedUntil` is active; or overwrites an SRE's manual `NodePool.spec.pausedUntil: "true"`. | Coordinator `Paused` mode performs zero `HC`/`NP`/`ConfigMap` mutations while retaining existing locks/finalizers; resuming restores `PhaseBeforePause` without restarting active pool timers; user-paused `NodePool` blocks its group without overwriting user pause. | `TestPauseResumeDuringConfigRollout` (extending `pause_regression_test.go`). |
| **EC-17** | **Guest Cluster / Virtualization Health Gate During Config Rollout** (`machine-config` CO degraded, or OpenShift Virtualization has `outdatedVirtualMachineInstanceWorkloads > 0` or non-migratable VMI drain block) | HUC rolls out config onto subsequent `NodePool` groups while guest operators are degraded or VMs are stuck draining. | `WorkerEntry`, `WorkerGuard` (before each pool actuation), and `FinalUpgradeVerification` run identically for config rollouts; CAPI Machine drains & HCCO `InPlace` drain logs populate `drains` and `drainDiagnostics`. | `TestGuestAndCNVGatesBlockConfigRollout` (extending `guest_flow_test.go` / `virtualization_flow_test.go`). |
| **EC-18** | **Zero-Informer Cache Boundary Enforcement** | Accidental `r.Client.List` or unstructured `ConfigMap` read triggers a cluster-wide `ConfigMap` informer startup failure in restricted RBAC deployments. | `DisableFor: [&corev1.ConfigMap{}]` in `cmd/main.go`; typed `&corev1.ConfigMap{}` `Get`/`Patch` only; RBAC limited to `get;update;patch`. | `TestConfigMapOperationsNeverListOrWatch` (interceptor test in `cache_routing_test.go` + `rbac_config_test.go` verb check). |

---

## 9. Phased Implementation Sequence

Implementers should land this work in **four self-contained, test-verified slices** (running `make test` after each slice):

### Phase 1: Worker Assessment Hardening & CAPI v1.14+ Parity
- **Files:** `internal/controller/worker_assessment.go`, `internal/controller/hostedclusterupgrade_controller.go`, `internal/controller/worker_assessment_test.go`, `internal/controller/flow_harness_test.go`.
- **Changes:**
  1. Update `readyWorkerFixture` and `flow_harness_test.go` so `Replace` `MachineDeployment` fixtures create/update a matching child `MachineSet` with `deployment.cluster.x-k8s.io/revision` annotation.
  2. Replace `status.v1beta2.upToDateReplicas` in `assessWorker` with `MachineDeploymentComplete`-equivalent child `MachineSet` revision verification.
  3. Add `InPlace` `nodePoolUpgradeInProgressFalse` / `InplaceUpgradeFailed` blocker extraction, `ValidMachineConfig` / `ValidTuningConfig` / `performance.operator.openshift.io/*` condition checks, and `nodePoolTargetRolloutConfig` / `nodePoolInProgressRolloutConfig` verification.
- **Covers:** EC-8 (assessment part), EC-9, EC-11.

### Phase 2: API Schema, Validation Gates & Uncached `ConfigMap` Finalizer Lifecycle
- **Files:** `api/v1alpha1/hostedclusterupgrade_types.go`, `api/v1alpha1/helpers.go`, `api/v1alpha1/hostedclusterupgrade_webhook.go`, `internal/controller/config_validation.go` (new), `internal/controller/config_protection.go` (new), `internal/controller/plan_validation.go`, `cmd/main.go`, `config/rbac/role.yaml`, plus `*_test.go`.
- **Changes:**
  1. Add CRD spec/status fields (`ImageContentSource`, `ControlPlane.ImageContentSources`, `NodePoolGroupSpec.Config`/`TuningConfig`, `NodePoolConfigs`, `CompletedPlanHash`, `ProtectedConfigMaps`, `BaselineRolloutConfig`, `ConfigRollout`) and run `make manifests generate`.
  2. Configure `DisableFor: []client.Object{&corev1.ConfigMap{}}` in `cmd/main.go` and `configmaps` `verbs=get;update;patch` RBAC marker.
  3. Implement webhook + controller `ConfigMap` immutability, payload key/YAML GVK validation, `nodePoolConfigs[].name` membership validation, and `computePlanHash`.
  4. Implement `configInUseFinalizer` attach/release protocol and `HCU` deletion cleanup.
- **Covers:** EC-2, EC-3, EC-4, EC-5, EC-14, EC-15, EC-18.

### Phase 3: Per-NodePool Config & Tuning Rollout Orchestration + Bootstrapping
- **Files:** `internal/controller/hostedclusterupgrade_controller.go`, `internal/controller/worker_assessment.go`, `internal/controller/flow_config_test.go` (new).
- **Changes:**
  1. Wire `CompletedPlanHash` re-entry in `Reconcile` (`PhaseCompleted` $\rightarrow$ `PhasePreflightChecks`) and fix `PhaseInstalling` $\rightarrow$ `PhasePreflightChecks` exit.
  2. Implement per-NodePool `spec.config` / `spec.tuningConfig` resolution, atomic actuation with `restoreNodePoolLock` in `reconcileNodePools`, `BaselineRolloutConfig` tracking, and config-aware `Nodes.Updated` / `hypershift_upgrade_nodepool_rollout_ratio` reporting.
- **Covers:** EC-1, EC-8, EC-10, EC-13, EC-14, EC-15, EC-16, EC-17.

### Phase 4: Cluster-Wide `HostedCluster.spec.imageContentSources` Orchestration & Documentation
- **Files:** `internal/controller/hostedclusterupgrade_controller.go`, `internal/controller/controlplane_safety.go`, `internal/controller/testdata/samples/`, `docs/crd.md`, `docs/gitops.md`, `docs/worker-assessment.md`, `docs/user-guide.md`.
- **Changes:**
  1. Implement `hcImageContentSourcesMatch`, pre-mutation worker locking, `HostedCluster.spec.imageContentSources` update in `PhaseUpgradingControlPlane`, and `verifyCPOImageContentSourcesConfigMap` gate in `PhaseVerifyingControlPlane`.
  2. Add sample manifest(s) in `internal/controller/testdata/samples/` exercising config + IDMS rollout and verify `TestHostedClusterUpgradeSamples` and `TestArgoCDHealthCheckEdgeCases` pass.
  3. Update `docs/crd.md`, `docs/gitops.md` (ArgoCD `ignoreDifferences` for `/spec/config`, `/spec/tuningConfig`, `/spec/imageContentSources`; Kustomize `immutable: true` + `Prune=false` best practices; single-source Day-1/Day-$N$ templating), `docs/worker-assessment.md`, and `docs/user-guide.md`.
- **Covers:** EC-6, EC-7, EC-12, plus full `make test` suite (`envtest`, webhook suite, Grafana JSON validation, ArgoCD Lua sandbox tests).
