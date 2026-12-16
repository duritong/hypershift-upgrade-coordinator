# Future Work: HyperShift `IgnitionPayloadSystem` Adaptation Plan

**Status:** Upstream investigation complete (`openshift/hypershift` @ `99698943e6`, 2026-12-16); **waiting on upstream Phase 5 (`NodePoolReconciler` cutover) before implementing in HUC**.

---

## 1. Executive Summary

Upstream HyperShift is replacing its legacy `Token` / `ignition-server` / CPO core-ignition-ConfigMap pipeline with a split, CRD-driven architecture gated behind `IgnitionPayloadSystem` (landed through **Phase 4a** in PR `#10515` / `2eb1bc7dad`).

- **Impact today (`Default` FeatureSet on OCP 4.20–5.x):** **None.** `IgnitionPayloadSystem` is disabled in `Default`, disabled in all Control Plane Operator (CPO) feature sets, and `hypershift-operator/controllers/nodepool/ignitionconsumer` is not yet called by `NodePoolReconciler` (`ignitionconsumer/doc.go:4`).
- **Impact once Phase 5 lands and `IgnitionPayloadSystem` is enabled:** **Hard-blocks HUC worker completion and IDMS mirror verification** unless HUC implements dual-mode `IgnitionPayload` awareness:
  1. CPO actively **deletes** `<cp-ns>/ignition-config-40-image-content-source` (`2ed8c4b2ac`), which blocks HUC's `verifyCPOImageContentSourcesConfigMap` whenever `spec.controlPlane.imageContentSources` is non-empty.
  2. Node bootstrap Secrets rename from `user-data-<nodePool>-<configHash>` to **`<nodePool>-<rolloutGeneration>`** (`ignitionpayload/controller.go:757,838`), breaking HUC's hardcoded `"user-data-" + np.GetName() + "-"` checks in `internal/controller/worker_assessment.go`.
  3. `IgnitionPayload.status.current.rolloutHash` **includes `releaseVersion`** (`ignitionpayload/hash.go:61-68`), changing the hash-domain assumptions behind HUC's version-independent `baselineRolloutConfig` proof during combined release + mirror upgrades.

This document records the upstream mechanics audited at `99698943e6`, a concrete **Upstream Settlement Checklist** to run once Phase 5 merges, and the exact **Dual-Mode HUC Implementation Plan** so HUC can support `4.20`–`4.23` (`Token` `HashWithoutVersion`), `4.24+` (`Token` `RolloutHashWithoutVersion`), and `IgnitionPayloadSystem` clusters concurrently in a single fleet without operator flags.

---

## 2. Upstream Architecture Audited (`99698943e6`)

### 2.1 Feature Gate State at `99698943e6`

| Component | Source File | Enabled FeatureSets | Runtime Behavior at `99698943e6` |
|---|---|---|---|
| CRD Manifests | `api/hypershift/v1beta1/ignitionpayload_types.go:29`, `featureGate-Hypershift-TechPreviewNoUpgrade.yaml:74` | `TechPreviewNoUpgrade` (disabled in `Default`) | Installs `ignitionpayloads.hypershift.openshift.io` CRD only under `TechPreviewNoUpgrade`. |
| HyperShift Operator (HO) | `hypershift-operator/featuregate/feature.go:83-91,122`, `controllers/nodepool/ignitionconsumer/doc.go:1-5` | `TechPreviewNoUpgrade` (`Alpha: v0.1.84`) | Installs CRD and runs `ignitionpayload` generator controller when enabled; `NodePoolReconciler` does **not** call `ignitionconsumer.Reconcile` yet. |
| Control Plane Operator (CPO) | `control-plane-operator/featuregates/featuregates.go:17-23,37-42`, `hostedcontrolplane_controller.go:335,2645` | **None** (`NewFeature` with zero FeatureSets) | Intentionally disabled in all feature sets until HO takes over ignition serving; propagated later via `HYPERSHIFT_FEATURESET`. |

### 2.2 Split Consumer / Generator / Serving Pipeline

```mermaid
flowchart LR
  HC["HostedCluster\n(release, FIPS, SSH, imageContentSources)"] --> Consumer["HO NodePool ignitionconsumer\n(RolloutsPaused -> Active writePass)"]
  NP["NodePool\n(release, config, tuningConfig)"] --> Consumer
  NTO["NTO MachineConfigs\n(in HCP ns)"] -->|"immutable nto-copy-*\n(CP-only re-renders deferred)"| Consumer
  Consumer -->|"owns"| ProjCM["HCP ConfigMaps\n• core-machineconfig-<np>\n• user-<cm>-<np>\n• nto-copy-<cm>-<16hex>-<np>\n• apiserver-haproxy-<np>"]
  Consumer -->|"authors spec"| IP["IgnitionPayload CR\n<cp-ns>/<np-name>"]
  ProjCM --> Gen["HO IgnitionPayload Controller\n(PayloadStore + ES256 JWT)"]
  IP --> Gen
  Gen -->|"status.current +\nSecret <np-name>-<rolloutGen>"| CAPI["CAPI MachineDeployment / MachineSet\nbootstrap.dataSecretName"]
  Consumer -->|"InPlace compat:\ntoken-<ms>-<configHash>"| HCCO["HCCO InPlaceUpgrader"]
```

1. **CPO Stand-Down (`2ed8c4b2ac`, `control-plane-operator/controllers/hostedcontrolplane/hostedcontrolplane_controller.go:329-341,2640-2717`):**
   - When `IgnitionPayloadSystem` is enabled in CPO, CPO stops reconciling the `ignition-server` and `ignition-server-proxy` `ControlPlaneComponent`s and **deletes** `ignition-config-fips`, `ignition-config-worker-ssh`, and `ignition-config-40-image-content-source` from `<cp-ns>`.
2. **Per-NodePool `IgnitionPayload` CR & Projected `ConfigMap`s (`hypershift-operator/controllers/nodepool/ignitionconsumer/`):**
   - One `IgnitionPayload` CR per `NodePool` in `<cp-ns>`, named `<nodePool.Name>`, annotated `hypershift.openshift.io/nodePool: <np.Namespace>/<np.Name>` (`cr.go:18-20,62-79`).
   - All rollout inputs live in CR-owned `ConfigMap`s in `<cp-ns>` (`projection.go:13-93`, `core.go:13-30`, `nto.go:34-59`):
     - **Core MachineConfigs** (FIPS, worker SSH, and `HostedCluster.spec.imageContentSources` rendered as `config.openshift.io/v1` `ImageDigestMirrorSet`): `netutil.ShortenName("core-machineconfig", np.Name, 253)`.
     - **Copied user `NodePool.spec.config` `ConfigMap`s**: `netutil.ShortenName("user-"+srcName, np.Name, 253)`.
     - **Copied NTO-generated MachineConfigs** (`immutable: true`, content-addressed): `netutil.ShortenName("nto-copy-"+srcName+"-"+sha256_16hex, np.Name, 253)`.
     - **Management-only HAProxy config** (listed in `spec.managementConfigMaps`, never triggers node rollouts): `netutil.ShortenName("apiserver-haproxy", np.Name, 253)`.
   - **Atomic `writePass` bracket (`consumer.go:114-118,221-249`):** Sets `spec.reconciliation: RolloutsPaused`, writes all rollout `ConfigMap`s, then updates `IgnitionPayload` `spec` + NTO annotations + `spec.reconciliation: Active` in one optimistic-locked `Update` so multi-ConfigMap edits produce at most one `rolloutGeneration`.
   - **Superseding un-adopted generations (`7576369843`, `consumer.go:121-127,196-213`):** If inputs change again before machines adopt the previous payload, `ignitionconsumer` overwrites inputs immediately so `rolloutGeneration` can advance by `> 1` before CAPI updates `dataSecretName`.
   - **NTO CP-upgrade deferral (`b447e1c814`, `nto.go:130-173`):** Tracks `hypershift.openshift.io/ignition-nto-adopted-control-plane-release` and `hypershift.openshift.io/ignition-nto-adopted-tuning-input-hash` on `IgnitionPayload`. When *only* the control-plane release changes (NTO re-renders without `tuningConfig` changing), `decideNTOCopies` keeps the existing immutable `nto-copy-*` references (`deferred: true`) and piggybacks the new NTO output onto the pool's own later rollout (`adoptWithRollout`). This eliminates spurious worker `UpdatingConfig` drift during control-plane hops.
3. **Generator & `IgnitionPayloadStatus` (`api/hypershift/v1beta1/ignitionpayload_types.go:58-355`, `controllers/ignitionpayload/`):**
   - **No secrets in CR `spec` or `status`:** Bearer tokens live exclusively inside the node-facing `userData` Secret (never in `IgnitionPayload` or `PayloadStore`).
   - **`status.current` (`PayloadReference`):**
     - `configHash` (`payloadIdentityHash`, `hash.go:45-54`): hashes `RolloutManifests + ManagementManifests + releaseVersion + pullSecretBytes + trustBundleBytes + osImageStream + hcConfigHash + cloudConfigHash`.
     - `rolloutHash` (`rolloutHash`, `hash.go:61-68`): hashes `RolloutManifests + releaseVersion + pullSecretName + trustBundleName + osImageStream + additionalRolloutInputs`. (**Includes `releaseVersion`!**)
     - `rolloutGeneration` (`int64 >= 1`): monotonic counter incremented **only** when `rolloutHash` changes (unchanged across `rolloutHashVersion` formula migrations, HAProxy image refreshes, or pull-secret rotations).
     - `userDataSecret.name`: **`<ignitionPayload.Name>-<rolloutGeneration>`** (i.e. `<nodePool.Name>-<rolloutGeneration>`).
   - **`status.conditions`:**
     - `PayloadGenerated` (`observedGeneration == metadata.generation` once processed): `True` (`Reason: AsExpected`), or `False` with `Paused` (normal mid-`writePass`), `InvalidConfig`, `InputsUnavailable`, `RenderFailed`, or `UserDataUnavailable`.
     - `IgnitionReached`: reset to `False` (`NewGeneration`) on generation advance; patched to `True` (`Served`) by `ignition-payload-server` when fetched.
     - `RetentionLimitExceeded`: `True` (`RetentionCapExceeded`) if unretired generations exceed the retention cap (5) above `spec.retiredRolloutGeneration`.
   - **InPlace HCCO compatibility (`ignitionconsumer/legacy.go:38-83`):** For `UpgradeTypeInPlace`, `ignitionconsumer` writes `token-<machineSetName>-<status.current.configHash>` in `<cp-ns>` with `Data["payload"]` and `Data["release-version"]`, keeping HCCO's `InPlaceUpgrader` (`nodePoolTargetConfigVersion` / `nodePoolCurrentConfigVersion` / `nodePoolUpgradeInProgressTrue`) unmodified.

---

## 3. Exact Current HUC Assumptions That Break Under `IgnitionPayloadSystem`

| HUC File & Symbol | Current Assumption | Why It Breaks Under `IgnitionPayloadSystem` |
|---|---|---|
| `internal/controller/controlplane_safety.go` — `verifyCPOImageContentSourcesConfigMap` | Waits in `VerifyingControlPlane` for `<cp-ns>/ignition-config-40-image-content-source` (`hypershift.openshift.io/core-ignition-config=true`) whenever `spec.controlPlane.imageContentSources` is non-nil (or waits for its deletion when `[]`). | CPO deletes `ignition-config-40-image-content-source` unconditionally (`2ed8c4b2ac`). Per-pool `core-machineconfig-<np>` ConfigMaps are written by `NodePoolReconciler`, which does **not** run while HUC holds `NodePool.spec.pausedUntil: "true"` during `VerifyingControlPlane`. |
| `internal/controller/worker_assessment.go` — `alignHeldLockedReplicas` | Checks `bootstrap == "user-data-" + observed.GetName() + "-" + snapshot` (`snapshot = worker-lock-quiescent-config`) before aligning held `spec.replicas` with CAPI. | `bootstrap` (`spec.template.spec.bootstrap.dataSecretName`) is `<np.Name>-<rolloutGeneration>`, never `"user-data-..."`. Held scale-ups while locked would fail quiescence! |
| `internal/controller/worker_assessment.go` — `assessWorker` (InPlace, Replace, and final parity) | Checks `bootstrap == "user-data-" + np.GetName() + "-" + targetConfig`, `strings.HasPrefix(mdBootstrap, "user-data-" + np.GetName() + "-")`, and `bootstrap == "user-data-" + np.GetName() + "-" + hash` (`hash = nodePoolCurrentConfigVersion`). | Rejects `<np.Name>-<rolloutGeneration>` permanently with `"Waiting for CAPI MachineDeployment/MachineSet bootstrap dataSecretName to match NodePool config hash"`. |
| `internal/controller/worker_assessment.go` & `worker_config.go` — `nodePoolMirrorRolloutBaseline`, `assessWorkerForPlan` | Assumes `baselineRolloutConfig` records a **version-independent** hash (`nodePoolCurrentRolloutConfig` or `cfg:<nodePoolCurrentConfig>`) that changes iff config/mirrors rolled out. | `IgnitionPayload.status.current.rolloutHash` includes `releaseVersion`. On a combined OCP version upgrade + IDMS mirror change, a release-only rollout would change `rolloutHash`/`rolloutGeneration` even if old mirrors were still projected unless `core-machineconfig-<np>` is also verified. |

---

## 4. Upstream Settlement Checklist (What to Inspect Before Coding)

Do **not** implement the HUC changes until upstream HyperShift merges **Phase 5** (wiring `ignitionconsumer` into `NodePoolReconciler` and enabling `IgnitionPayloadSystem` in CPO).

First, clone (or update) upstream `openshift/hypershift` into a local scratch checkout such as `tmp/hypershift` (`tmp/` is gitignored in this repository and is not present in a fresh clone):

```bash
HYPERSHIFT_DIR="${HYPERSHIFT_DIR:-tmp/hypershift}"
if [ -d "$HYPERSHIFT_DIR/.git" ]; then
  git -C "$HYPERSHIFT_DIR" pull --ff-only
else
  mkdir -p "$(dirname "$HYPERSHIFT_DIR")"
  git clone https://github.com/openshift/hypershift.git "$HYPERSHIFT_DIR"
fi
```

Then run the following checks against `"$HYPERSHIFT_DIR"`:

### Check 1: Verify Phase 5 Landed & Check FeatureSet Activation
```bash
git -C "$HYPERSHIFT_DIR" grep -n "ignitionconsumer" HEAD -- hypershift-operator/controllers/nodepool/
git -C "$HYPERSHIFT_DIR" grep -n "IgnitionPayloadSystem" HEAD -- hypershift-operator/featuregate/ control-plane-operator/featuregates/ api/hypershift/v1beta1/featuregates/
```
Confirm:
- Which FeatureSets enable `IgnitionPayloadSystem` in **both** HO and CPO (`TechPreviewNoUpgrade` vs `Default`).
- How `HYPERSHIFT_FEATURESET` is passed from HO to the CPO Deployment so HO and CPO switch atomically.

### Check 2: Verify `NodePool.spec.pausedUntil` Ordering Relative to `ignitionconsumer.Reconcile`
Inspect `hypershift-operator/controllers/nodepool/nodepool_controller.go`:
- Does `supportutil.IsReconciliationPaused(log, nodePool.Spec.PausedUntil)` still return **before** `ignitionconsumer.Reconcile(ctx, ...)` runs?
  - **If `pausedUntil` returns BEFORE `ignitionconsumer.Reconcile` (expected, matching `token.Reconcile`):** While HUC locks `NodePool`s (`pausedUntil: "true"`), `IgnitionPayload` and `core-machineconfig-<np>` stay untouched at their pre-lock generation until HUC unlocks each pool group-by-group.
  - **If `ignitionconsumer.Reconcile` runs BEFORE `pausedUntil`:** `IgnitionPayload.status.current.rolloutGeneration` and `core-machineconfig-<np>` will advance *while* the pool is still paused (`capi.Pause` still holds `MachineDeployment`/`MachineSet` on the old `dataSecretName`), which means HUC must capture `baselineRolloutConfig` **before** mutating `HostedCluster.spec.imageContentSources` (which HUC's `recordMirrorRolloutBaselines` already does!) and compare **CAPI's deployed `dataSecretName` + `NodePool` completion** rather than `IgnitionPayload.status.current.rolloutGeneration` alone!

### Check 3: Verify `NodePool` & CAPI Annotations in `capi.go` and `conditions.go`
Inspect `hypershift-operator/controllers/nodepool/{nodepool_controller.go,capi.go,conditions.go}`:
1. What replaces `extractHashFromSecretName` (`nodepool_controller.go:1102`) when `dataSecretName` is `<np>-<rolloutGeneration>`?
2. Which annotations does Phase 5 still write on `NodePool` and `MachineDeployment`/`MachineSet`?
   - Does Phase 5 still write `hypershift.openshift.io/nodePoolCurrentConfigVersion` (`= status.current.configHash`), `nodePoolCurrentRolloutConfig`, `nodePoolInProgressRolloutConfig`, and `nodePoolTargetRolloutConfig`, or does it replace them with `rolloutGeneration` annotations (e.g. `nodePoolCurrentRolloutGeneration` / `nodePoolTargetRolloutGeneration`)?
   - For `UpgradeTypeInPlace`, confirm `MachineSet` still receives `nodePoolTargetConfigVersion = status.current.configHash` (matching `token-<ms>-<configHash>` in `ignitionconsumer/legacy.go:27`).
3. How does `updatingConfigCondition` (`conditions.go`) compute `UpdatingConfig=True/False` under `IgnitionPayloadSystem`?
4. How does `NodePool` map `IgnitionPayload` condition `PayloadGenerated=False` (`Reason: InvalidConfig` / `InputsUnavailable` / `RenderFailed`) onto `NodePool.status.conditions` (`ValidMachineConfig` / `ValidGeneratedPayload`)?

### Check 4: Verify Live Migration Behavior (`Token` $\rightarrow$ `IgnitionPayload`)
Inspect Phase 5's migration tests (`annotation_seeding_test.go` / `capi_test.go` / `ignitionconsumer/*_test.go`):
- When an existing `4.x` / `5.x` cluster upgrades to a HyperShift operator with `IgnitionPayloadSystem` enabled, does `NodePoolReconciler` seed `IgnitionPayload` generation `1` and re-point `dataSecretName` from `user-data-<np>-<hash>` to `<np>-1` **without** triggering an unnecessary node drain/replacement, or does migration itself trigger a one-time rollout?
- Ensure HUC's `assessWorkerQuiescence` does not misclassify an idle/paused pool during a management-only HyperShift operator upgrade.

### Check 5: Check Core CAPI CRD `v1beta1` Serving Status Simultaneously
```bash
git -C "$HYPERSHIFT_DIR" grep -n "name: v1beta" HEAD -- cmd/install/assets/crds/cluster-api/
```
- Confirm whether `machines.cluster.x-k8s.io`, `machinesets.cluster.x-k8s.io`, and `machinedeployments.cluster.x-k8s.io` still have `v1beta1` `served: true`. If CAPI schedules `v1beta1` removal in the same release cycle, migrate `gvkMachine`, `gvkMachineSet`, and `gvkMachineDeployment` (`worker_assessment.go`, `machine_drain.go`) to `cluster.x-k8s.io/v1beta2` in the same PR.

---

## 5. Planned Dual-Mode HUC Implementation

Design goal: **zero configuration flags on HUC**. A single HUC deployment must seamlessly orchestrate mixed fleets containing HyperShift `4.20`–`4.23` (`cfg:` baseline), `4.24+` (`nodePoolCurrentRolloutConfig` baseline), and `IgnitionPayloadSystem` HostedClusters.

### 5.1 RBAC & Discovery-Safe `IgnitionPayload` Access
- **`config/rbac/role.yaml` & controller kubebuilder markers:** Add read-only `resources: ["ignitionpayloads"]`, `verbs: ["get", "list", "watch"]` under `apiGroups: ["hypershift.openshift.io"]`.
  - Security invariant preserved: `IgnitionPayload` contains **zero** secret bytes or tokens (`ignitionpayload_types.go:334-340`), maintaining `AGENTS.md` Boundary #4 (no cluster-wide `Secret` caching).
- **Helper `getNodePoolIgnitionPayload(ctx, cpNS, np)`:**
  - Performs an unstructured `Get` on `hypershift.openshift.io/v1beta1, Kind=IgnitionPayload` at `{Namespace: cpNS, Name: np.GetName()}`.
  - If `apierrors.IsNotFound(err)` or `meta.IsNoMatchError(err)` (CRD not installed on older/Default clusters): returns `(nil, nil)` — falling back to existing `Token` logic.
  - Verifies `ip.GetAnnotations()["hypershift.openshift.io/nodePool"] == client.ObjectKeyFromObject(np).String()` and `ip.GetDeletionTimestamp().IsZero()`.
- **Watch wiring (`cmd/main.go` / `event_routing.go`):**
  - If `RESTMapper` resolves `hypershift.openshift.io/v1beta1, Kind=IgnitionPayload` at startup, add a watch mapping `IgnitionPayload` via its `hypershift.openshift.io/nodePool` (`<hc-ns>/<np-name>`) annotation back to the owning `HostedClusterUpgrade`. (If the CRD is absent at startup, HUC's existing `NodePool`, CAPI `MachineDeployment`/`MachineSet`, and 30s active-rollout requeue still drive reconciliation.)

### 5.2 Control-Plane IDMS Materialization Fence (`internal/controller/controlplane_safety.go`)
Update `verifyCPOImageContentSourcesConfigMap(ctx, hcu)`:
1. Read `<cp-ns>/ignition-config-40-image-content-source` as today.
   - If found (and `len(*desired) > 0`): validate the rendered `ImageDigestMirrorSet` YAML identically to today (covers all non-`IgnitionPayloadSystem` clusters).
2. If `ignition-config-40-image-content-source` is `NotFound` (or when `len(*desired) == 0` and it is already gone):
   - Detect whether `IgnitionPayloadSystem` owns `<cp-ns>` via `isIgnitionPayloadSystemActive(ctx, cpNS)`:
     - True if an `IgnitionPayloadList` in `cpNS` (limit 1, tolerating `NoMatchError` as `false`) has `len(items) > 0`, **or** if `ControlPlaneComponentList` in `cpNS` has ready core components (`kube-apiserver`, `hosted-cluster-config-operator`) without an `ignition-server` `ControlPlaneComponent` (`hostedcontrolplane_controller.go:335`, covering 0-`NodePool` clusters).
   - When `isIgnitionPayloadSystemActive` is **false** and `len(*desired) > 0`: keep returning `"waiting for CPO to materialize ignition-config-40-image-content-source ConfigMap"`.
   - When `isIgnitionPayloadSystemActive` is **true**: verify `HostedControlPlane.spec.imageContentSources` in `cpNS` matches `*desired` (proving HO has propagated the mirror spec to the control plane; per-pool `core-machineconfig-<np>` rendering happens as each `NodePool` unlocks in `PhaseUpgradingNodePools`).

### 5.3 Worker Bootstrap, Lock Alignment & Failure Surfacing (`internal/controller/worker_assessment.go`)
1. **Persist locked bootstrap Secret name on `acquireWorkerLock`:**
   - Add `const workerLockBootstrap = "upgrade.huc.0xshift.dev/worker-lock-quiescent-bootstrap"` (deleted in `restoreNodePoolLock`).
   - When `a.complete` is true in `acquireWorkerLock`, record the CAPI backing workload's current `spec.template.spec.bootstrap.dataSecretName`.
   - In `alignHeldLockedReplicas`: accept matching `bootstrap == np.GetAnnotations()[workerLockBootstrap]` (when non-empty) in addition to `"user-data-" + observed.GetName() + "-" + snapshot`, removing any Secret-naming assumption for held `spec.replicas` scale-ups!
2. **Dual-mode `assessWorker` when `ip != nil` (`IgnitionPayload` mode):**
   - **Terminal generator failures:** Inspect `ip.status.conditions` for `type == "PayloadGenerated"`. If `status == "False"` with `observedGeneration >= ip.GetGeneration()` and `reason` in `{"InvalidConfig", "RenderFailed", "UserDataUnavailable"}`, surface `a.failed = true` and `a.reason = "Invalid NodePool ignition payload: " + cleanConditionDetail(message)` immediately. Also surface `RetentionLimitExceeded == "True"` if encountered.
   - **In-flight progress (`a.configUpdated` / `rolloutInFlight`):**
     - `Replace`: `mdBootstrap != ""` and (when previous completed bootstrap or generation is behind) `currentMS` matching `mdBootstrap` reports `availableReplicas`.
     - `InPlace`: HCCO annotations on `MachineSet` (`nodePoolTargetConfigVersion`, `nodePoolCurrentConfigVersion`, `nodePoolUpgradeInProgressTrue`) remain driven by `status.current.configHash` via `ignitionconsumer/legacy.go` and work as today.
   - **Completion criteria (in addition to CAPI replica/generation/revision parity and `NodePool` `Ready=True`, `UpdatingVersion=False`, `UpdatingConfig=False` at `np.GetGeneration()`):**
     - `ip.GetGeneration() > 0` and `ip` is not `spec.reconciliation == "RolloutsPaused"`.
     - `PayloadGenerated == "True"` with `observedGeneration == ip.GetGeneration()`.
     - `wantSecret := ip.status.current.userDataSecret.name` is non-empty and **`bootstrap == wantSecret`**.
     - For `InPlace`: `wantCfgHash := ip.status.current.configHash` is non-empty and `backing.Annotations[workerTargetConfig] == wantCfgHash && backing.Annotations[workerCurrentConfig] == wantCfgHash`.

### 5.4 Mirror Baseline & Combined Release + Mirror Proof (`internal/controller/worker_config.go`, `worker_assessment.go`)
1. **Domain-prefixed `ign:` baseline:**
   - When `ip != nil` and `ip.status.current.rolloutGeneration > 0`, `nodePoolMirrorRolloutBaseline` returns `fmt.Sprintf("ign:%d", rolloutGen)` (<= 24 chars, within `BaselineRolloutConfig` `MaxLength=64`, disjoint from `cfg:` and raw hex `nodePoolCurrentRolloutConfig`).
2. **Completion proof for `ign:` baselines (and managed `imageContentSources` under `IgnitionPayloadSystem`):**
   - Require `ip.status.current.rolloutGeneration > baselineGen` (parsed from `"ign:<N>"`).
   - **And** when `hcu.Spec.ControlPlane.ImageContentSources != nil`, read `<cp-ns>/<coreConfigMapName(np.Name)>` (`netutil.ShortenName("core-machineconfig", np.Name, 253)`, verifying it is listed in `ip.spec.rolloutConfigMaps` when `len(*desired) > 0`) and verify the multi-document YAML in `data["config"]` contains the exact desired `ImageDigestMirrorSet` (or contains no `ImageDigestMirrorSet` document when `len(*desired) == 0`).
   - Because `PayloadGenerated=True` at `observedGeneration == ip.Generation` and `bootstrap == ip.status.current.userDataSecret.name` are simultaneously required, this proves end-to-end that the generation running on every node in the pool was rendered **after** the pool projected the desired `ImageDigestMirrorSet`—even when an OCP version upgrade and an IDMS mirror change happen in the same rollout!

---

## 6. Required Regression Test Matrix Before Rollout

When implementing Section 5 after upstream Phase 5 settles, cover:
1. **CRD-absent coexistence (`NoMatchError`):** Existing 4.20–4.23 (`cfg:`) and 4.24+ (`nodePoolCurrentRolloutConfig`) clusters behave identically when `ignitionpayloads.hypershift.openshift.io` is not installed.
2. **`IgnitionPayloadSystem` same-version IDMS mirror rollout (`Replace` & `InPlace`):** CPO deletes `ignition-config-40-image-content-source`; `VerifyingControlPlane` passes once `hcp.spec.imageContentSources` matches; pools unlock sequentially, project `core-machineconfig-<np>`, advance `<np>-1` $\rightarrow$ `<np>-2`, report live `1/N` node progress, and block later groups until `PayloadGenerated=True` + CAPI parity + guest `WorkerGuard` pass.
3. **Combined OCP release upgrade (`4.23 -> 5.0` or `5.0 -> 5.1`) + IDMS mirror change:** Pool cannot complete on a generation that bumped `releaseImage` before `core-machineconfig-<np>` projected the new mirrors.
4. **Per-pool `MachineConfig` / `KubeletConfig` / `tuningConfig` snapshot rollout + held `spec.replicas` scale-up:** `worker-lock-quiescent-bootstrap` preserves quiescence across held replica changes with `<np>-<gen>` Secret names; NTO CP-hop deferral does not trip false `UpdatingConfig` blocks.
5. **Failure surfacing:** `IgnitionPayload` `PayloadGenerated=False` (`Reason: InvalidConfig`) surfaces immediately in `status.nodePoolStatuses[].blockers` without waiting for timeouts.
6. **Live fleet migration:** Cluster migrating from `user-data-<np>-<hash>` to `IgnitionPayload` `<np>-1` while idle or `Completed` does not deadlock or corrupt lock baselines.
