# Control Plane Safety Policy

The HyperShift Upgrade Coordinator (HUC) enforces strict safety gates before and during control plane upgrades. This document explains the version skew rules, health requirements, and verification checks applied to Hosted Control Planes.

---

## 1. Upgrade Plan & Version Progression

- **Supported Path Responsibility:** HUC validates that planned upgrade hops follow valid OpenShift 4.x / 5.x semantic versioning rules (at most one normalized minor hop per step, modeling OCP `5.0` as dual-versioned with `4.23` so `4.22 -> 4.23`, `4.22 -> 5.0`, and `4.23 -> 5.0` are all allowed while unsupported majors and multi-minor jumps are rejected). Clusters configured with independent `spec.controlPlaneRelease` overrides or `spec.autoNode` (Karpenter) are rejected. SRE teams must ensure that the planned path is supported by the OpenShift update graph and HyperShift release matrix. HUC does not query the OpenShift update graph service dynamically.
- **Monotonic Progression & Bootstrap Equality:** Upgrades must strictly advance forward:
  $$\text{Current Version} < \text{Intermediate Version} < \text{Target Version}$$
  Downgrades and lateral version changes with differing digests are rejected by admission webhooks and preflight controllers. A `HostedClusterUpgrade` matching the current control plane version is accepted by admission if and only if it specifies the exact identical immutable payload digest (`samePayload`) without intermediate hops, allowing Day-1 GitOps bootstrapping and baseline adoption. This adopts the control plane only; NodePools behind the target remain subject to the configured rollout policy.
- **Digest-Pinned Payloads:** All release images must specify immutable digest references (`@sha256:<64-hex>`). Tags alone are not treated as authoritative.

---

## 2. Worker Version Skew Gates (n-3)

To prevent worker nodes from becoming unsupported or disconnected during control plane upgrades, HUC validates version skew across all NodePools before:
1. Acquiring initial worker locks.
2. Requesting any control plane release change (both intermediate and target hops).

### Skew Rules
- **Maximum Skew:** Every NodePool (`status.version` and `status.nodesInfo.nodeVersions[].ocpVersion`) must be within **three normalized minor versions (n-3)** of the active control plane and all remaining planned hops (including across the `4.23`/`5.0` major boundary, e.g. `5.0`–`5.2` control planes with `4.22` workers).
- **No Workers Ahead of Control Plane:** Worker nodes cannot run a version newer than the control plane (including newer patch versions or `5.0` workers under a `4.23` control plane).
- **Observable Telemetry & Zero-Scaled Pools:** Non-empty NodePools must report `status.version` and `status.nodesInfo.nodeVersions`. Intentionally zero-scaled pools (`spec.replicas: 0` with `0` status/CAPI replicas, or `spec.autoScaling.min: 0` proven at `0` desired/actual replicas on the authoritative CAPI `MachineDeployment`/`MachineSet`) still validate `status.version` without requiring active node buckets; unpopulated telemetry on non-zero pools blocks control-plane progression.

---

## 3. Pre-Upgrade Health & Upgradeability Verification

Before modifying `HostedCluster.spec.release.image`, HUC verifies that the cluster is healthy and ready to upgrade:

- **Upgradeable Condition (Minor Hops Only):** Before initiating a minor control-plane hop, HUC requires `ClusterVersionUpgradeable=True` on the HostedCluster and honors guest `Upgradeable=False` vetoes. Same-minor patch updates are not gated on `Upgradeable`. The existing `OCPBUGS-130965` exception applies to the named migrator deployments on non-`IBMCloud`/`PowerVS` OCP `4.22.x` clusters. A `ResourceDeletesInProgress` veto for the `machineconfigpools.machineconfiguration.openshift.io` CRD still blocks minor hops: that message alone cannot distinguish a stuck deletion from the upstream delete/recreate bug.
- **Availability:** Core control plane conditions must be healthy: `Available=True`, `ClusterVersionAvailable=True`, and `ClusterVersionSucceeding=True`, with no active `Degraded` or `Failing` conditions.
- **Worker Quiescence:** All NodePools must be quiescent (paused and not actively rolling out changes) before a control plane release is updated.

---

## 4. Control Plane Verification & Rollout Completion

A control plane upgrade step is only verified as complete when all of the following criteria are satisfied:

1. **History Completion:** The latest entry in both `HostedCluster.status.version.history` and guest `ClusterVersion.status.history` reports `State: Completed` with the exact expected version and payload digest.
2. **HCP Specification & Generation:** `HostedControlPlane.spec.releaseImage` matches the expected payload. The latest `HostedCluster.status.controlPlaneVersion.history` entry must be complete at the expected version and digest, and `controlPlaneVersion.observedGeneration` must reflect the current HCP generation. For pre-backport releases (`<= 4.20.24`) only, if both the HostedCluster and HostedControlPlane lack `controlPlaneVersion` status (absent or zero-valued), HUC instead requires `Available=True` and `ReconciliationActive=True` on the HCP at the current generation. Exact guest payload and CPC readiness checks still apply.
3. **ControlPlaneComponent (CPC) Readiness:** Every `ControlPlaneComponent` in the hosted control plane namespace (such as `kube-apiserver`, `etcd`, and `openshift-apiserver`) reports:
   - `Available = True`
   - `RolloutComplete = True`
   - Active version matching the expected release.
4. **Guest Cluster Verification:** Guest `ClusterVersion` and all in-tree `ClusterOperators` report matching versions and healthy conditions (`Available=True`, `Degraded=False`, `Progressing=False`).
5. **In-Flight Rollout Tolerance vs. Hard Blockers:** While a control plane rollout is actively converging (`VerifyingControlPlane`), HyperShift restarts control-plane deployments and pods (`etcd`, `kube-apiserver`, `openshift-apiserver`, `oauth-openshift`, `cluster-version-operator`), transiently surfacing `Degraded=True` (`UnavailableReplicas`), `Available=False`, or CVO convergence states. HUC stays in `VerifyingControlPlane` (`Progressing=True`) during these restarts and only transitions to `Blocked` on non-transient configuration, release-payload, or pause rejections (`ValidHostedControlPlaneConfiguration=False`, `ValidConfiguration=False`, `SupportedHostedCluster=False`, `ValidReleaseImage=False`, `ValidReleaseInfo=False`, `IgnitionServerValidReleaseInfo=False`, `ClusterVersionReleaseAccepted=False`, or `ReconciliationActive=False`). Full steady-state positive health (`Available=True`, `ClusterVersionAvailable=True`, `ClusterVersionSucceeding=True`, `Degraded=False`, `ClusterVersionFailing=False`) is strictly required again before the hop is certified complete.

Only after all criteria are positively verified does HUC proceed to the next scheduled step (such as advancing to the target release in an EUS upgrade, or admitting worker NodePools).
