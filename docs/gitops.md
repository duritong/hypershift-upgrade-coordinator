# GitOps & ArgoCD Integration Guide

When managing HyperShift clusters via GitOps, SRE teams declare the desired state of `HostedCluster` and `NodePool` resources in Git, while ArgoCD continuously reconciles the active cluster state to match. This document explains how to configure ArgoCD so that HUC can orchestrate upgrades without triggering reconciliation conflicts or accidental rollbacks.

---

## 1. The Reconciliation Conflict Problem

During an automated upgrade, HUC mutates live cluster resources:
1. **HostedCluster:** HUC updates `.spec.release.image` during control plane hops.
2. **NodePool:** HUC manages worker locks using `.spec.pausedUntil` and updates `.spec.release.image` during worker rollouts.

If ArgoCD is configured with automatic synchronization without drift ignore rules, **it will detect these live mutations as out-of-sync drift and immediately revert them to the older versions declared in Git**, interrupting the upgrade.

### The Solution: `ignoreDifferences` & `RespectIgnoreDifferences=true`

To prevent ArgoCD from overwriting active upgrades:
- Use `ignoreDifferences` to tell ArgoCD to ignore coordinator-managed fields.
- Set `syncOptions: [RespectIgnoreDifferences=true]` so that automated or manual syncs do not overwrite these fields on existing resources.

*Note: On initial creation, ArgoCD still applies the bootstrap values declared in Git. After creation, release changes are coordinated through the `HostedClusterUpgrade` resource.*

---

## 2. ArgoCD Application Manifest Example

Configure your ArgoCD `Application` to ignore coordinator-managed release and pause fields:

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: production-cluster-01
  namespace: argocd
spec:
  project: default
  source:
    repoURL: 'https://git.example.com/sre-fleet/clusters.git'
    targetRevision: HEAD
    path: clusters/production-cluster-01
  destination:
    server: 'https://kubernetes.default.svc'
    namespace: clusters
  syncPolicy:
    automated:
      prune: true
      selfHeal: true
    syncOptions:
      - RespectIgnoreDifferences=true
  
  # Ignore live mutations made by the HyperShift Upgrade Coordinator
  ignoreDifferences:
    # 1. Ignore release image and imageContentSources mutations on the HostedCluster spec
    - group: hypershift.openshift.io
      kind: HostedCluster
      jsonPointers:
        - /spec/release/image
        - /spec/imageContentSources

    # 2. Ignore release image, pause, and config mutations on the NodePool spec
    - group: hypershift.openshift.io
      kind: NodePool
      jsonPointers:
        - /spec/release/image
        - /spec/pausedUntil
        - /spec/config
        - /spec/tuningConfig
```

---

## 3. Git Repository Organization

Structure your GitOps repository folder (e.g. `clusters/production-cluster-01/`) with the following manifests:

### A. `hostedcluster.yaml` (Initial / Bootstrap State)
```yaml
apiVersion: hypershift.openshift.io/v1beta1
kind: HostedCluster
metadata:
  name: production-cluster-01
  namespace: clusters
spec:
  # Initial release image used for bootstrap
  release:
    image: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711
  # ... other HostedCluster configuration ...
```

### B. `nodepools.yaml` (Worker NodePools)
Assign each NodePool an upgrade group label (`upgrade.huc.0xshift.dev/group`). Do not configure `pausedUntil` in Git unless you intend to hold the pool indefinitely.

```yaml
apiVersion: hypershift.openshift.io/v1beta1
kind: NodePool
metadata:
  name: workers-infra
  namespace: clusters
  labels:
    upgrade.huc.0xshift.dev/group: "infra"
spec:
  clusterName: production-cluster-01
  replicas: 3
  release:
    image: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711
---
apiVersion: hypershift.openshift.io/v1beta1
kind: NodePool
metadata:
  name: workers-compute
  namespace: clusters
  labels:
    upgrade.huc.0xshift.dev/group: "compute"
spec:
  clusterName: production-cluster-01
  replicas: 6
  release:
    image: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711
```

### C. `upgrade.yaml` (Upgrade Coordinator Specification)
Commit this manifest to trigger and schedule the automated upgrade:

```yaml
apiVersion: upgrade.0xshift.dev/v1alpha1
kind: HostedClusterUpgrade
metadata:
  name: production-cluster-01       # Must match target HostedCluster name exactly
  namespace: clusters               # Must match target HostedCluster namespace
spec:
  targetReleaseImage: quay.io/openshift-release-dev/ocp-release:4.14.0-x86_64@sha256:e2c70fca183e380c6121a1c847806f11e839482123277235a8579db472b9ccf2
  intermediateReleaseImage: quay.io/openshift-release-dev/ocp-release:4.13.0-x86_64@sha256:74b23ed4bbb593195a721373ed6693687a9b444c97065ce8ac653ba464375711

  controlPlane:
    startAt: "2026-08-15T02:00:00Z"

  rolloutPolicy:
    maxParallelNodePools: 1

  nodePoolGroups:
    - name: infra
      startAt: "2026-08-15T04:00:00Z"
    - name: compute
      startAt: "2026-08-15T05:00:00Z"
```

---

## 4. Ownership Boundaries & Operational Guidelines

- **Creation vs. Delegation:** Git owns initial resource creation and non-delegated configuration. After resource creation, HostedCluster `spec.release.image` / `spec.imageContentSources` and NodePool `spec.release.image` / `spec.pausedUntil` / `spec.config` / `spec.tuningConfig` are managed by HUC.
- **Immutable ConfigMaps & Prune Safety:** All ConfigMaps referenced in `spec.config` or `spec.tuningConfig` must set `immutable: true`. When updating configurations in Git, always create a new ConfigMap (e.g., via Kustomize hash suffix or Helm content-hash helper) rather than editing an existing ConfigMap in place, so HyperShift does not initiate uncoordinated rollouts. Annotate ConfigMaps with `argocd.argoproj.io/sync-options: Prune=false` so ArgoCD does not prune outgoing ConfigMaps while staggered NodePool groups are still waiting for their maintenance window; HUC additionally holds an in-use finalizer (`upgrade.huc.0xshift.dev/in-use-<hash>`) on referenced and in-flight ConfigMaps: rollout convergence releases the finalizer from outgoing ConfigMaps, while active referenced ConfigMaps retain their finalizer until superseded by a later rollout or `HostedClusterUpgrade` deletion.
- **Helm Chart Integration (e.g. `hosted-cluster` fleet Helm chart):**
  - **IDMS Mirrors:** Render `HostedCluster.spec.imageContentSources` from values (e.g. `.Values.idms_mirrors`), and render the same list under `HostedClusterUpgrade.spec.controlPlane.imageContentSources`. With `RespectIgnoreDifferences=true`, automated updates from mirror pipelines update HCU while ArgoCD leaves the live HostedCluster alone until HUC coordinates the rollout.
  - **Node ConfigMaps:** In the Helm template, name ConfigMaps with a content hash (e.g. `{{ $content | sha256sum | trunc 8 }}`) and set `immutable: true`. Render these names in `HostedClusterUpgrade.spec.nodePoolGroups[].config`. When values change, Helm emits the new ConfigMap, ArgoCD ignores NodePool drift, and HUC drives the group rollout on schedule.
- **Brownfield Cluster Adoption:** Existing clusters with static ConfigMaps and live workloads can be adopted with zero downtime and zero node restarts:
  1. Add `immutable: true` to existing ConfigMap templates (Kubernetes permits transitioning from mutable to immutable in place).
  2. Configure ArgoCD `ignoreDifferences` for `/spec/config`, `/spec/tuningConfig`, and `/spec/imageContentSources`.
  3. Populate `HostedClusterUpgrade` with `targetReleaseImage` matching the running release (`samePayload`) and reference existing ConfigMaps / IDMS.
  4. HUC preflight checks verify that live resources already match the targets, certify `Completed`, and record `status.completedPlanHash` without mutating live resources or locking workers.
- **Bootstrapping & Future Upgrades:** A `HostedClusterUpgrade` manifest can be committed alongside initial cluster resources targeting the cluster's initial release image (same version and exact digest). HUC verifies and adopts the existing control plane without rewriting it. NodePools already on the target do not roll out; any lagging NodePool is upgraded according to its group schedule and the configured concurrency limit, so confirm worker alignment or schedule the groups before onboarding. To execute a subsequent upgrade, update `targetReleaseImage` (and optional `intermediateReleaseImage`) in the existing manifest; the CR need not be recreated.
- **NodePool Membership:** Keep NodePool membership and group labels stable during active rollouts. New NodePools should be provisioned before an upgrade starts or after it finishes.
- **Independent User Pauses:** If an SRE sets `spec.pausedUntil: "true"` on a NodePool manually, HUC preserves this pause and will not unpause the pool upon completing other rollouts.

## 5. ArgoCD Custom Lua Health Check

By default, ArgoCD has no built-in health assessment for `HostedClusterUpgrade` and cannot distinguish active rollouts, scheduled waits (`Progressing`), coordinator pauses (`Suspended`), or blocked gates (`Degraded`).

Following the [Argo CD Resource Health Guidelines](https://argo-cd.readthedocs.io/en/stable/operator-manual/health/#guidelines-for-writing-good-health-checks), the Lua health check inspects:
- `metadata.deletionTimestamp` and the `upgrade.huc.0xshift.dev/worker-locks` finalizer for terminating resources (`deletionMessage`).
- `status.observedGeneration` and condition `observedGeneration` against `metadata.generation` so Day-2 spec updates do not flap `Healthy` on stale status from an earlier completed upgrade.
- Standard Kubernetes `status.conditions` (`Failing`, `Progressing`, `Ready`) and pause reason/phase (`Paused` -> `Suspended`), using only base/table Lua primitives compatible with Argo CD's default sandbox (`useOpenLibs: false`).

### A. OpenShift GitOps / Argo CD Operator (`ArgoCD` CR)

When Argo CD is managed by the Argo CD Operator or Red Hat OpenShift GitOps (`argoproj.io/v1beta1`), configure `spec.resourceHealthChecks` on the `ArgoCD` CR. Do **not** use the removed `spec.resourceCustomizations` field (unsupported since Argo CD Operator v0.8.0) or edit `argocd-cm` directly (overwritten by the operator):

```yaml
apiVersion: argoproj.io/v1beta1
kind: ArgoCD
metadata:
  name: openshift-gitops
  namespace: openshift-gitops
spec:
  resourceHealthChecks:
    - group: upgrade.0xshift.dev
      kind: HostedClusterUpgrade
      check: |
        local function nonEmpty(msg, fallback)
          if msg ~= nil and msg ~= "" then
            return msg
          end
          return fallback
        end

        if obj.metadata ~= nil and obj.metadata.deletionTimestamp ~= nil then
          local hs = {}
          hs.status = "Progressing"
          local msg = "Deleting HostedClusterUpgrade"
          if obj.metadata.finalizers ~= nil then
            for _, f in ipairs(obj.metadata.finalizers) do
              if f == "upgrade.huc.0xshift.dev/worker-locks" then
                msg = msg .. ": restoring coordinator-owned NodePool pause locks (" .. f .. ")"
              end
            end
          end
          hs.message = msg
          hs.deletionMessage = msg
          return hs
        end

        local hs = {}
        if obj.status ~= nil then
          if obj.metadata ~= nil and obj.metadata.generation ~= nil then
            if obj.status.observedGeneration ~= nil and obj.status.observedGeneration < obj.metadata.generation then
              hs.status = "Progressing"
              hs.message = "Waiting for upgrade spec update to be observed"
              return hs
            end
          end

          if obj.status.conditions ~= nil then
            local ready = nil
            local progressing = nil
            local failing = nil
            for _, condition in ipairs(obj.status.conditions) do
              if condition.type == "Ready" then
                ready = condition
              elseif condition.type == "Progressing" then
                progressing = condition
              elseif condition.type == "Failing" then
                failing = condition
              end
            end

            if ready ~= nil and obj.metadata ~= nil and obj.metadata.generation ~= nil then
              if ready.observedGeneration ~= nil and ready.observedGeneration < obj.metadata.generation then
                hs.status = "Progressing"
                hs.message = "Waiting for upgrade spec update to be observed"
                return hs
              end
            end

            if failing ~= nil and failing.status == "True" then
              hs.status = "Degraded"
              hs.message = nonEmpty(failing.message, nonEmpty(obj.status.message, "Upgrade is blocked."))
              return hs
            end

            if ready ~= nil and ready.reason == "Paused" then
              hs.status = "Suspended"
              hs.message = nonEmpty(ready.message, nonEmpty(obj.status.message, "Upgrade coordinator is paused."))
              return hs
            end

            if progressing ~= nil and progressing.status == "True" then
              hs.status = "Progressing"
              hs.message = nonEmpty(progressing.message, nonEmpty(obj.status.message, "Upgrade is in progress."))
              return hs
            end

            if ready ~= nil and ready.status == "True" then
              hs.status = "Healthy"
              hs.message = nonEmpty(ready.message, nonEmpty(obj.status.message, "Upgrade completed successfully."))
              return hs
            end
          end

          if obj.status.observedGeneration ~= nil then
            if obj.status.phase == "Blocked" then
              hs.status = "Degraded"
              hs.message = nonEmpty(obj.status.message, "Upgrade is blocked.")
              return hs
            end
            if obj.status.phase == "Paused" then
              hs.status = "Suspended"
              hs.message = nonEmpty(obj.status.message, "Upgrade coordinator is paused.")
              return hs
            end
            if obj.status.phase == "Completed" then
              hs.status = "Healthy"
              hs.message = nonEmpty(obj.status.message, "Upgrade completed successfully.")
              return hs
            end
            if obj.status.phase ~= nil and obj.status.phase ~= "" then
              hs.status = "Progressing"
              hs.message = nonEmpty(obj.status.message, "Upgrade is in progress.")
              return hs
            end
          end
        end

        hs.status = "Progressing"
        hs.message = "Initializing upgrade coordinator..."
        return hs
```

### B. Standalone Argo CD (`argocd-cm` ConfigMap)

On standalone Argo CD installations not managed by `argocd-operator`, register the same Lua script under the per-resource key `resource.customizations.health.upgrade.0xshift.dev_HostedClusterUpgrade` in `argocd-cm` (rather than the legacy `resource.customizations` subkey map):

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: argocd-cm
  namespace: argocd
data:
  resource.customizations.health.upgrade.0xshift.dev_HostedClusterUpgrade: |
    local function nonEmpty(msg, fallback)
      if msg ~= nil and msg ~= "" then
        return msg
      end
      return fallback
    end

    if obj.metadata ~= nil and obj.metadata.deletionTimestamp ~= nil then
      local hs = {}
      hs.status = "Progressing"
      local msg = "Deleting HostedClusterUpgrade"
      if obj.metadata.finalizers ~= nil then
        for _, f in ipairs(obj.metadata.finalizers) do
          if f == "upgrade.huc.0xshift.dev/worker-locks" then
            msg = msg .. ": restoring coordinator-owned NodePool pause locks (" .. f .. ")"
          end
        end
      end
      hs.message = msg
      hs.deletionMessage = msg
      return hs
    end

    local hs = {}
    if obj.status ~= nil then
      if obj.metadata ~= nil and obj.metadata.generation ~= nil then
        if obj.status.observedGeneration ~= nil and obj.status.observedGeneration < obj.metadata.generation then
          hs.status = "Progressing"
          hs.message = "Waiting for upgrade spec update to be observed"
          return hs
        end
      end

      if obj.status.conditions ~= nil then
        local ready = nil
        local progressing = nil
        local failing = nil
        for _, condition in ipairs(obj.status.conditions) do
          if condition.type == "Ready" then
            ready = condition
          elseif condition.type == "Progressing" then
            progressing = condition
          elseif condition.type == "Failing" then
            failing = condition
          end
        end

        if ready ~= nil and obj.metadata ~= nil and obj.metadata.generation ~= nil then
          if ready.observedGeneration ~= nil and ready.observedGeneration < obj.metadata.generation then
            hs.status = "Progressing"
            hs.message = "Waiting for upgrade spec update to be observed"
            return hs
          end
        end

        if failing ~= nil and failing.status == "True" then
          hs.status = "Degraded"
          hs.message = nonEmpty(failing.message, nonEmpty(obj.status.message, "Upgrade is blocked."))
          return hs
        end

        if ready ~= nil and ready.reason == "Paused" then
          hs.status = "Suspended"
          hs.message = nonEmpty(ready.message, nonEmpty(obj.status.message, "Upgrade coordinator is paused."))
          return hs
        end

        if progressing ~= nil and progressing.status == "True" then
          hs.status = "Progressing"
          hs.message = nonEmpty(progressing.message, nonEmpty(obj.status.message, "Upgrade is in progress."))
          return hs
        end

        if ready ~= nil and ready.status == "True" then
          hs.status = "Healthy"
          hs.message = nonEmpty(ready.message, nonEmpty(obj.status.message, "Upgrade completed successfully."))
          return hs
        end
      end

      if obj.status.observedGeneration ~= nil then
        if obj.status.phase == "Blocked" then
          hs.status = "Degraded"
          hs.message = nonEmpty(obj.status.message, "Upgrade is blocked.")
          return hs
        end
        if obj.status.phase == "Paused" then
          hs.status = "Suspended"
          hs.message = nonEmpty(obj.status.message, "Upgrade coordinator is paused.")
          return hs
        end
        if obj.status.phase == "Completed" then
          hs.status = "Healthy"
          hs.message = nonEmpty(obj.status.message, "Upgrade completed successfully.")
          return hs
        end
        if obj.status.phase ~= nil and obj.status.phase ~= "" then
          hs.status = "Progressing"
          hs.message = nonEmpty(obj.status.message, "Upgrade is in progress.")
          return hs
        end
      end
    end

    hs.status = "Progressing"
    hs.message = "Initializing upgrade coordinator..."
    return hs
```

### Verification

Run `go test ./internal/controller -run '^(TestHostedClusterUpgradeSamples|TestArgoCDHealthCheckEdgeCases)$' -count=1` to validate every sample manifest in `internal/controller/testdata/samples/` against strict Go deserialization, the generated CRD OpenAPI v3 schema, and Argo CD's restricted Lua sandbox (`useOpenLibs: false`).
