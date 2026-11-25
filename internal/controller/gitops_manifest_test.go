package controller

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"sigs.k8s.io/yaml"
)

func TestGitOpsApplicationExample(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "docs", "gitops.md"))
	if err != nil {
		t.Fatal(err)
	}
	block := regexp.MustCompile("(?ms)^```yaml\\n(.*?)^```[ \\t]*$").FindSubmatch(data)
	if len(block) != 2 {
		t.Fatal("no closed Application YAML example")
	}
	var application struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Spec       struct {
			SyncPolicy struct {
				SyncOptions []string `json:"syncOptions"`
			} `json:"syncPolicy"`
			IgnoreDifferences []struct {
				Kind         string   `json:"kind"`
				JSONPointers []string `json:"jsonPointers"`
			} `json:"ignoreDifferences"`
		} `json:"spec"`
	}
	if err := yaml.Unmarshal(block[1], &application); err != nil {
		t.Fatalf("documented Application is not valid YAML: %v", err)
	}
	if application.APIVersion != "argoproj.io/v1alpha1" || application.Kind != "Application" {
		t.Fatalf("unexpected manifest: %+v", application)
	}
	respect := false
	for _, option := range application.Spec.SyncPolicy.SyncOptions {
		respect = respect || option == "RespectIgnoreDifferences=true"
	}
	if !respect {
		t.Fatal("documented sync overwrites coordinator-managed fields")
	}
	required := map[string]map[string]bool{"HostedCluster": {"/spec/release/image": false, "/spec/imageContentSources": false}, "NodePool": {"/spec/release/image": false, "/spec/pausedUntil": false, "/spec/config": false, "/spec/tuningConfig": false}}
	for _, rule := range application.Spec.IgnoreDifferences {
		for _, pointer := range rule.JSONPointers {
			if fields := required[rule.Kind]; fields != nil {
				if _, ok := fields[pointer]; ok {
					fields[pointer] = true
				}
			}
		}
	}
	for kind, fields := range required {
		for field, ignored := range fields {
			if !ignored {
				t.Errorf("ArgoCD would overwrite %s%s", kind, field)
			}
		}
	}
}
