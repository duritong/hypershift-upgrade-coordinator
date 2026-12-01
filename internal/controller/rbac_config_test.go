package controller

import (
	"os"
	"path/filepath"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

func TestObservedInfrastructureRBACIsReadOnly(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var role rbacv1.ClusterRole
	if err := yaml.Unmarshal(data, &role); err != nil {
		t.Fatal(err)
	}
	for _, rule := range role.Rules {
		for _, resource := range rule.Resources {
			if resource != "controlplanecomponents" && resource != "hostedcontrolplanes" && resource != "machinedeployments" && resource != "machinesets" && resource != "machines" {
				continue
			}
			for _, verb := range rule.Verbs {
				if verb != "get" && verb != "list" && verb != "watch" {
					t.Fatalf("observed %s has unnecessary %s permission", resource, verb)
				}
			}
		}
	}
}

func TestConfigMapRBACIsMinimal(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var role rbacv1.ClusterRole
	if err := yaml.Unmarshal(data, &role); err != nil {
		t.Fatal(err)
	}
	allowed := map[string]bool{
		"get":    true,
		"list":   true,
		"watch":  true,
		"create": true,
		"delete": true,
	}
	found := false
	for _, rule := range role.Rules {
		for _, resource := range rule.Resources {
			if resource != "configmaps" {
				continue
			}
			found = true
			for _, verb := range rule.Verbs {
				if !allowed[verb] {
					t.Fatalf("configmaps has unnecessary %s permission", verb)
				}
			}
		}
	}
	if !found {
		t.Fatal("missing configmaps RBAC rule")
	}
}
