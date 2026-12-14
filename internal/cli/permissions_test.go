package cli

import (
	"testing"

	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPermissionInputs(t *testing.T) {
	for _, args := range [][]string{{}, {"--namespace", "default", "--service-account", "reader"}, {"--namespace", "-", "--service-account", "sa", "--kubeconfig", "missing"}, {"--service-account", "bad/name", "--namespace", "default", "--kubeconfig", "missing"}, {"--service-account", "sa", "--namespace", "default", "--kubeconfig", "missing", "--secret", "repeat", "--secret", "repeat"}} {
		runCLI(t, 2, append([]string{"lab", "permissions"}, args...)...)
	}
}

func TestRBACSubjectAndRuleBoundaries(t *testing.T) {
	for _, subject := range []rbac.Subject{{Kind: "Group", Name: "system:serviceaccounts:east"}, {Kind: "Group", Name: "system:authenticated"}, {Kind: "User", Name: "system:serviceaccount:east:reader"}, {Kind: "ServiceAccount", Namespace: "east", Name: "reader"}} {
		if !appliesToController([]rbac.Subject{subject}, "west", "east", "reader") {
			t.Fatal("lost cross-namespace binding", subject)
		}
	}
	if appliesToController([]rbac.Subject{{Kind: "ServiceAccount", Name: "reader"}}, "west", "east", "reader") {
		t.Fatal("wrong service account")
	}
	rules := []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"secrets", "configmaps"}, Verbs: []string{"get"}, ResourceNames: []string{"first", "second"}}}
	grants, err := expandRole(rules)
	if err != nil || len(grants) != 4 || !grants["|secrets|get|second"] {
		t.Fatal(grants, err)
	}
	role := &rbac.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "system:discovery"}, Rules: rules}
	if sharedClusterRole(role) {
		t.Fatal("default role name hid resource access")
	}
	role.Rules = []rbac.PolicyRule{{Verbs: []string{"get"}, NonResourceURLs: []string{"/*"}}}
	if sharedClusterRole(role) {
		t.Fatal("wildcard hidden in discovery role")
	}
	role.Rules[0].NonResourceURLs = []string{"/version"}
	if !sharedClusterRole(role) {
		t.Fatal("read-only discovery rejected")
	}
	role.AggregationRule = &rbac.AggregationRule{}
	if sharedClusterRole(role) {
		t.Fatal("unexpected aggregated binding accepted")
	}
	rules[0].ResourceNames = make([]string, 4097)
	if _, err := expandRole(rules); err == nil {
		t.Fatal("rule budget not enforced")
	}
}

func TestPermissionMatrixRejectsPodWrites(t *testing.T) {
	seen := map[string]bool{}
	for _, c := range permissionMatrix("east", nil, nil) {
		if c.Resource == "pods" && !c.Expected {
			seen[c.Subresource+"/"+c.Verb] = true
		}
	}
	for _, check := range []string{"binding/create", "/update", "eviction/create", "exec/create"} {
		if !seen[check] {
			t.Errorf("unverified %s", check)
		}
	}
}
