package cli

import (
	"context"
	"fmt"
	gomaps "maps"
	"reflect"
	"slices"
	"time"

	"github.com/spf13/cobra"
	auth "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	authclient "k8s.io/client-go/kubernetes/typed/authorization/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	rbacclient "k8s.io/client-go/kubernetes/typed/rbac/v1"
	"k8s.io/client-go/tools/clientcmd"
)

type permissionCheck struct {
	auth.ResourceAttributes
	Expected bool `json:"expected"`
	Actual   bool `json:"actual"`
}

type permissionReport struct {
	RBAC       rbacAudit         `json:"rbac"`
	Rendered   bool              `json:"renderedRBAC"`
	Unverified []string          `json:"unverified"`
	Subject    string            `json:"subject"`
	AccountUID string            `json:"accountUID"`
	ObservedAt time.Time         `json:"observedAt"`
	Passed     bool              `json:"passed"`
	Checks     []permissionCheck `json:"checks"`
}

func permissionMatrix(ns string, secrets, maps []string) []permissionCheck {
	var checks []permissionCheck
	add := func(expected bool, namespace, group, resource, sub, name string, verbs ...string) {
		for _, verb := range verbs {
			checks = append(checks, permissionCheck{ResourceAttributes: auth.ResourceAttributes{Namespace: namespace, Group: group, Resource: resource, Subresource: sub, Name: name, Verb: verb}, Expected: expected})
		}
	}
	other := "3fsrf-other"
	if other == ns {
		other = "3fsrf-another"
	}
	const cr = "storage.3fsrf.io"
	for _, resource := range []string{"storageclusters", "storagereliabilitypolicies", "storagemaintenanceplans"} {
		add(true, ns, cr, resource, "", "", "get", "list", "watch")
		add(true, ns, cr, resource, "status", "", "patch")
		add(false, ns, cr, resource, "", "", "create", "update", "patch", "delete", "deletecollection")
		add(false, other, cr, resource, "", "", "get", "list", "watch")
		add(false, other, cr, resource, "status", "", "patch")
	}
	const coordination = "coordination.k8s.io"
	add(true, ns, coordination, "leases", "", "", "create")
	add(true, ns, coordination, "leases", "", "3fsrf-controller-leader", "get", "update")
	add(false, ns, coordination, "leases", "", "3fsrf-controller-leader", "delete", "patch")
	add(false, ns, coordination, "leases", "", "3fsrf-other-lease", "get", "update")
	add(true, ns, "", "events", "", "", "create", "patch")
	for _, resource := range []string{"secrets", "configmaps"} {
		names := secrets
		if resource == "configmaps" {
			names = maps
		}
		for _, name := range names {
			add(true, ns, "", resource, "", name, "get")
			add(false, ns, "", resource, "", name, "patch", "update", "delete")
		}
		sentinel := "unlisted-3fsrf"
		for i := 0; slices.Contains(names, sentinel); i++ {
			sentinel = fmt.Sprintf("unlisted-3fsrf-%d", i)
		}
		add(false, ns, "", resource, "", sentinel, "get")
		add(false, ns, "", resource, "", "", "get", "list", "watch", "create", "delete", "update", "patch")
		add(false, other, "", resource, "", "", "get", "list")
	}
	add(false, ns, "", "pods", "", "", "create", "update", "patch", "delete")
	add(false, ns, "", "pods", "binding", "", "create")
	add(false, ns, "", "pods", "exec", "", "create")
	add(false, ns, "", "pods", "eviction", "", "create")
	add(false, ns, "", "serviceaccounts", "token", "", "create")
	add(false, "", "", "nodes", "", "", "patch", "update", "delete")
	add(false, ns, "apps", "deployments", "", "", "create", "patch", "update", "delete")
	add(false, ns, "batch", "jobs", "", "", "create", "delete")
	for _, resource := range []string{"roles", "rolebindings", "clusterroles", "clusterrolebindings"} {
		scope := ns
		if resource == "clusterroles" || resource == "clusterrolebindings" {
			scope = ""
		}
		add(false, scope, "rbac.authorization.k8s.io", resource, "", "", "create", "patch", "update")
	}
	return checks
}

func permissionsCommand() *cobra.Command {
	var ns, sa, file, manifest string
	var secrets, maps []string
	c := &cobra.Command{Use: "permissions", Short: "Check the effective controller ServiceAccount grants via Kubernetes SubjectAccessReview", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		if file == "" || len(validation.IsDNS1123Label(ns)) != 0 || len(validation.IsDNS1123Subdomain(sa)) != 0 || len(secrets)+len(maps) > 256 {
			return exit(2, fmt.Errorf("expected explicit kubeconfig, namespace, service account and at most 256 named reads"))
		}
		var rendered map[string]bool
		if cmd.Flags().Changed("rbac") {
			rules, err := renderedRules(manifest, ns, sa)
			if err != nil {
				return exit(2, err)
			}
			rendered, err = expandRole(rules)
			if err != nil {
				return exit(2, err)
			}
			if len(secrets)+len(maps) == 0 {
				secrets, maps = providerNames(rules)
			}
			if len(secrets)+len(maps) > 256 {
				return exit(2, fmt.Errorf("too many provider references"))
			}
		}
		for _, names := range [][]string{secrets, maps} {
			slices.Sort(names)
			for i, name := range names {
				if len(validation.IsDNS1123Subdomain(name)) != 0 || i > 0 && name == names[i-1] {
					return exit(2, fmt.Errorf("invalid or duplicate provider reference"))
				}
			}
		}
		checks := permissionMatrix(ns, secrets, maps)
		expected := controllerGrants(checks)
		if rendered != nil && !gomaps.Equal(expected, rendered) {
			return exit(2, fmt.Errorf("rendered Role differs from least-privilege controller grants or named reads"))
		}
		cfg, err := clientcmd.BuildConfigFromFlags("", file)
		if err != nil || cfg.Insecure || validateHTTPS(cfg.Host) != nil {
			return exit(5, fmt.Errorf("trusted Kubernetes configuration required"))
		}
		cfg.Timeout = 10 * time.Second
		cfg.QPS = 12
		cfg.Burst = 12
		ctx, cancel := context.WithTimeout(cmd.Context(), 3*time.Minute)
		defer cancel()
		core, err := coreclient.NewForConfig(cfg)
		if err != nil {
			return exit(5, fmt.Errorf("cannot initialize Kubernetes client"))
		}
		access, err := authclient.NewForConfig(cfg)
		if err != nil {
			return exit(5, fmt.Errorf("cannot initialize authorization client"))
		}
		rbac, err := rbacclient.NewForConfig(cfg)
		if err != nil {
			return exit(5, fmt.Errorf("cannot initialize RBAC audit client"))
		}
		accounts := core.ServiceAccounts(ns)
		before, err := accounts.Get(ctx, sa, metav1.GetOptions{})
		if err != nil || before.DeletionTimestamp != nil || before.UID == "" || before.ResourceVersion == "" {
			return exit(5, fmt.Errorf("service account missing or unreadable"))
		}
		audit, err := auditBindings(ctx, rbac, ns, sa, expected)
		if err != nil {
			return exit(5, err)
		}
		report := permissionReport{RBAC: audit, Rendered: rendered != nil, Unverified: []string{"NonRBACAuthorizersOutsideSampledChecks", "AdmissionAndExternalACLs"}, Subject: "system:serviceaccount:" + ns + ":" + sa, AccountUID: string(before.UID), Checks: checks, Passed: len(audit.Unexpected)+len(audit.Missing) == 0}
		if before.AutomountServiceAccountToken == nil || *before.AutomountServiceAccountToken {
			report.Passed = false
			report.RBAC.Unexpected = append(report.RBAC.Unexpected, "ServiceAccountTokenAutomount")
		}
		for i := range report.Checks {
			check := &report.Checks[i]
			review := &auth.SubjectAccessReview{Spec: auth.SubjectAccessReviewSpec{User: report.Subject, UID: report.AccountUID, Groups: []string{"system:serviceaccounts", "system:serviceaccounts:" + ns, "system:authenticated"}, ResourceAttributes: &check.ResourceAttributes}}
			reply, err := access.SubjectAccessReviews().Create(ctx, review, metav1.CreateOptions{})
			if err != nil || reply.Status.EvaluationError != "" || reply.Status.Allowed && reply.Status.Denied {
				return exit(5, fmt.Errorf("permission review inconclusive at check %d", i+1))
			}
			check.Actual = reply.Status.Allowed
			report.Passed = report.Passed && check.Expected == check.Actual
		}
		again, err := auditBindings(ctx, rbac, ns, sa, expected)
		if err != nil {
			return exit(5, err)
		}
		if !reflect.DeepEqual(audit, again) {
			return exit(5, fmt.Errorf("RBAC changed during evaluation"))
		}
		after, err := accounts.Get(ctx, sa, metav1.GetOptions{})
		if err != nil || after.UID != before.UID || after.ResourceVersion != before.ResourceVersion || after.DeletionTimestamp != nil {
			return exit(5, fmt.Errorf("service account changed during evaluation"))
		}
		report.ObservedAt = time.Now().UTC()
		if err := printJSON(cmd, report); err != nil {
			return err
		}
		if !report.Passed {
			return exit(10, fmt.Errorf("unexpected service account grants or denials"))
		}
		return nil
	}}
	f := c.Flags()
	f.StringVar(&manifest, "rbac", "", "Helm-rendered ServiceAccount, Role and RoleBinding template")
	f.StringVar(&ns, "namespace", "", "controller namespace")
	f.StringVar(&sa, "service-account", "", "controller ServiceAccount name")
	f.StringVar(&file, "kubeconfig", "", "trusted reviewer's kubeconfig")
	f.StringArrayVar(&secrets, "secret", nil, "expected named provider Secret (repeatable)")
	f.StringArrayVar(&maps, "configmap", nil, "expected named provider ConfigMap (repeatable)")
	for _, flag := range []string{"namespace", "service-account", "kubeconfig"} {
		_ = c.MarkFlagRequired(flag)
	}
	return c
}
