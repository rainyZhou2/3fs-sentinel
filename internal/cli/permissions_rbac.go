package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	rbacclient "k8s.io/client-go/kubernetes/typed/rbac/v1"
	strict "sigs.k8s.io/json"
	syaml "sigs.k8s.io/yaml"
)

type rbacAudit struct {
	Objects    []string `json:"objects"`
	Missing    []string `json:"missing,omitempty"`
	Unexpected []string `json:"unexpected,omitempty"`
}

func expectedBinding(ns, sa string) (rbac.RoleRef, []rbac.Subject) {
	return rbac.RoleRef{APIGroup: rbac.GroupName, Kind: "Role", Name: sa}, []rbac.Subject{{Kind: "ServiceAccount", Namespace: ns, Name: sa}}
}

// Accept only the chart's complete namespaced RBAC template, never an arbitrary
// grant as the reference policy for an audit.
func renderedRules(path, ns, sa string) ([]rbac.PolicyRule, error) {
	data, err := readInput(path, 1<<20, false)
	if err != nil {
		return nil, err
	}
	reader := yaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	var account core.ServiceAccount
	var role rbac.Role
	var binding rbac.RoleBinding
	objects := map[string]any{"ServiceAccount": &account, "Role": &role, "RoleBinding": &binding}
	for {
		doc, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		raw, err := syaml.YAMLToJSONStrict(doc)
		if err != nil {
			return nil, fmt.Errorf("invalid rendered RBAC YAML")
		}
		var head metav1.TypeMeta
		if json.Unmarshal(raw, &head) != nil || objects[head.Kind] == nil {
			return nil, fmt.Errorf("expected one ServiceAccount, Role and RoleBinding")
		}
		if issues, err := strict.UnmarshalStrict(raw, objects[head.Kind]); err != nil || len(issues) > 0 {
			return nil, fmt.Errorf("invalid rendered %s", head.Kind)
		}
		delete(objects, head.Kind)
	}
	ref, subjects := expectedBinding(ns, sa)
	if len(objects) != 0 || account.APIVersion != "v1" || account.AutomountServiceAccountToken == nil || *account.AutomountServiceAccountToken || role.APIVersion != rbac.SchemeGroupVersion.String() || binding.APIVersion != role.APIVersion || binding.RoleRef != ref || !slices.Equal(binding.Subjects, subjects) {
		return nil, fmt.Errorf("unexpected rendered account, API version or binding")
	}
	for _, meta := range []metav1.ObjectMeta{account.ObjectMeta, role.ObjectMeta, binding.ObjectMeta} {
		if meta.Namespace != ns || meta.Name != sa {
			return nil, fmt.Errorf("rendered identity mismatch")
		}
	}
	return role.Rules, nil
}

func grantName(group, resource, verb, name string) string {
	return strings.Join([]string{group, resource, verb, name}, "|")
}

func expandRole(rules []rbac.PolicyRule) (map[string]bool, error) {
	out := map[string]bool{}
	budget := 4096
	for _, rule := range rules {
		if len(rule.NonResourceURLs) > 0 || len(rule.APIGroups) == 0 || len(rule.Resources) == 0 || len(rule.Verbs) == 0 {
			return nil, fmt.Errorf("unsupported role rule")
		}
		names := rule.ResourceNames
		if len(names) == 0 {
			names = []string{""}
		}
		for _, group := range rule.APIGroups {
			for _, resource := range rule.Resources {
				for _, verb := range rule.Verbs {
					for _, name := range names {
						budget--
						if budget < 0 || len(group)+len(resource)+len(verb)+len(name) > 1024 || strings.ContainsAny(group+resource+verb+name, "|\n\r") {
							return nil, fmt.Errorf("invalid or excessive RBAC rules")
						}
						out[grantName(group, resource, verb, name)] = true
					}
				}
			}
		}
	}
	return out, nil
}

func controllerGrants(checks []permissionCheck) map[string]bool {
	out := map[string]bool{}
	for _, check := range checks {
		if check.Expected {
			resource := check.Resource
			if check.Subresource != "" {
				resource += "/" + check.Subresource
			}
			out[grantName(check.Group, resource, check.Verb, check.Name)] = true
		}
	}
	return out
}

func providerNames(rules []rbac.PolicyRule) (secrets, configs []string) {
	for _, rule := range rules {
		if slices.Contains(rule.Resources, "secrets") {
			secrets = append(secrets, rule.ResourceNames...)
		}
		if slices.Contains(rule.Resources, "configmaps") {
			configs = append(configs, rule.ResourceNames...)
		}
	}
	return
}

func appliesToController(subjects []rbac.Subject, namespace, ns, sa string) bool {
	for _, s := range subjects {
		switch s.Kind {
		case "ServiceAccount":
			if s.Name == sa && (s.Namespace == ns || s.Namespace == "" && namespace == ns) {
				return true
			}
		case "User":
			if s.Name == "system:serviceaccount:"+ns+":"+sa {
				return true
			}
		case "Group":
			if s.Name == "system:authenticated" || s.Name == "system:serviceaccounts" || s.Name == "system:serviceaccounts:"+ns {
				return true
			}
		}
	}
	return false
}

// Built-in discovery and self-inspection rights also apply to authenticated
// ServiceAccounts. Check their resolved rules rather than trusting a role name.
func sharedClusterRole(role *rbac.ClusterRole) bool {
	if role.AggregationRule != nil || !slices.Contains([]string{"system:discovery", "system:basic-user", "system:public-info-viewer", "system:service-account-issuer-discovery"}, role.Name) {
		return false
	}
	for _, rule := range role.Rules {
		if len(rule.NonResourceURLs) > 0 {
			if len(rule.Resources) != 0 || !slices.Equal(rule.Verbs, []string{"get"}) {
				return false
			}
			for _, url := range rule.NonResourceURLs {
				if !slices.Contains([]string{"/api", "/api/*", "/apis", "/apis/*", "/healthz", "/livez", "/readyz", "/openapi", "/openapi/*", "/version", "/version/", "/.well-known/openid-configuration", "/.well-known/openid-configuration/", "/openid/v1/jwks", "/openid/v1/jwks/"}, url) {
					return false
				}
			}
			continue
		}
		if len(rule.APIGroups) != 1 || !slices.Equal(rule.Verbs, []string{"create"}) {
			return false
		}
		for _, resource := range rule.Resources {
			switch rule.APIGroups[0] + "/" + resource {
			case "authorization.k8s.io/selfsubjectaccessreviews", "authorization.k8s.io/selfsubjectrulesreviews", "authentication.k8s.io/selfsubjectreviews":
			default:
				return false
			}
		}
	}
	return true
}

func auditBindings(ctx context.Context, c rbacclient.RbacV1Interface, ns, sa string, expected map[string]bool) (rbacAudit, error) {
	var report rbacAudit
	actual := map[string]bool{}
	found := false
	addObject := func(kind string, meta metav1.ObjectMeta) error {
		if len(report.Objects) >= 128 || meta.UID == "" || meta.ResourceVersion == "" || meta.DeletionTimestamp != nil {
			return fmt.Errorf("invalid, deleting or excessive bound RBAC objects")
		}
		report.Objects = append(report.Objects, fmt.Sprintf("%s/%s/%s@%s:%s", kind, meta.Namespace, meta.Name, meta.UID, meta.ResourceVersion))
		return nil
	}
	handle := func(meta metav1.ObjectMeta, ref rbac.RoleRef, subjects []rbac.Subject) error {
		if !appliesToController(subjects, meta.Namespace, ns, sa) {
			return nil
		}
		if err := addObject("binding", meta); err != nil {
			return err
		}
		want, account := expectedBinding(ns, sa)
		if meta.Namespace == ns && meta.Name == sa && ref == want && slices.Equal(subjects, account) {
			found = true
			role, err := c.Roles(ns).Get(ctx, ref.Name, metav1.GetOptions{})
			if err != nil {
				return fmt.Errorf("controller Role unavailable: %w", err)
			}
			if err := addObject("Role", role.ObjectMeta); err != nil {
				return err
			}
			actual, err = expandRole(role.Rules)
			return err
		}
		if meta.Namespace == "" && ref.Kind == "ClusterRole" && ref.APIGroup == rbac.GroupName && ref.Name == meta.Name {
			role, err := c.ClusterRoles().Get(ctx, ref.Name, metav1.GetOptions{})
			if err != nil {
				return fmt.Errorf("shared ClusterRole unavailable: %w", err)
			}
			if err := addObject("ClusterRole", role.ObjectMeta); err != nil {
				return err
			}
			if sharedClusterRole(role) {
				return nil
			}
		}
		report.Unexpected = append(report.Unexpected, "binding/"+meta.Namespace+"/"+meta.Name+" -> "+ref.Kind+"/"+ref.Name)
		return nil
	}
	for _, cluster := range []bool{false, true} {
		opts := metav1.ListOptions{Limit: 128}
		for page := 0; ; page++ {
			if page >= 64 {
				return report, fmt.Errorf("binding inventory page budget exceeded")
			}
			if cluster {
				items, err := c.ClusterRoleBindings().List(ctx, opts)
				if err != nil {
					return report, fmt.Errorf("cannot list ClusterRoleBindings: %w", err)
				}
				for _, item := range items.Items {
					if err := handle(item.ObjectMeta, item.RoleRef, item.Subjects); err != nil {
						return report, err
					}
				}
				opts.Continue = items.Continue
			} else {
				items, err := c.RoleBindings(metav1.NamespaceAll).List(ctx, opts)
				if err != nil {
					return report, fmt.Errorf("cannot list RoleBindings: %w", err)
				}
				for _, item := range items.Items {
					if err := handle(item.ObjectMeta, item.RoleRef, item.Subjects); err != nil {
						return report, err
					}
				}
				opts.Continue = items.Continue
			}
			if opts.Continue == "" {
				break
			}
		}
	}
	if !found {
		report.Missing = append(report.Missing, "binding/"+ns+"/"+sa)
	}
	for grant := range expected {
		if !actual[grant] {
			report.Missing = append(report.Missing, grant)
		}
	}
	for grant := range actual {
		if !expected[grant] {
			report.Unexpected = append(report.Unexpected, grant)
		}
	}
	slices.Sort(report.Objects)
	slices.Sort(report.Missing)
	slices.Sort(report.Unexpected)
	return report, nil
}
