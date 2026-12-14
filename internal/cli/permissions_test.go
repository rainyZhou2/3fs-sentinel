package cli

import (
	"testing"
)

func TestPermissionInputs(t *testing.T) {
	for _, args := range [][]string{{}, {"--namespace", "default", "--service-account", "reader"}, {"--namespace", "-", "--service-account", "sa", "--kubeconfig", "missing"}, {"--service-account", "bad/name", "--namespace", "default", "--kubeconfig", "missing"}, {"--service-account", "sa", "--namespace", "default", "--kubeconfig", "missing", "--secret", "repeat", "--secret", "repeat"}} {
		runCLI(t, 2, append([]string{"lab", "permissions"}, args...)...)
	}
}
