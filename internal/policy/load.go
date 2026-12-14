package policy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/3fsrf/3fs-reliability-fabric/api/v1alpha1"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	kyaml "k8s.io/apimachinery/pkg/util/yaml"
	strictjson "sigs.k8s.io/json"
	"sigs.k8s.io/yaml"
)

func LoadFile(path string) (model.Policy, error) {
	const maxBytes = 1 << 20
	file, err := os.Open(path)
	if err != nil {
		return model.Policy{}, err
	}
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err := errors.Join(err, file.Close()); err != nil {
		return model.Policy{}, err
	}
	if len(data) > maxBytes {
		return model.Policy{}, fmt.Errorf("policy exceeds 1 MiB")
	}
	reader := kyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	document, err := reader.Read()
	if err != nil {
		return model.Policy{}, err
	}
	if _, err := reader.Read(); err != io.EOF {
		return model.Policy{}, fmt.Errorf("expected one YAML policy document")
	}
	raw, err := yaml.YAMLToJSONStrict(document)
	if err != nil {
		return model.Policy{}, fmt.Errorf("invalid policy YAML: %w", err)
	}
	var value v1alpha1.StorageReliabilityPolicy
	if fields, err := strictjson.UnmarshalStrict(raw, &value); err != nil || len(fields) != 0 {
		return model.Policy{}, fmt.Errorf("invalid policy fields")
	}
	if value.APIVersion != v1alpha1.GroupVersion.String() || value.Kind != "StorageReliabilityPolicy" {
		return model.Policy{}, fmt.Errorf("unsupported policy kind or version")
	}
	var wire struct {
		Spec struct{ Guardrails, Recovery map[string]any }
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return model.Policy{}, err
	}
	for _, key := range []string{"maxAffectedChainRatio", "maxProjectedTargetUtilization", "requireApproval", "allowedActions"} {
		if wire.Spec.Guardrails[key] == nil {
			return model.Policy{}, fmt.Errorf("missing guardrail %s", key)
		}
	}
	if wire.Spec.Recovery["reserveProductionBandwidthPercent"] == nil {
		return model.Policy{}, fmt.Errorf("missing production bandwidth reservation")
	}
	return FromCRD(&value)
}
