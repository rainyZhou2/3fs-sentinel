package cli

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"path/filepath"
	"reflect"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/graph"
	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/internal/planner"
	"github.com/spf13/cobra"
	strict "sigs.k8s.io/json"
)

const receiptVersion = "3fsrf-drill-precommit-v1"

type receiptStatement struct {
	Version        string    `json:"version"`
	PredictionHash string    `json:"predictionHash"`
	KeyHash        string    `json:"keyHash"`
	IssuedAt       time.Time `json:"issuedAt"`
}

type drillReceipt struct {
	Statement receiptStatement `json:"statement"`
	Signature []byte           `json:"signature"`
}

func readReceiptPEM(path, kind string) ([]byte, error) {
	data, err := readInput(path, 16<<10, kind == "PRIVATE KEY")
	if err != nil {
		return nil, err
	}
	block, rest := pem.Decode(data)
	if block == nil || block.Type != kind || len(block.Headers) > 0 || len(bytes.TrimSpace(rest)) != 0 || !bytes.HasPrefix(data, []byte("-----BEGIN "+kind+"-----")) {
		return nil, fmt.Errorf("expected one Ed25519 %s PEM block", kind)
	}
	return block.Bytes, nil
}

func readReceiptKey(path string) (ed25519.PublicKey, error) {
	der, err := readReceiptPEM(path, "PUBLIC KEY")
	if err != nil {
		return nil, err
	}
	key, err := x509.ParsePKIXPublicKey(der)
	public, ok := key.(ed25519.PublicKey)
	if err != nil || !ok {
		return nil, fmt.Errorf("expected PKIX Ed25519 receipt public key")
	}
	return public, nil
}

func receiptKeyHash(public ed25519.PublicKey) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256(public))
}

func signReceipt(path, digest string, record forecast, issuedAt time.Time) (drillReceipt, error) {
	var receipt drillReceipt
	if !record.Feasible || issuedAt.Before(record.PreparedAt) || !issuedAt.Before(record.ValidUntil) {
		return receipt, exit(4, fmt.Errorf("receipt requires a feasible, current forecast"))
	}
	der, err := readReceiptPEM(path, "PRIVATE KEY")
	if err != nil {
		return receipt, exit(2, err)
	}
	key, err := x509.ParsePKCS8PrivateKey(der)
	private, ok := key.(ed25519.PrivateKey)
	if err != nil || !ok {
		return receipt, exit(2, fmt.Errorf("expected PKCS#8 Ed25519 signing key"))
	}
	receipt.Statement = receiptStatement{Version: receiptVersion, PredictionHash: digest, KeyHash: receiptKeyHash(private.Public().(ed25519.PublicKey)), IssuedAt: issuedAt.UTC()}
	payload, err := json.Marshal(receipt.Statement)
	if err != nil {
		return receipt, exit(3, err)
	}
	receipt.Signature = ed25519.Sign(private, payload)
	return receipt, nil
}

func verifyReceipt(path, digest string, public ed25519.PublicKey, preparedAt, event time.Time) (receiptStatement, error) {
	var receipt drillReceipt
	raw, err := readInput(path, 16<<10, false)
	if err != nil {
		return receipt.Statement, exit(2, err)
	}
	issues, err := strict.UnmarshalStrict(raw, &receipt)
	s := receipt.Statement
	if err != nil || len(issues) > 0 || s.Version != receiptVersion || s.PredictionHash != digest || s.KeyHash != receiptKeyHash(public) || len(receipt.Signature) != ed25519.SignatureSize {
		return s, exit(3, fmt.Errorf("invalid receipt, forecast digest or signer"))
	}
	payload, err := json.Marshal(s)
	if err != nil || !ed25519.Verify(public, payload, receipt.Signature) {
		return s, exit(3, fmt.Errorf("invalid precommit receipt signature"))
	}
	if s.IssuedAt.Before(preparedAt) || !s.IssuedAt.Before(event) {
		return s, exit(4, fmt.Errorf("receipt must be issued after preparation and strictly before the event"))
	}
	return s, nil
}

func receiptCommand(policy *string) *cobra.Command {
	var dir, criteriaFile, key string
	cmd := &cobra.Command{Use: "receipt", Short: "Independently replay and sign a current v3 forecast before the event", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		criteria, err := readCriteria(criteriaFile)
		if err != nil {
			return exit(2, err)
		}
		if criteria.Version != "v3" || dir == "" {
			return exit(2, fmt.Errorf("expected v3 criteria and a drill directory"))
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), 3*time.Minute)
		defer cancel()
		s, m, p, g, err := loadGraph(filepath.Join(dir, "baseline"), *policy)
		if err != nil {
			return err
		}
		analysis, am, _, err := replayAnalysis(ctx, s, m, filepath.Join(dir, "analysis"))
		if err != nil {
			return err
		}
		if len(analysis.Input.Actions) != 1 || analysis.Candidate.Redirection == nil {
			return exit(4, fmt.Errorf("expected a single failure projection"))
		}
		record, digest, err := verifyPrediction(ctx, filepath.Join(dir, "prediction.json"), criteria, g, p, analysis, am.ContentHash)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return exit(4, err)
		}
		receipt, err := signReceipt(key, digest, record, time.Now().UTC())
		if err != nil {
			return err
		}
		if !time.Now().Before(record.ValidUntil) {
			return exit(4, fmt.Errorf("forecast expired during signing"))
		}
		return printJSON(cmd, receipt)
	}}
	cmd.Flags().StringVar(&dir, "drill", "", "directory produced by lab prepare")
	cmd.Flags().StringVar(&criteriaFile, "criteria", "", "independently approved v3 criteria")
	cmd.Flags().StringVar(&key, "signing-key", "", "auditor's owner-only Ed25519 PKCS#8 PEM file")
	for _, flag := range []string{"drill", "criteria", "signing-key"} {
		_ = cmd.MarkFlagRequired(flag)
	}
	return cmd
}

// The auditor and the evaluator replay the same binding and evidence checks.
func verifyPrediction(ctx context.Context, path string, criteria *drillCriteria, g *graph.Graph, p model.Policy, analysis *model.AnalysisBundle, analysisHash string) (forecast, string, error) {
	var rec forecast
	raw, err := readInput(path, 65536, false)
	if err != nil {
		return rec, "", exit(2, err)
	}
	version := "v1"
	if criteria != nil {
		version = criteria.Version
	}
	s := g.Snapshot()
	policyHash, err := model.CanonicalHash(p)
	if err != nil {
		return rec, "", exit(2, err)
	}
	if issues, err := strict.UnmarshalStrict(raw, &rec); err != nil || len(issues) > 0 || rec.Version != version || !reflect.DeepEqual(rec.Criteria, criteria) || rec.Action.Validate() != nil || rec.BaselineHash != analysis.SnapshotHash || rec.AnalysisHash != analysisHash || rec.PolicyHash != policyHash || rec.PolicyHash != analysis.PolicyHash || rec.Cluster != s.ClusterID || rec.SimulatorVersion != analysis.SimulatorVersion || len(analysis.Input.Actions) != 1 || !reflect.DeepEqual(rec.Action, analysis.Input.Actions[0]) || rec.Feasible != analysis.FeasibleByModel {
		return rec, "", exit(3, fmt.Errorf("prediction record differs from replay"))
	}
	deadline := planner.ValidUntil(s, p)
	if criteria != nil {
		deadline, err = verifyStage(ctx, "baseline", g, p, rec.BaselineHash, criteria.Release)
		if err != nil {
			return rec, "", err
		}
	}
	if rec.PreparedAt.Before(s.CreatedAt) || !rec.PreparedAt.Before(deadline) || !rec.ValidUntil.Equal(deadline) {
		return rec, "", exit(4, fmt.Errorf("prediction interval inconsistent with evidence"))
	}
	return rec, fmt.Sprintf("sha256:%x", sha256.Sum256(raw)), nil
}
