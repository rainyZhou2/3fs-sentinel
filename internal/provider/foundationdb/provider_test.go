package foundationdb

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
)

func statusFixture(t *testing.T, body string) Provider {
	t.Helper()
	dir := t.TempDir()
	p := Provider{Binary: filepath.Join(dir, "fdbcli"), ClusterFile: filepath.Join(dir, "fdb.cluster")}
	if err := os.WriteFile(p.Binary, []byte("#!/bin/sh\n"+body+"\n"), 0500); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.ClusterFile, []byte("opaque-fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestOfflinePreflight(t *testing.T) {
	t.Setenv("FDB_TLS_PASSWORD", "private-environment")
	p := statusFixture(t, `[ "$#" = 1 ] && [ "$1" = --version ] && [ -z "$FDB_TLS_PASSWORD" ] || exit 2
printf '%s\n' 'FoundationDB CLI local (v7.3.0)'`)
	if err := Preflight(t.Context(), p.Binary); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{
		"printf private-loader-error >&2; exit 127",
		"printf private-version-output",
		"printf 'FoundationDB CLI %5000s' private-version-output",
		"exit 0",
	} {
		p := statusFixture(t, body)
		if err := Preflight(t.Context(), p.Binary); err == nil || strings.Contains(err.Error(), "private-") {
			t.Fatal("unexpected success or exposed output", err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	p = statusFixture(t, "while :; do :; done")
	if err := Preflight(ctx, p.Binary); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestStatusOnlyCommand(t *testing.T) {
	t.Setenv("CONTROLLER_ONLY", "not-for-child")
	t.Setenv("FDB_TLS_CA_FILE", "/certs/ca")
	p := statusFixture(t, `[ "$#" = 4 ] && [ "$1" = --exec ] && [ "$2" = "status json" ] && [ "$3" = -C ] && [ -r "$4" ] || exit 1
[ -z "$CONTROLLER_ONLY" ] && [ "$FDB_TLS_CA_FILE" = /certs/ca ] || exit 2
printf '%s' '{"client":{"database_status":{"available":true,"healthy":true}}}'`)
	f, err := p.Collect(t.Context(), model.CollectInput{ClusterID: "ignored"})
	if err != nil || !f.Complete || len(f.Paths) != 1 || f.Paths[0].State != "Healthy" || f.Paths[0].Quality.Source != "foundationdb/status-json" {
		t.Fatal(f, err)
	}
	if err := os.Chmod(p.Binary, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Collect(t.Context(), model.CollectInput{}); err == nil {
		t.Fatal("changed permissions ignored")
	}
}

func TestInstallationPreflight(t *testing.T) {
	for name, alter := range map[string]func(*Provider) error{
		"relative":               func(p *Provider) error { p.Binary = "fdbcli"; return nil },
		"missing":                func(p *Provider) error { p.Binary += ".missing"; return nil },
		"directory":              func(p *Provider) error { p.Binary = filepath.Dir(p.Binary); return nil },
		"not executable":         func(p *Provider) error { return os.Chmod(p.Binary, 0400) },
		"writable":               func(p *Provider) error { return os.Chmod(p.Binary, 0770) },
		"writable directory":     func(p *Provider) error { return os.Chmod(filepath.Dir(p.Binary), 0770) },
		"symlink":                func(p *Provider) error { path := p.Binary; p.Binary += ".link"; return os.Symlink(path, p.Binary) },
		"public credentials":     func(p *Provider) error { return os.Chmod(p.ClusterFile, 0644) },
		"unreadable credentials": func(p *Provider) error { return os.Chmod(p.ClusterFile, 0200) },
		"empty credentials":      func(p *Provider) error { return os.Truncate(p.ClusterFile, 0) },
		"linked credentials": func(p *Provider) error {
			path := p.ClusterFile
			p.ClusterFile += ".link"
			return os.Symlink(path, p.ClusterFile)
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := statusFixture(t, `printf '%s' '{"client":{"database_status":{"available":true,"healthy":true}}}'`)
			if err := alter(&p); err != nil {
				t.Fatal(err)
			}
			if _, err := p.Collect(t.Context(), model.CollectInput{}); err == nil {
				t.Fatal("invalid installation accepted")
			}
		})
	}
}

func TestStatusTimeoutAndErrorPrivacy(t *testing.T) {
	p := statusFixture(t, "while :; do :; done")
	p.Timeout = 25 * time.Millisecond
	if _, err := p.Collect(t.Context(), model.CollectInput{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Collect(ctx, model.CollectInput{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, body := range []string{
		"printf private-command-output >&2; exit 1",
		"printf '%70000s' private-command-output >&2",
		"printf private-command-output",
	} {
		p := statusFixture(t, body)
		if _, err := p.Collect(t.Context(), model.CollectInput{}); err == nil || strings.Contains(err.Error(), "private-command-output") {
			t.Fatal("unexpected status or exposed output", err)
		}
	}
}
