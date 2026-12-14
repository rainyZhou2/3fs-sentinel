package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/3fsrf/3fs-reliability-fabric/internal/model"
	"github.com/3fsrf/3fs-reliability-fabric/pkg/artifact"
	"k8s.io/apimachinery/pkg/util/validation"
	strictjson "sigs.k8s.io/json"
)

type options struct {
	Limits                                 limits
	Endpoints                              [2]string
	TokenFile, CAFile, ServerName, Cluster string
}

func readFile(path string, limit int64, private bool) ([]byte, error) {
	stat, err := os.Stat(path)
	if err != nil || !stat.Mode().IsRegular() || stat.Size() < 1 || stat.Size() > limit || private && stat.Mode().Perm()&0037 != 0 {
		return nil, errors.New("invalid file or permissions")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !os.SameFile(info, stat) || info.Mode() != stat.Mode() {
		return nil, errors.Join(errors.New("file changed"), f.Close())
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	err = errors.Join(err, f.Close())
	if err != nil || int64(len(data)) != stat.Size() {
		return nil, errors.New("read failed")
	}
	return data, nil
}

func readToken(path string) (string, error) {
	data, err := readFile(path, 4096, true)
	token := strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r")
	if err != nil || len(token) < 32 || strings.IndexFunc(token, func(r rune) bool { return r < 33 || r > 126 }) != -1 {
		return "", errors.New("invalid_token_file")
	}
	return token, nil
}

func canonicalEndpoint(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Path != "" && u.Path != "/" || u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") || strings.HasSuffix(u.Host, ":") {
		return ""
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	} else if len(validation.IsDNS1123Subdomain(host)) != 0 {
		return ""
	}
	port := "443"
	if u.Port() != "" {
		n, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || n == 0 {
			return ""
		}
		port = strconv.FormatUint(n, 10)
	}
	return net.JoinHostPort(host, port)
}

func (o options) client() (*http.Client, error) {
	if err := o.Limits.validate(); err != nil {
		return nil, err
	}
	a, b := canonicalEndpoint(o.Endpoints[0]), canonicalEndpoint(o.Endpoints[1])
	if a == "" || b == "" || a == b {
		return nil, errors.New("two distinct HTTPS origins required")
	}
	if !utf8.ValidString(o.Cluster) || o.Cluster == "" || utf8.RuneCountInString(o.Cluster) > 128 || strings.TrimSpace(o.Cluster) != o.Cluster || strings.IndexFunc(o.Cluster, unicode.IsControl) >= 0 {
		return nil, errors.New("invalid cluster ID")
	}
	if o.ServerName != "" && len(validation.IsDNS1123Subdomain(o.ServerName)) != 0 {
		return nil, errors.New("invalid TLS name")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, ServerName: o.ServerName}
	if o.CAFile != "" {
		data, err := readFile(o.CAFile, 1<<20, false)
		cfg.RootCAs = x509.NewCertPool()
		if err != nil || !cfg.RootCAs.AppendCertsFromPEM(data) {
			return nil, errors.New("invalid CA file")
		}
	}
	transport := &http.Transport{TLSClientConfig: cfg, DisableCompression: true, MaxIdleConns: 2, MaxConnsPerHost: 2, IdleConnTimeout: 30 * time.Second, MaxResponseHeaderBytes: 32 << 10}
	return &http.Client{Transport: transport, Timeout: o.Limits.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

type capture struct {
	Hash               string   `json:"snapshotHash"`
	Policy             string   `json:"observationPolicyHash"`
	ConfigVersion      string   `json:"configVersion"`
	Complete           *bool    `json:"lastCaptureComplete"`
	Leader             *bool    `json:"leader"`
	ChunkLevelVerified *bool    `json:"chunkLevelVerified"`
	RPCs               []string `json:"supportedRpcs"`
	ExportEnabled      bool     `json:"exportEnabled"`
}

func (s *sample) get(ctx context.Context, client *http.Client, address, token string, out any) (http.Header, bool) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		s.Status, s.Fatal = "invalid_endpoint", true
		return nil, false
	}
	var peer atomic.Pointer[string]
	request = request.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(c httptrace.GotConnInfo) {
			id := fingerprint(c.Conn.RemoteAddr().String())
			peer.Store(&id)
		},
	}))
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Cache-Control", "no-cache")
	response, err := client.Do(request)
	if err != nil {
		var invalid *tls.CertificateVerificationError
		switch {
		case errors.As(err, &invalid):
			s.Status, s.Fatal = "tls_verification_failed", true
		case ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded):
			s.Status = "timeout"
		default:
			s.Status = "unreachable"
		}
		return nil, false
	}
	if id := peer.Load(); id != nil {
		if s.Peer != "" && s.Peer != *id {
			s.Status, s.Leader = "replica_changed_during_poll", nil
			if response.Body.Close() != nil {
				s.Status = "response_close_failed"
			}
			return nil, false
		}
		s.Peer = *id
	}
	if response.StatusCode != http.StatusOK {
		switch response.StatusCode {
		case 401, 403:
			s.Status, s.Fatal = "auth_failed", true
		case 404:
			s.Status = "snapshot_unavailable"
		case 429, 500, 502, 503, 504:
			s.Status = "http_" + strconv.Itoa(response.StatusCode)
		default:
			s.Status, s.Fatal = "unexpected_http_status", true
		}
		if response.Body.Close() != nil && !s.Fatal {
			s.Status = "response_close_failed"
		}
		return nil, false
	}
	limit := artifact.DefaultLimits().MaxManifestBytes
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if errors.Join(err, response.Body.Close()) != nil {
		s.Status = "response_interrupted"
		return nil, false
	}
	typ, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || typ != "application/json" || !utf8.Valid(data) || int64(len(data)) > limit {
		s.Status, s.Fatal = "invalid_response", true
		return nil, false
	}
	problems, err := strictjson.UnmarshalStrict(data, out)
	if err != nil || len(problems) > 0 {
		s.Status, s.Fatal = "invalid_json", true
		return nil, false
	}
	return response.Header, true
}

func headerBool(h http.Header, key string) (bool, bool) {
	v := h.Values(key)
	return len(v) == 1 && v[0] == "true", len(v) == 1 && (v[0] == "true" || v[0] == "false")
}

func validManifest(m artifact.Manifest, c capture, cluster string, now time.Time) bool {
	if m.Validate() != nil || m.APIVersion != model.SnapshotAPIVersion || m.ContentHash != c.Hash || m.ClusterID != cluster || m.ConfigVersion != c.ConfigVersion ||
		!m.SourceStart.Equal(m.SourceEnd) || m.CreatedAt.Before(m.SourceStart) || m.CreatedAt.After(now) {
		return false
	}
	m.ContentHash = ""
	hash, err := model.CanonicalHash(m)
	return err == nil && hash == c.Hash
}

func (o options) poll(ctx context.Context, client *http.Client, endpoint, token string) (s sample) {
	started := time.Now()
	defer func() { s.Elapsed = time.Since(started) }()
	base := strings.TrimSuffix(endpoint, "/")
	args := url.Values{"cluster": {o.Cluster}}
	var c capture
	h, ok := s.get(ctx, client, base+"/capabilities?"+args.Encode(), token, &c)
	if !ok {
		return s
	}
	lead, ok := headerBool(h, "X-3fsrf-Leader")
	if !ok || c.Leader == nil || *c.Leader != lead || c.Complete == nil || c.ChunkLevelVerified == nil || *c.ChunkLevelVerified || c.Policy != "" && !artifact.ValidHash(c.Policy) {
		s.Status, s.Fatal = "invalid_metadata", true
		return s
	}
	s.Leader, s.CaptureComplete = c.Leader, c.Complete
	if !*c.Complete && (c.Hash == "" || c.ConfigVersion == "unknown" || c.ConfigVersion == "") {
		s.Status = "capture_incomplete"
		return s
	}
	if _, err := model.CanonicalVersion(c.ConfigVersion); err != nil || !artifact.ValidHash(c.Hash) {
		s.Status, s.Fatal = "invalid_metadata", true
		return s
	}
	s.Hash, s.Version, s.Policy = c.Hash, c.ConfigVersion, c.Policy
	args.Set("hash", c.Hash)
	var m artifact.Manifest
	h, ok = s.get(ctx, client, base+"/snapshot/summary?"+args.Encode(), token, &m)
	if !ok {
		return s
	}
	now := time.Now()
	if !validManifest(m, c, o.Cluster, now) {
		s.Status, s.Fatal = "invalid_manifest", true
		return s
	}
	if *c.Complete && !m.Complete {
		s.Status, s.Fatal = "contradictory_capture", true
		return s
	}
	s.Observed, s.Created = &m.SourceStart, &m.CreatedAt
	current, leaderOK := headerBool(h, "X-3fsrf-Leader")
	stale, staleOK := headerBool(h, "X-3fsrf-Stale")
	age, err := strconv.ParseInt(h.Get("X-3fsrf-Age-Seconds"), 10, 64)
	if !leaderOK || !staleOK || len(h.Values("X-3fsrf-Age-Seconds")) != 1 || err != nil || age < 0 {
		s.Status, s.Fatal = "invalid_metadata", true
		return s
	}
	s.Age = &age
	switch {
	case current != lead:
		s.Status, s.Leader = "role_changed_during_poll", nil
	case !*c.Complete:
		s.Status = "capture_incomplete"
	case stale || age > int64(o.Limits.MaxAge/time.Second) || now.Sub(m.SourceStart) > o.Limits.MaxAge:
		s.Status = "stale"
	default:
		s.Status = "ok"
	}
	return s
}
