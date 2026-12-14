package httpserver

import (
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestScopedQueries(t *testing.T) {
	h := New(Config{TokenHash: sha256.Sum256([]byte("unit")), Leader: func() bool { return false }, LatestSnapshot: func(ctx context.Context, id string) (CaptureStatus, error) {
		return CaptureStatus{Hash: "id-" + id, SupportedRPCs: []string{"ListNodes"}}, nil
	}}).Handler()
	for _, c := range []struct {
		token, endpoint string
		status          int
	}{{"", "/capabilities", 401}, {"invalid", "/capabilities", 403}, {"unit", "/capabilities?cluster=second", 200}, {"unit", "/snapshot/export", 404}} {
		r := httptest.NewRequest(http.MethodGet, c.endpoint, nil)
		if c.token != "" {
			r.Header.Set("Authorization", "Bearer "+c.token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != c.status || w.Code == 200 && (!strings.Contains(w.Body.String(), "id-second") || !strings.Contains(w.Body.String(), `"chunkLevelVerified":false`) || !strings.Contains(w.Body.String(), `"supportedRpcs":["ListNodes"]`) || !strings.Contains(w.Body.String(), `"leader":false`)) {
			t.Error(w.Code, w.Body.String())
		}
	}
}
