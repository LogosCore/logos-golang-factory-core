package factory

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/logoscore/logos-golang-protocol/protocol"
)

func TestEnrichSessionMachine(t *testing.T) {
	taskID := protocol.NewID()
	sessID := protocol.NewID()
	opID := protocol.NewID()

	var (
		gotIdem string
		gotVars map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotIdem = r.Header.Get("Idempotency-Key")
		var body struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		gotVars = body.Variables
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"enrichSessionMachine": map[string]any{
					"id":       "machine-42",
					"rev":      3,
					"hostname": "web-01",
					"os":       "linux",
					"interfaces": []map[string]any{
						{"name": "eth0", "mac": "aa:bb:cc:dd:ee:ff", "addresses": []string{"10.0.1.5/24"}},
					},
					"routes": []map[string]any{
						{"destination": "0.0.0.0/0", "gateway": "10.0.1.1", "interface": "eth0"},
					},
					"logins": []map[string]any{
						{"user": "alice", "from": "10.0.1.50", "tty": "pts/0", "lastSeen": "2026-12-31 18:00 UTC", "count": 1},
					},
				},
			},
		})
	}))
	defer srv.Close()

	tr := transfers{http: srv.Client(), core: srv.URL}
	call := PostprocessCall{
		PostprocessRequest: protocol.PostprocessRequest{
			TaskID:      taskID,
			OperationID: opID,
			SessionID:   sessID,
			Deadline:    time.Now().Add(time.Minute),
			Command:     "ifaces",
			APIToken:    "lgf_tok",
			APIScopes:   []string{protocol.ScopeMachinesRead, protocol.ScopeMachinesWrite},
		},
		transfers: tr,
	}

	got, err := call.EnrichSessionMachine(context.Background(), MachineEnrichment{
		Interfaces: []MachineInterface{
			{Name: "eth0", MAC: "aa:bb:cc:dd:ee:ff", Addresses: []string{"10.0.1.5/24"}},
		},
	})
	if err != nil {
		t.Fatalf("EnrichSessionMachine: %v", err)
	}
	if got.ID != "machine-42" || got.Rev != 3 || len(got.Interfaces) != 1 || got.Interfaces[0].Name != "eth0" {
		t.Fatalf("unexpected enriched machine: %+v", got)
	}
	if gotIdem != taskID+":postprocess:enrich-machine" {
		t.Fatalf("expected default idempotency key, got %q", gotIdem)
	}
	if gotVars["sessionId"] != sessID {
		t.Fatalf("expected sessionId %q, got %v", sessID, gotVars["sessionId"])
	}

	// Missing machines:write scope returns a clear local error without hitting core.
	noScope := call
	noScope.APIScopes = []string{protocol.ScopeMachinesRead}
	if _, err := noScope.EnrichSessionMachine(context.Background(), MachineEnrichment{Hostname: "x"}); err == nil || !strings.Contains(err.Error(), "machines:write") {
		t.Fatalf("expected missing machines:write error, got %v", err)
	}
}
