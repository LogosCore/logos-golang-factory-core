package factory

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/logoscore/logos-golang-protocol/protocol"
)

func TestTaskAPIGraphQLAndSessionBuild(t *testing.T) {
	taskID := protocol.NewID()
	sessID := protocol.NewID()
	buildID := protocol.NewID()
	opID := protocol.NewID()

	var gotAuth, gotIdem string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotIdem = r.Header.Get("Idempotency-Key")
		switch r.URL.Path {
		case "/api/v1/graphql":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"createMachine": map[string]any{"id": "machine-1"}},
			})
		case "/api/factory/tasks/" + taskID + "/session":
			_ = json.NewEncoder(w).Encode(protocol.SessionRecord{
				SessionID:   sessID,
				Number:      7,
				OperationID: opID,
				BuildID:     buildID,
			})
		case "/api/factory/tasks/" + taskID + "/build":
			_ = json.NewEncoder(w).Encode(protocol.BuildRecord{
				BuildID:       buildID,
				Target:        "linux",
				Platform:      "linux/amd64",
				SchemaVersion: 1,
				BuildDeleted:  true,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tr := transfers{http: srv.Client(), core: srv.URL}
	call := PostprocessCall{
		PostprocessRequest: protocol.PostprocessRequest{
			TaskID:      taskID,
			OperationID: opID,
			SessionID:   sessID,
			BuildID:     buildID,
			Deadline:    time.Now().Add(time.Minute),
			Command:     "scan",
			Target:      "linux",
			Platform:    "linux/amd64",
			OS:          "linux",
			UploadURL:   "/api/factory/tasks/" + taskID + "/files?sig=1",
			APIToken:    "lgf_secret_1",
			APIScopes:   []string{protocol.ScopeSessionRead, protocol.ScopeBuildRead, protocol.ScopeMachinesRead, protocol.ScopeMachinesWrite},
			Result:      protocol.PostprocessInput{OK: true},
		},
		transfers: tr,
	}

	if !call.HasScope(protocol.ScopeMachinesWrite) || call.HasScope(protocol.ScopeWikiWrite) {
		t.Fatalf("unexpected HasScope results on %v", call.APIScopes)
	}

	var gqlOut struct {
		CreateMachine struct {
			ID string `json:"id"`
		} `json:"createMachine"`
	}
	err := call.GraphQL(context.Background(), `mutation { createMachine { id } }`, map[string]any{"name": "box1"}, &gqlOut, taskID+":post:1")
	if err != nil {
		t.Fatalf("GraphQL failed: %v", err)
	}
	if gotAuth != "Bearer lgf_secret_1" || gotIdem != taskID+":post:1" || gqlOut.CreateMachine.ID != "machine-1" {
		t.Fatalf("auth=%q idem=%q out=%+v", gotAuth, gotIdem, gqlOut)
	}

	sess, err := call.SessionRecord(context.Background())
	if err != nil || sess.Number != 7 {
		t.Fatalf("SessionRecord: %+v, err=%v", sess, err)
	}
	bld, err := call.BuildRecord(context.Background())
	if err != nil || !bld.BuildDeleted || bld.BuildID != buildID {
		t.Fatalf("BuildRecord: %+v, err=%v", bld, err)
	}

	// Token holder updates on CommandTask (simulating output reply refresh).
	cmdTask := &CommandTask{
		FactoryCommandRequest: protocol.FactoryCommandRequest{
			TaskID:    taskID,
			APIToken:  "lgf_initial",
			APIScopes: []string{protocol.ScopeWikiWrite},
		},
		transfers: tr,
		token:     newTokenHolder("lgf_initial"),
	}
	cmdTask.token.set("lgf_refreshed")
	if cmdTask.CurrentAPIToken() != "lgf_refreshed" {
		t.Fatalf("CurrentAPIToken = %q", cmdTask.CurrentAPIToken())
	}
}
