package factory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	coreerrors "github.com/logoscore/logos-golang-module-core/pkg/errors"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

func helloHookTestSchema(rehello bool) protocol.BuildSchema {
	return protocol.BuildSchema{
		SchemaVersion: protocol.BuildSchemaV3,
		Version:       1,
		Channels: []protocol.BuildChannel{{
			ModuleName: "http",
			Num:        1,
			Versions:   []int{1},
			Kinds:      []protocol.BuildKind{{Kind: protocol.KindReverseCall}},
		}},
		HelloHook: &protocol.BuildHelloHook{
			Rehello:   rehello,
			Timeout:   "5s",
			APIScopes: []string{protocol.ScopeMachinesWrite, protocol.ScopeSessionRead, protocol.ScopeBuildRead},
		},
		Targets: []protocol.BuildTarget{
			{ID: "win", Format: protocol.FormatEXE, Platforms: []string{"windows/amd64"}},
			{ID: "ps1", Format: protocol.FormatPS1, Platforms: []string{"windows/any"}, HelloHook: &protocol.BuildHelloHook{Enabled: protocol.Bool(false)}},
		},
	}
}

func helloHookTestReq() protocol.FactoryHelloRequest {
	return protocol.FactoryHelloRequest{
		CallID:       "3f8a9c12-61b4-4d90-9c71-2a4e8b01f5d3",
		OperationID:  "6a1f3c0e-2d4b-4e8f-9a7c-5b3d1e0f2a9c",
		SessionID:    "1b4e28ba-2fa1-41d2-883f-0016d3cca427",
		BuildID:      "5b0c4f6e-8a1d-4c2b-9e7f-3d2a1b0c9e8f",
		Deadline:     time.Now().Add(5 * time.Second).UTC(),
		Event:        protocol.HelloHookEventOpen,
		Staged:       true,
		Target:       "win",
		Platform:     "windows/amd64",
		MaxDataBytes: 1024,
		Hello:        protocol.FactoryHelloInfo{OS: "windows", Arch: "amd64", Host: "WS-01"},
		APIToken:     "lgf_testtoken",
		APIScopes:    []string{protocol.ScopeMachinesRead, protocol.ScopeMachinesWrite, protocol.ScopeSessionRead, protocol.ScopeBuildRead},
	}
}

func TestCheckHelloHook(t *testing.T) {
	s := helloHookTestSchema(false)
	if err := checkHelloHook(s, nil); err == nil {
		t.Fatal("expected error when schema declares hello_hook but HelloHook is nil")
	}
	if err := checkHelloHook(s, HelloHookFunc(func(context.Context, HelloCall) ([]byte, error) { return nil, nil })); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	s.HelloHook = nil
	s.Targets[1].HelloHook = nil
	if err := checkHelloHook(s, HelloHookFunc(func(context.Context, HelloCall) ([]byte, error) { return nil, nil })); err == nil {
		t.Fatal("expected error when schema has no hello_hook but HelloHook is set")
	}
}

func TestHelloOnceAndAPIHelpers(t *testing.T) {
	var gotGQLAuth, gotIdem, gotSessPath, gotBuildPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/graphql":
			gotGQLAuth = r.Header.Get("Authorization")
			gotIdem = r.Header.Get("Idempotency-Key")
			_, _ = w.Write([]byte(`{"data":{"ok":true}}`))
		case "/api/factory/sessions/1b4e28ba-2fa1-41d2-883f-0016d3cca427":
			gotSessPath = r.URL.Path
			_ = json.NewEncoder(w).Encode(protocol.SessionRecord{SessionID: "1b4e28ba-2fa1-41d2-883f-0016d3cca427"})
		case "/api/factory/sessions/1b4e28ba-2fa1-41d2-883f-0016d3cca427/build":
			gotBuildPath = r.URL.Path
			_ = json.NewEncoder(w).Encode(protocol.BuildRecord{BuildID: "5b0c4f6e-8a1d-4c2b-9e7f-3d2a1b0c9e8f"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	hook := HelloHookFunc(func(ctx context.Context, c HelloCall) ([]byte, error) {
		if !c.HasScope(protocol.ScopeMachinesWrite) {
			t.Fatal("expected machines:write scope")
		}
		var out struct {
			OK bool `json:"ok"`
		}
		if err := c.GraphQL(ctx, "mutation { createMachine }", nil, &out, c.CallID+":1"); err != nil {
			return nil, err
		}
		if !out.OK {
			t.Fatal("graphql ok = false")
		}
		sess, err := c.SessionRecord(ctx)
		if err != nil || sess.SessionID != c.SessionID {
			t.Fatalf("SessionRecord: %+v, %v", sess, err)
		}
		bld, err := c.BuildRecord(ctx)
		if err != nil || bld.BuildID != c.BuildID {
			t.Fatalf("BuildRecord: %+v, %v", bld, err)
		}
		return []byte("boot-payload"), nil
	})

	rep, err := HelloOnce(context.Background(), helloHookTestSchema(false), hook, helloHookTestReq(), srv.Client(), srv.URL)
	if err != nil {
		t.Fatalf("HelloOnce: %v", err)
	}
	if !bytes.Equal(rep.Data, []byte("boot-payload")) {
		t.Fatalf("rep.Data = %q", rep.Data)
	}
	if gotGQLAuth != "Bearer lgf_testtoken" || gotIdem != "3f8a9c12-61b4-4d90-9c71-2a4e8b01f5d3:1" {
		t.Fatalf("auth=%q idem=%q", gotGQLAuth, gotIdem)
	}
	if gotSessPath == "" || gotBuildPath == "" {
		t.Fatalf("expected session & build endpoints to be hit: sess=%q build=%q", gotSessPath, gotBuildPath)
	}
}

func TestHelloRunnerValidationErrorsPanicAndBusy(t *testing.T) {
	schema := helloHookTestSchema(false)

	// Rehello refused when rehello: false.
	req := helloHookTestReq()
	req.Event = protocol.HelloHookEventRehello
	_, err := HelloOnce(context.Background(), schema, HelloHookFunc(func(context.Context, HelloCall) ([]byte, error) {
		return nil, nil
	}), req, nil, "")
	var ce *coreerrors.Error
	if !errors.As(err, &ce) || ce.Code != protocol.CodeValidationFailed {
		t.Fatalf("rehello error = %v, want validation_failed", err)
	}

	// Oversized reply -> CodeInvalidHookReply.
	req = helloHookTestReq()
	req.MaxDataBytes = 4
	_, err = HelloOnce(context.Background(), schema, HelloHookFunc(func(context.Context, HelloCall) ([]byte, error) {
		return []byte("too-long"), nil
	}), req, nil, "")
	if !errors.As(err, &ce) || ce.Code != CodeInvalidHookReply {
		t.Fatalf("oversized error = %v, want %s", err, CodeInvalidHookReply)
	}

	// Panic -> CodePanic.
	req = helloHookTestReq()
	_, err = HelloOnce(context.Background(), schema, HelloHookFunc(func(context.Context, HelloCall) ([]byte, error) {
		panic("boom")
	}), req, nil, "")
	if !errors.As(err, &ce) || ce.Code != CodePanic {
		t.Fatalf("panic error = %v, want %s", err, CodePanic)
	}

	// Busy when all decision slots are taken.
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	r := newHelloRunner(schema, HelloHookFunc(func(context.Context, HelloCall) ([]byte, error) {
		return nil, nil
	}), transfers{}, slots, context.Background(), func() *slog.Logger { return slog.New(slog.DiscardHandler) })
	raw, _ := json.Marshal(helloHookTestReq())
	_, err = r.handleHello(context.Background(), raw)
	if !errors.As(err, &ce) || ce.Code != protocol.CodeBusy {
		t.Fatalf("busy error = %v, want busy", err)
	}
}
