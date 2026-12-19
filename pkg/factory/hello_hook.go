package factory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	coreerrors "github.com/logoscore/logos-golang-module-core/pkg/errors"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

// Hello hook (docs: contracts/hello-hook.md). When a factory's build schema
// declares hello_hook on the schema or on a minion target, core calls
// factory.hello on session open, persisted-session claim, and (when rehello is
// true) rehello.

// CodeHelloHookFailed is returned when a HelloHook returns a non-protocol
// error.
const CodeHelloHookFailed = "hello_hook_failed"

// HelloHook handles factory.hello calls when a minion says hello.
//
// Returning a non-empty byte slice attaches those bytes as key 2 (data) on
// core's hello_response (must not exceed c.MaxDataBytes). Returning nil or an
// empty slice sends a plain hello_response with sid alone.
type HelloHook interface {
	OnHello(ctx context.Context, c HelloCall) ([]byte, error)
}

// HelloHookFunc adapts a function to HelloHook.
type HelloHookFunc func(ctx context.Context, c HelloCall) ([]byte, error)

// OnHello calls f.
func (f HelloHookFunc) OnHello(ctx context.Context, c HelloCall) ([]byte, error) {
	return f(ctx, c)
}

// HelloCall is one factory.hello invocation.
type HelloCall struct {
	protocol.FactoryHelloRequest
	transfers
}

// HasScope reports whether this call's api_token grants scope.
func (c HelloCall) HasScope(scope string) bool { return hasAPIScope(c.APIScopes, scope) }

// DoAPI sends an authenticated HTTP request to core using this call's lgf_
// api_token. Pass an optional deterministic Idempotency-Key (for example
// c.CallID+":1") for non-idempotent writes.
func (c HelloCall) DoAPI(ctx context.Context, method, path string, body io.Reader, contentType string, idempotencyKey ...string) (*http.Response, error) {
	return c.callAPI(ctx, c.APIToken, method, path, body, contentType, idempotencyKey...)
}

// GraphQL executes a GraphQL query or mutation against POST /api/v1/graphql
// using this call's lgf_ api_token.
func (c HelloCall) GraphQL(ctx context.Context, query string, variables map[string]any, out any, idempotencyKey ...string) error {
	return c.callGraphQL(ctx, c.APIToken, query, variables, out, idempotencyKey...)
}

// SessionRecord fetches the factory-complete session record via
// GET /api/factory/sessions/:session (requires session:read; available on
// claim and rehello).
func (c HelloCall) SessionRecord(ctx context.Context) (protocol.SessionRecord, error) {
	var rec protocol.SessionRecord
	err := c.fetchJSON(ctx, c.APIToken, "/api/factory/sessions/"+c.SessionID, &rec)
	return rec, err
}

// BuildRecord fetches the factory-complete build record via
// GET /api/factory/sessions/:session/build (requires build:read).
func (c HelloCall) BuildRecord(ctx context.Context) (protocol.BuildRecord, error) {
	var rec protocol.BuildRecord
	err := c.fetchJSON(ctx, c.APIToken, "/api/factory/sessions/"+c.SessionID+"/build", &rec)
	return rec, err
}

func checkHelloHook(schema protocol.BuildSchema, hook HelloHook) error {
	has := schema.HasHelloHook()
	switch {
	case has && hook == nil:
		return errors.New("the build schema declares hello_hook: HelloHook is required")
	case !has && hook != nil:
		return errors.New("HelloHook is for a build schema that declares hello_hook")
	}
	return nil
}

type helloRunner struct {
	schema protocol.BuildSchema
	hook   HelloHook
	tx     transfers
	slots  chan struct{}
	stop   context.Context
	logger func() *slog.Logger
}

func newHelloRunner(schema protocol.BuildSchema, hook HelloHook, tx transfers,
	slots chan struct{}, stop context.Context, logger func() *slog.Logger) *helloRunner {
	return &helloRunner{schema: schema, hook: hook, tx: tx, slots: slots, stop: stop, logger: logger}
}

func (h *helloRunner) acquire() error {
	if h.stop.Err() != nil {
		return coreerrors.New(protocol.CodeBusy, "the factory is stopping")
	}
	select {
	case h.slots <- struct{}{}:
		return nil
	default:
		return coreerrors.New(protocol.CodeBusy, "too many decisions in progress")
	}
}

func (h *helloRunner) release() { <-h.slots }

func (h *helloRunner) handleHello(ctx context.Context, raw json.RawMessage) (any, error) {
	var req protocol.FactoryHelloRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "invalid factory.hello request: "+err.Error())
	}
	if err := req.Validate(); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, err.Error())
	}
	target, ok := h.schema.Target(req.Target)
	if !ok {
		return nil, coreerrors.New(protocol.CodeValidationFailed, fmt.Sprintf("unknown target %q", req.Target))
	}
	decl := h.schema.TargetHelloHook(target)
	if decl == nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, fmt.Sprintf("target %q does not declare hello_hook", req.Target))
	}
	if req.Event == protocol.HelloHookEventRehello && !decl.Rehello {
		return nil, coreerrors.New(protocol.CodeValidationFailed, fmt.Sprintf("target %q hello_hook does not handle rehello", req.Target))
	}
	if h.hook == nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "factory has no hello hook")
	}
	if err := h.acquire(); err != nil {
		return nil, err
	}
	defer h.release()

	now := time.Now()
	remaining := req.Deadline.Sub(now)
	if remaining <= 0 {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "factory.hello call deadline has passed")
	}
	margin := min(decideMargin, remaining/4)
	callDeadline := req.Deadline.Add(-margin)
	callCtx, cancel := context.WithDeadline(ctx, callDeadline)
	defer cancel()

	var (
		data   []byte
		runErr error
	)
	call := HelloCall{
		FactoryHelloRequest: req,
		transfers:           h.tx,
	}
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				runErr = coreerrors.New(CodePanic, fmt.Sprintf("hello hook panicked: %v", rec))
				h.logger().Error("hello hook panicked", "event", req.Event, "session_id", req.SessionID, "call_id", req.CallID, "panic", rec)
			}
		}()
		data, runErr = h.hook.OnHello(callCtx, call)
	}()
	if runErr != nil {
		var ce *coreerrors.Error
		if errors.As(runErr, &ce) {
			return nil, ce
		}
		return nil, coreerrors.New(CodeHelloHookFailed, runErr.Error())
	}
	rep := protocol.FactoryHelloReply{Data: data}
	if err := rep.Validate(req.MaxDataBytes); err != nil {
		return nil, coreerrors.New(CodeInvalidHookReply, err.Error())
	}
	return rep, nil
}
