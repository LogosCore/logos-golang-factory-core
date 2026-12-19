package factory

import (
	"bytes"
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

// Dynamic command preparation (docs: contracts/dynamic-commands.md). When a
// factory's build schema allows loading commands (add: true) or prepares
// removals (remove_prepare: true), core calls factory.commands.prepare before
// sending CommandCtlItem to the minion.

// CodePrepareCommandsFailed is returned when a CommandPreparer returns a
// non-protocol error; core ends the load or unload task failed with the
// message.
const CodePrepareCommandsFailed = "prepare_commands_failed"

// CommandPreparer builds or validates dynamic command payloads for live
// sessions (factory.commands.prepare).
//
// Returning a byte slice of up to protocol.MaxPreparePayloadInline (16 KiB)
// sends it inline in the reply; returning a larger byte slice automatically
// uploads it to c.UploadURL and sets PayloadUploaded=true; returning nil or an
// empty slice sends no payload bytes (unless c.UploadPayload was called to
// stream a payload directly from an io.Reader).
type CommandPreparer interface {
	PrepareCommands(ctx context.Context, c PrepareCommandsCall) ([]byte, error)
}

// CommandPreparerFunc adapts a function to CommandPreparer.
type CommandPreparerFunc func(ctx context.Context, c PrepareCommandsCall) ([]byte, error)

// PrepareCommands calls f.
func (f CommandPreparerFunc) PrepareCommands(ctx context.Context, c PrepareCommandsCall) ([]byte, error) {
	return f(ctx, c)
}

// PrepareCommandsCall is one factory.commands.prepare call.
type PrepareCommandsCall struct {
	protocol.PrepareCommandsRequest
	transfers
	uploaded *bool
}

// UploadPayload streams body to UploadURL, spooling to determine Content-Length
// first. When UploadPayload succeeds, PrepareCommands should return (nil, nil).
func (c PrepareCommandsCall) UploadPayload(ctx context.Context, body io.Reader) error {
	f, n, _, err := spool(body, -1)
	if err != nil {
		return fmt.Errorf("upload payload: %w", err)
	}
	defer unspool(f)
	if err := c.putRawPayload(ctx, f, n); err != nil {
		return err
	}
	if c.uploaded != nil {
		*c.uploaded = true
	}
	return nil
}

func (c PrepareCommandsCall) putRawPayload(ctx context.Context, body io.Reader, n int64) error {
	h := http.Header{"Content-Type": {"application/octet-stream"}}
	resp, err := c.put(ctx, c.UploadURL, body, n, h)
	if err != nil {
		return fmt.Errorf("upload payload: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("upload payload: %w", refusal(resp))
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

func checkCommandPreparer(schema protocol.BuildSchema, prep CommandPreparer) error {
	needs := schema.NeedsCommandPreparer()
	switch {
	case needs && prep == nil:
		return errors.New("the build schema declares dynamic commands that call the factory (add or remove_prepare): CommandPreparer is required")
	case !needs && prep != nil:
		return errors.New("CommandPreparer is for a build schema with dynamic commands (add or remove_prepare)")
	}
	return nil
}

type prepareRunner struct {
	schema protocol.BuildSchema
	prep   CommandPreparer
	tx     transfers
	slots  chan struct{}
	stop   context.Context
	logger func() *slog.Logger
}

func newPrepareRunner(schema protocol.BuildSchema, prep CommandPreparer, tx transfers,
	slots chan struct{}, stop context.Context, logger func() *slog.Logger) *prepareRunner {
	return &prepareRunner{schema: schema, prep: prep, tx: tx, slots: slots, stop: stop, logger: logger}
}

func (p *prepareRunner) acquire() error {
	if p.stop.Err() != nil {
		return coreerrors.New(protocol.CodeBusy, "the factory is stopping")
	}
	select {
	case p.slots <- struct{}{}:
		return nil
	default:
		return coreerrors.New(protocol.CodeBusy, "too many decisions in progress")
	}
}

func (p *prepareRunner) release() { <-p.slots }

func (p *prepareRunner) handlePrepare(ctx context.Context, raw json.RawMessage) (any, error) {
	var req protocol.PrepareCommandsRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "invalid commands.prepare request: "+err.Error())
	}
	if err := req.ValidateFor(p.schema); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, err.Error())
	}
	if p.prep == nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "factory has no command preparer")
	}
	if err := p.acquire(); err != nil {
		return nil, err
	}
	defer p.release()

	callDeadline := req.Deadline.Add(-decideMargin)
	if !time.Now().Before(callDeadline) {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "commands.prepare call deadline has passed")
	}
	callCtx, cancel := context.WithDeadline(ctx, callDeadline)
	defer cancel()

	var (
		payload  []byte
		uploaded bool
		runErr   error
	)
	call := PrepareCommandsCall{
		PrepareCommandsRequest: req,
		transfers:              p.tx,
		uploaded:               &uploaded,
	}
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				runErr = coreerrors.New(CodePanic, fmt.Sprintf("command preparer panicked: %v", rec))
				p.logger().Error("command preparer panicked", "action", req.Action, "commands", req.Commands, "task_id", req.TaskID, "panic", rec)
			}
		}()
		payload, runErr = p.prep.PrepareCommands(callCtx, call)
	}()
	if runErr != nil {
		var ce *coreerrors.Error
		if errors.As(runErr, &ce) {
			return nil, ce
		}
		return nil, coreerrors.New(CodePrepareCommandsFailed, runErr.Error())
	}

	var rep protocol.PrepareCommandsReply
	switch {
	case uploaded && len(payload) > 0:
		return nil, coreerrors.New(CodeInvalidHookReply, "command preparer both uploaded a payload and returned inline bytes")
	case uploaded:
		rep.PayloadUploaded = true
	case len(payload) > protocol.MaxPreparePayloadInline:
		if err := call.putRawPayload(callCtx, bytes.NewReader(payload), int64(len(payload))); err != nil {
			return nil, coreerrors.New(CodePrepareCommandsFailed, err.Error())
		}
		rep.PayloadUploaded = true
	case len(payload) > 0:
		rep.Payload = payload
	}
	if err := rep.Validate(); err != nil {
		return nil, coreerrors.New(CodeInvalidHookReply, err.Error())
	}
	return rep, nil
}
