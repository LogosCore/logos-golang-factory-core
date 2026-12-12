package factory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"time"

	coreerrors "github.com/logoscore/logos-golang-module-core/pkg/errors"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

// Task processing hooks (docs: contracts/task-processing.md). A command of
// the build schema may declare Preprocess and/or Postprocess (and optional
// WireParams with Preprocess): core calls the factory before queuing the task
// for the minion (factory.preprocess) and/or once the minion's done part
// arrives (factory.postprocess).

// Error codes returned for hook failures; core ends the task failed with the
// message (CodePanic too for a hook that panics).
const (
	CodePreprocessFailed  = "preprocess_failed"
	CodePostprocessFailed = "postprocess_failed"
	CodeInvalidHookReply  = "invalid_hook_reply"
)

// Preprocessor prepares a command's wire args and files before core queues
// the task for the minion.
type Preprocessor interface {
	Preprocess(ctx context.Context, c PreprocessCall) (PreprocessResult, error)
}

// PreprocessorFunc adapts a function to Preprocessor.
type PreprocessorFunc func(ctx context.Context, c PreprocessCall) (PreprocessResult, error)

// Preprocess calls f.
func (f PreprocessorFunc) Preprocess(ctx context.Context, c PreprocessCall) (PreprocessResult, error) {
	return f(ctx, c)
}

// Postprocessor turns what the minion returned on a task's done part into the
// task's final status, output, data and files.
type Postprocessor interface {
	Postprocess(ctx context.Context, c PostprocessCall) (PostprocessResult, error)
}

// PostprocessorFunc adapts a function to Postprocessor.
type PostprocessorFunc func(ctx context.Context, c PostprocessCall) (PostprocessResult, error)

// Postprocess calls f.
func (f PostprocessorFunc) Postprocess(ctx context.Context, c PostprocessCall) (PostprocessResult, error) {
	return f(ctx, c)
}

// PreprocessCall is one factory.preprocess call, with helpers for reading
// input files and credentials and uploading packed files for the task.
type PreprocessCall struct {
	protocol.PreprocessRequest
	transfers
}

// File returns the input file named by the file param key, if present.
func (c PreprocessCall) File(key string) (protocol.BuildFile, bool) {
	id, ok := c.Args[key].(string)
	if !ok || id == "" {
		return protocol.BuildFile{}, false
	}
	f, ok := c.Files[id]
	return f, ok
}

// Credential returns the resolved credential named by the credential param key.
func (c PreprocessCall) Credential(key string) (protocol.Credential, bool) {
	id, ok := c.Args[key].(string)
	if !ok || id == "" {
		return protocol.Credential{}, false
	}
	cred, ok := c.Credentials[id]
	return cred, ok
}

// CredentialList returns the resolved credentials named by the
// credential_list param key, in order.
func (c PreprocessCall) CredentialList(key string) []protocol.Credential {
	raw, ok := c.Args[key].([]any)
	if !ok || len(raw) == 0 {
		return nil
	}
	out := make([]protocol.Credential, 0, len(raw))
	for _, item := range raw {
		if id, ok := item.(string); ok {
			if cred, exists := c.Credentials[id]; exists {
				out = append(out, cred)
			}
		}
	}
	return out
}

// StringList returns the strings of a string_list or enum_list param.
func (c PreprocessCall) StringList(key string) ([]string, bool) {
	switch v := c.Args[key].(type) {
	case []string:
		return slices.Clone(v), true
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			s, ok := item.(string)
			if !ok {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	default:
		return nil, false
	}
}

// ReadFile fetches an input file from core, checking its size and SHA-256.
func (c PreprocessCall) ReadFile(ctx context.Context, f protocol.BuildFile) ([]byte, error) {
	return c.readFile(ctx, f)
}

// Download saves an input file to path, checking its size and SHA-256.
func (c PreprocessCall) Download(ctx context.Context, f protocol.BuildFile, path string) error {
	return c.download(ctx, f, path)
}

// PutFile uploads a file for the task at UploadURL; its ID may be named by a
// file param in PreprocessResult.Args.
func (c PreprocessCall) PutFile(ctx context.Context, name, mediaType string, body io.Reader) (protocol.BuildFile, error) {
	return c.putTaskFile(ctx, c.UploadURL, name, mediaType, body)
}

// HasScope reports whether the task token grants scope.
func (c PreprocessCall) HasScope(scope string) bool { return hasAPIScope(c.APIScopes, scope) }

// DoAPI sends an authenticated HTTP request to core using the task's api_token.
func (c PreprocessCall) DoAPI(ctx context.Context, method, path string, body io.Reader, contentType string, idempotencyKey ...string) (*http.Response, error) {
	return c.callAPI(ctx, c.APIToken, method, path, body, contentType, idempotencyKey...)
}

// GraphQL runs a GraphQL query or mutation against core using the task's api_token.
func (c PreprocessCall) GraphQL(ctx context.Context, query string, variables map[string]any, out any, idempotencyKey ...string) error {
	return c.callGraphQL(ctx, c.APIToken, query, variables, out, idempotencyKey...)
}

// SessionRecord fetches the task's session record (requires session:read).
func (c PreprocessCall) SessionRecord(ctx context.Context) (protocol.SessionRecord, error) {
	return c.fetchSessionRecord(ctx, c.TaskID, c.APIToken)
}

// BuildRecord fetches the session's build record or deleted-build snapshot (requires build:read).
func (c PreprocessCall) BuildRecord(ctx context.Context) (protocol.BuildRecord, error) {
	return c.fetchBuildRecord(ctx, c.TaskID, c.APIToken)
}

// PreprocessResult is a Preprocessor's answer: wire args for the minion and
// optional ctx bytes kept in core for Postprocess.
type PreprocessResult struct {
	Args     map[string]any
	ctx      any
	ctxBytes []byte
	ctxSet   bool
}

// WithCtx marshals v as JSON into the ctx bytes core keeps for Postprocess.
func (r PreprocessResult) WithCtx(v any) PreprocessResult {
	r.ctx = v
	r.ctxBytes = nil
	r.ctxSet = true
	return r
}

// WithCtxBytes sets raw ctx bytes core keeps for Postprocess.
func (r PreprocessResult) WithCtxBytes(b []byte) PreprocessResult {
	r.ctx = nil
	r.ctxBytes = slices.Clone(b)
	r.ctxSet = true
	return r
}

func (r PreprocessResult) wire() (protocol.PreprocessReply, error) {
	rep := protocol.PreprocessReply{Args: r.Args}
	if r.ctxSet {
		if r.ctxBytes != nil {
			rep.Ctx = r.ctxBytes
		} else if r.ctx != nil {
			b, err := json.Marshal(r.ctx)
			if err != nil {
				return protocol.PreprocessReply{}, fmt.Errorf("encode ctx: %w", err)
			}
			rep.Ctx = b
		}
	}
	return rep, nil
}

// PostprocessCall is one factory.postprocess call, with helpers for reading
// ctx, output, data and files and uploading result files.
type PostprocessCall struct {
	protocol.PostprocessRequest
	transfers
}

// ReadCtx decodes the ctx bytes Preprocess left on the task into v as JSON.
func (c PostprocessCall) ReadCtx(v any) error {
	if len(c.Ctx) == 0 {
		return nil
	}
	if err := json.Unmarshal(c.Ctx, v); err != nil {
		return fmt.Errorf("the task's ctx: %w", err)
	}
	return nil
}

// Out returns the minion's raw output bytes: inline, or fetched from OutURL.
func (c PostprocessCall) Out(ctx context.Context) ([]byte, error) {
	if c.Result.OutURL == "" {
		return c.Result.Out, nil
	}
	b, err := c.get(ctx, c.Result.OutURL, maxEndBytes)
	if err != nil {
		return nil, fmt.Errorf("result out: %w", err)
	}
	return b, nil
}

// Data returns the minion's data as JSON: inline, or fetched from DataURL.
func (c PostprocessCall) Data(ctx context.Context) (json.RawMessage, error) {
	if c.Result.DataURL == "" {
		return c.Result.Data, nil
	}
	b, err := c.get(ctx, c.Result.DataURL, maxEndBytes)
	if err != nil {
		return nil, fmt.Errorf("result data: %w", err)
	}
	if !json.Valid(b) {
		return nil, errors.New("result data: core's is not valid JSON")
	}
	return b, nil
}

// ReadFile fetches a file from Result.Files, checking its size and SHA-256.
func (c PostprocessCall) ReadFile(ctx context.Context, f protocol.BuildFile) ([]byte, error) {
	return c.readFile(ctx, f)
}

// Download saves a file from Result.Files to path, checking its size and
// SHA-256.
func (c PostprocessCall) Download(ctx context.Context, f protocol.BuildFile, path string) error {
	return c.download(ctx, f, path)
}

// PutFile uploads a file for the task at UploadURL; its ID may be passed to
// PostprocessResult.WithFiles.
func (c PostprocessCall) PutFile(ctx context.Context, name, mediaType string, body io.Reader) (protocol.BuildFile, error) {
	return c.putTaskFile(ctx, c.UploadURL, name, mediaType, body)
}

// HasScope reports whether the task token grants scope.
func (c PostprocessCall) HasScope(scope string) bool { return hasAPIScope(c.APIScopes, scope) }

// DoAPI sends an authenticated HTTP request to core using the task's api_token.
func (c PostprocessCall) DoAPI(ctx context.Context, method, path string, body io.Reader, contentType string, idempotencyKey ...string) (*http.Response, error) {
	return c.callAPI(ctx, c.APIToken, method, path, body, contentType, idempotencyKey...)
}

// GraphQL runs a GraphQL query or mutation against core using the task's api_token.
func (c PostprocessCall) GraphQL(ctx context.Context, query string, variables map[string]any, out any, idempotencyKey ...string) error {
	return c.callGraphQL(ctx, c.APIToken, query, variables, out, idempotencyKey...)
}

// SessionRecord fetches the task's session record (requires session:read).
func (c PostprocessCall) SessionRecord(ctx context.Context) (protocol.SessionRecord, error) {
	return c.fetchSessionRecord(ctx, c.TaskID, c.APIToken)
}

// BuildRecord fetches the session's build record or deleted-build snapshot (requires build:read).
func (c PostprocessCall) BuildRecord(ctx context.Context) (protocol.BuildRecord, error) {
	return c.fetchBuildRecord(ctx, c.TaskID, c.APIToken)
}

// PostprocessResult is a Postprocessor's answer. Any field not set or cleared
// leaves the minion's corresponding value untouched.
type PostprocessResult struct {
	OK        bool
	Err       string
	exit      *int64
	clearExit bool
	out       []byte
	outSet    bool
	clearOut  bool
	data      any
	dataSet   bool
	clearData bool
	files     *[]string
}

// PostprocessOK starts an ok PostprocessResult.
func PostprocessOK() PostprocessResult { return PostprocessResult{OK: true} }

// PostprocessFail starts a failed (ok: false) PostprocessResult with err.
func PostprocessFail(err string) PostprocessResult { return PostprocessResult{OK: false, Err: err} }

// PostprocessPass starts a PostprocessResult keeping the minion's ok and err.
func PostprocessPass(in protocol.PostprocessInput) PostprocessResult {
	if in.OK {
		return PostprocessOK()
	}
	return PostprocessFail(in.Err)
}

// WithExit sets the finished task's exit code.
func (r PostprocessResult) WithExit(code int64) PostprocessResult {
	r.exit = &code
	r.clearExit = false
	return r
}

// ClearExit drops any exit code the minion sent.
func (r PostprocessResult) ClearExit() PostprocessResult {
	r.exit = nil
	r.clearExit = true
	return r
}

// WithOut replaces the task's output with b (auto-staged via UploadURL when
// larger than protocol.MaxProcessInline).
func (r PostprocessResult) WithOut(b []byte) PostprocessResult {
	r.out = slices.Clone(b)
	r.outSet = true
	r.clearOut = false
	return r
}

// ClearOut drops the minion's raw output, leaving none.
func (r PostprocessResult) ClearOut() PostprocessResult {
	r.out = nil
	r.outSet = false
	r.clearOut = true
	return r
}

// WithData replaces the task's structured data with v (encoded as a JSON
// object, auto-staged via UploadURL when larger than protocol.MaxProcessInline).
func (r PostprocessResult) WithData(v any) PostprocessResult {
	r.data = v
	r.dataSet = true
	r.clearData = false
	return r
}

// ClearData drops the minion's structured data, leaving none.
func (r PostprocessResult) ClearData() PostprocessResult {
	r.data = nil
	r.dataSet = false
	r.clearData = true
	return r
}

// WithFiles sets the task's result files to the given BuildFiles' IDs.
func (r PostprocessResult) WithFiles(files ...protocol.BuildFile) PostprocessResult {
	ids := make([]string, len(files))
	for i, f := range files {
		ids[i] = f.ID
	}
	r.files = &ids
	return r
}

// WithFileIDs sets the task's result files to ids.
func (r PostprocessResult) WithFileIDs(ids ...string) PostprocessResult {
	cp := slices.Clone(ids)
	if cp == nil {
		cp = []string{}
	}
	r.files = &cp
	return r
}

// ClearFiles drops all result files from the task.
func (r PostprocessResult) ClearFiles() PostprocessResult {
	empty := []string{}
	r.files = &empty
	return r
}

func (r PostprocessResult) wire(ctx context.Context, tx transfers, uploadURL string) (protocol.PostprocessReply, error) {
	rep := protocol.PostprocessReply{
		OK:        r.OK,
		Err:       r.Err,
		Exit:      r.exit,
		ClearExit: r.clearExit,
		ClearOut:  r.clearOut,
		ClearData: r.clearData,
		Files:     r.files,
	}
	if r.outSet {
		switch {
		case len(r.out) == 0:
			rep.ClearOut = true
		case len(r.out) <= protocol.MaxProcessInline:
			rep.Out = r.out
		default:
			f, err := tx.putTaskFile(ctx, uploadURL, "out", "application/octet-stream", bytes.NewReader(r.out))
			if err != nil {
				return protocol.PostprocessReply{}, fmt.Errorf("stage out_file: %w", err)
			}
			rep.OutFile = f.ID
		}
	}
	if r.dataSet {
		var raw []byte
		switch v := r.data.(type) {
		case json.RawMessage:
			raw = v
		default:
			b, err := json.Marshal(v)
			if err != nil {
				return protocol.PostprocessReply{}, fmt.Errorf("encode data: %w", err)
			}
			raw = b
		}
		if len(raw) <= protocol.MaxProcessInline {
			rep.Data = raw
		} else {
			f, err := tx.putTaskFile(ctx, uploadURL, "data.json", "application/json", bytes.NewReader(raw))
			if err != nil {
				return protocol.PostprocessReply{}, fmt.Errorf("stage data_file: %w", err)
			}
			rep.DataFile = f.ID
		}
	}
	return rep, nil
}

// checkProcessors verifies that every command declaring Preprocess or
// Postprocess has its hook registered, and no other command id is named.
func checkProcessors(schema protocol.BuildSchema, pre map[string]Preprocessor, post map[string]Postprocessor) error {
	preCmds := map[string]bool{}
	postCmds := map[string]bool{}
	for _, c := range schema.Commands {
		if c.Preprocess {
			preCmds[c.ID] = true
			if pre[c.ID] == nil {
				return fmt.Errorf("the build schema's command %q declares preprocess: Preprocessors[%q] is required", c.ID, c.ID)
			}
		}
		if c.Postprocess {
			postCmds[c.ID] = true
			if post[c.ID] == nil {
				return fmt.Errorf("the build schema's command %q declares postprocess: Postprocessors[%q] is required", c.ID, c.ID)
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(pre)) {
		if !preCmds[id] {
			return fmt.Errorf("the build schema has no preprocess command %q: Preprocessors names it", id)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(post)) {
		if !postCmds[id] {
			return fmt.Errorf("the build schema has no postprocess command %q: Postprocessors names it", id)
		}
	}
	return nil
}

type processRunner struct {
	schema protocol.BuildSchema
	pre    map[string]Preprocessor
	post   map[string]Postprocessor
	tx     transfers
	slots  chan struct{}
	stop   context.Context
	logger func() *slog.Logger
}

func newProcessRunner(schema protocol.BuildSchema, pre map[string]Preprocessor, post map[string]Postprocessor, tx transfers,
	slots chan struct{}, stop context.Context, logger func() *slog.Logger) *processRunner {
	return &processRunner{schema: schema, pre: pre, post: post, tx: tx, slots: slots, stop: stop, logger: logger}
}

func (p *processRunner) acquire() error {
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

func (p *processRunner) release() { <-p.slots }

func (p *processRunner) handlePreprocess(ctx context.Context, raw json.RawMessage) (any, error) {
	var req protocol.PreprocessRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "invalid preprocess request: "+err.Error())
	}
	if err := req.ValidateFor(p.schema); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, err.Error())
	}
	hook := p.pre[req.Command]
	if hook == nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, fmt.Sprintf("no preprocessor for command %q", req.Command))
	}
	if err := p.acquire(); err != nil {
		return nil, err
	}
	defer p.release()

	callDeadline := req.Deadline.Add(-decideMargin)
	if !time.Now().Before(callDeadline) {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "preprocess call deadline has passed")
	}
	callCtx, cancel := context.WithDeadline(ctx, callDeadline)
	defer cancel()

	var (
		res    PreprocessResult
		runErr error
	)
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				runErr = coreerrors.New(CodePanic, fmt.Sprintf("preprocessor panicked: %v", rec))
				p.logger().Error("preprocessor panicked", "command", req.Command, "task_id", req.TaskID, "panic", rec)
			}
		}()
		res, runErr = hook.Preprocess(callCtx, PreprocessCall{PreprocessRequest: req, transfers: p.tx})
	}()
	if runErr != nil {
		var ce *coreerrors.Error
		if errors.As(runErr, &ce) {
			return nil, ce
		}
		return nil, coreerrors.New(CodePreprocessFailed, runErr.Error())
	}
	rep, err := res.wire()
	if err != nil {
		return nil, coreerrors.New(CodeInvalidHookReply, err.Error())
	}
	cmd, _ := p.schema.Command(req.Command)
	if err := rep.ValidateFor(cmd); err != nil {
		return nil, coreerrors.New(CodeInvalidHookReply, err.Error())
	}
	return rep, nil
}

func (p *processRunner) handlePostprocess(ctx context.Context, raw json.RawMessage) (any, error) {
	var req protocol.PostprocessRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "invalid postprocess request: "+err.Error())
	}
	if err := req.ValidateFor(p.schema); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, err.Error())
	}
	hook := p.post[req.Command]
	if hook == nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, fmt.Sprintf("no postprocessor for command %q", req.Command))
	}
	if err := p.acquire(); err != nil {
		return nil, err
	}
	defer p.release()

	callDeadline := req.Deadline.Add(-decideMargin)
	if !time.Now().Before(callDeadline) {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "postprocess call deadline has passed")
	}
	callCtx, cancel := context.WithDeadline(ctx, callDeadline)
	defer cancel()

	var (
		res    PostprocessResult
		runErr error
	)
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				runErr = coreerrors.New(CodePanic, fmt.Sprintf("postprocessor panicked: %v", rec))
				p.logger().Error("postprocessor panicked", "command", req.Command, "task_id", req.TaskID, "panic", rec)
			}
		}()
		res, runErr = hook.Postprocess(callCtx, PostprocessCall{PostprocessRequest: req, transfers: p.tx})
	}()
	if runErr != nil {
		var ce *coreerrors.Error
		if errors.As(runErr, &ce) {
			return nil, ce
		}
		return nil, coreerrors.New(CodePostprocessFailed, runErr.Error())
	}
	rep, err := res.wire(callCtx, p.tx, req.UploadURL)
	if err != nil {
		return nil, coreerrors.New(CodeInvalidHookReply, err.Error())
	}
	if err := rep.Validate(); err != nil {
		return nil, coreerrors.New(CodeInvalidHookReply, err.Error())
	}
	return rep, nil
}
