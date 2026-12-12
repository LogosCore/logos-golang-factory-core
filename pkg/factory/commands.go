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
	"sync"
	"time"

	coreerrors "github.com/logoscore/logos-golang-module-core/pkg/errors"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

// Factory commands (docs: contracts/factory-commands.md). A build schema may
// declare commands the factory runs itself, never a minion
// (protocol.BuildSchema.FactoryCommands): every session of its builds has
// them. Core offers a task of one to an instance (factory.command), with
// everything it keeps of the session and of its build; the instance accepts
// it at once and runs the command's FactoryCommand, sending what it prints as
// it goes (factory.command.output) and how it ended
// (factory.command.result); core stops it with factory.command.cancel. Run
// serves the calls: each checked against the schema, MaxConcurrentCommands at
// once (busy past them, while draining and while the factory stops), a task
// sent again accepted again and never run twice.

// DefaultMaxConcurrentCommands is how many factory commands' tasks an
// instance runs at once, unless Config says otherwise.
const DefaultMaxConcurrentCommands = 4

const (
	// outBatch is how long a task's output waits for more before a report
	// that is not full goes.
	outBatch = 250 * time.Millisecond
	// commandHeartbeat is how often a task that prints nothing sends an empty
	// report, which says it still runs: core ends one it hears nothing of for
	// protocol.FactoryCommandNoReport.
	commandHeartbeat = time.Minute
	// commandFlush bounds the wait, once the command returned, for its last
	// output to reach core before the result goes.
	commandFlush = 10 * time.Second
	// maxTaskOutput is how much of a task's output goes to core at most: core
	// keeps 4 MiB of a task's output and data, and drops the rest.
	maxTaskOutput = 4 << 20
)

// FactoryCommand is the code of a factory command: what the factory runs
// itself, for a task of any session of its builds.
type FactoryCommand interface {
	// Run runs one task: its command's args, the session and its build, and
	// the files and credentials the args name (t). What it writes to t.Out
	// is the task's output, which core shows as it comes. It returns how the
	// command went; an error fails the task with its message (the factory
	// could not run it). It must return when ctx is done: the task was
	// stopped, core no longer waits for it, or the factory is stopping.
	Run(ctx context.Context, t *CommandTask) (CommandResult, error)
}

// FactoryCommandFunc adapts a function to FactoryCommand.
type FactoryCommandFunc func(ctx context.Context, t *CommandTask) (CommandResult, error)

// Run calls f.
func (f FactoryCommandFunc) Run(ctx context.Context, t *CommandTask) (CommandResult, error) {
	return f(ctx, t)
}

// CommandResult is how a factory command's task went, as its FactoryCommand
// returns it: done, ok or not. (An error from Run is a task that failed: the
// factory could not run it.)
type CommandResult struct {
	// OK says the command did what was asked. Err says what went wrong when
	// it did not ("no such address"), cut to protocol.MaxComposeText bytes;
	// an ok one has none.
	OK  bool
	Err string
	// Exit is an exit code the command had, when it has one (a tool it ran).
	Exit *int64
	// Data is the task's data: a value that encodes as a JSON object, in the
	// shape of the command's result, or nil for none. Larger than
	// protocol.MaxFactoryCommandInline, Run puts it as a file for the task.
	Data any
	// Files are files put for the task (CommandTask.PutFile) that are the
	// task's own (a report, a decoded document): the task lists them.
	Files []protocol.BuildFile
}

// CommandTask is one task of a factory command: the call as core sent it
// (protocol.FactoryCommandRequest: the command, its args, the session and
// its build, the files and credentials the args name), checked against the
// schema, and what a FactoryCommand needs beyond it: the task's output, the
// files of the call and of the build, and files it puts for the task. Its
// methods are safe for concurrent use.
//
// The session's keys, the build request's secrets and the task's credentials
// are for the task alone: never write them to its output, or anywhere that
// outlives it.
type CommandTask struct {
	protocol.FactoryCommandRequest
	transfers
	out   *commandOut
	token *tokenHolder
}

// HasScope reports whether the task token grants scope.
func (t *CommandTask) HasScope(scope string) bool { return hasAPIScope(t.APIScopes, scope) }

// CurrentAPIToken returns the task's current api_token (updated when output
// reports refresh it).
func (t *CommandTask) CurrentAPIToken() string {
	if t.token != nil {
		return t.token.get()
	}
	return t.APIToken
}

// DoAPI sends an authenticated HTTP request to core using the task's api_token.
func (t *CommandTask) DoAPI(ctx context.Context, method, path string, body io.Reader, contentType string, idempotencyKey ...string) (*http.Response, error) {
	return t.callAPI(ctx, t.CurrentAPIToken(), method, path, body, contentType, idempotencyKey...)
}

// GraphQL runs a GraphQL query or mutation against core using the task's api_token.
func (t *CommandTask) GraphQL(ctx context.Context, query string, variables map[string]any, out any, idempotencyKey ...string) error {
	return t.callGraphQL(ctx, t.CurrentAPIToken(), query, variables, out, idempotencyKey...)
}

// SessionRecord returns the inline Session if present, or fetches it from core
// (requires session:read).
func (t *CommandTask) SessionRecord(ctx context.Context) (protocol.SessionRecord, error) {
	if t.Session.SessionID != "" {
		return t.Session, nil
	}
	return t.fetchSessionRecord(ctx, t.TaskID, t.CurrentAPIToken())
}

// BuildRecord returns the inline Build if present, or fetches it from core
// (requires build:read).
func (t *CommandTask) BuildRecord(ctx context.Context) (protocol.BuildRecord, error) {
	if t.Build.BuildID != "" {
		return t.Build, nil
	}
	return t.fetchBuildRecord(ctx, t.TaskID, t.CurrentAPIToken())
}

// Out is the task's output: core gets it as it is written, in reports of
// protocol.MaxFactoryCommandOut bytes at most, and keeps 4 MiB of it.
func (t *CommandTask) Out() io.Writer { return t.out }

// Printf writes a line to the task's output.
func (t *CommandTask) Printf(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	if len(line) == 0 || line[len(line)-1] != '\n' {
		line += "\n"
	}
	_, _ = io.WriteString(t.out, line)
}

// File is the file a file param's arg names: the arg is the file's id, the
// file in Files.
func (t *CommandTask) File(key string) (protocol.BuildFile, bool) {
	id, ok := t.Args[key].(string)
	if !ok {
		return protocol.BuildFile{}, false
	}
	f, ok := t.Files[id]
	return f, ok
}

// Credential is the credential a credential param's arg names: the arg is
// its id, the credential in Credentials.
func (t *CommandTask) Credential(key string) (protocol.Credential, bool) {
	id, ok := t.Args[key].(string)
	if !ok {
		return protocol.Credential{}, false
	}
	c, ok := t.Credentials[id]
	return c, ok
}

// CredentialList is the credentials a credential_list param's arg names, in
// its order.
func (t *CommandTask) CredentialList(key string) []protocol.Credential {
	ids, _ := t.Args[key].([]any)
	var out []protocol.Credential
	for _, v := range ids {
		if id, ok := v.(string); ok {
			if c, ok := t.Credentials[id]; ok {
				out = append(out, c)
			}
		}
	}
	return out
}

// BuildRequest reads the session's build's request: the factory.build
// payload the factory got for it (its links have expired: Build.Files and
// Artifact have new ones).
func (t *CommandTask) BuildRequest() (protocol.BuildRequest, error) { return t.Build.ReadRequest() }

// Artifact is the session's build's artifact as a file to fetch (ReadFile,
// Download); false once an operator removed its bytes.
func (t *CommandTask) Artifact() (protocol.BuildFile, bool) {
	a := t.Build.Artifact
	if a == nil || a.Deleted || a.URL == "" {
		return protocol.BuildFile{}, false
	}
	return protocol.BuildFile{ID: t.Build.BuildID, Name: a.Filename, Size: a.Size, SHA256: a.SHA256, MediaType: a.MediaType, URL: a.URL}, true
}

// ReadFile fetches a file of the task (Files: one its args name; one it put)
// or of its build (Build.Files, Artifact), checking its size and SHA-256. It
// is for small files; Download saves large ones.
func (t *CommandTask) ReadFile(ctx context.Context, f protocol.BuildFile) ([]byte, error) {
	return t.readFile(ctx, f)
}

// Download saves a file of the task or of its build to path, checking its
// size and SHA-256. Nothing is left at path when it fails.
func (t *CommandTask) Download(ctx context.Context, f protocol.BuildFile, path string) error {
	return t.download(ctx, f, path)
}

// PutFile puts a file for the task, at the call's UploadURL: the result's
// Files may name it as the task's own. It reads body to its end, spooled so
// that the upload has its length, and checks that core kept what it sent.
// name is the file's, without a path.
func (t *CommandTask) PutFile(ctx context.Context, name, mediaType string, body io.Reader) (protocol.BuildFile, error) {
	return t.putTaskFile(ctx, t.UploadURL, name, mediaType, body)
}

// checkFactoryCommands checks that code is the code of the schema's factory
// commands: one FactoryCommand for each, and none for another id.
func checkFactoryCommands(schema protocol.BuildSchema, code map[string]FactoryCommand) error {
	declared := map[string]bool{}
	for _, c := range schema.FactoryCommands {
		declared[c.ID] = true
		if code[c.ID] == nil {
			return fmt.Errorf("the build schema's factory command %q needs its code: FactoryCommands[%q] is required", c.ID, c.ID)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(code)) {
		if !declared[id] {
			return fmt.Errorf("the build schema has no factory command %q: FactoryCommands names it", id)
		}
	}
	return nil
}

// commandTask is one accepted task, remembered until retention after it
// ended: a task sent again is accepted again, never run twice.
type commandTask struct {
	id         string
	state      buildState
	cancel     context.CancelFunc
	ended      time.Time
	result     *protocol.FactoryCommandResult // set when finished
	delivering bool
	token      *tokenHolder
}

// commandRunner runs factory commands' tasks: it serves factory.command and
// factory.command.cancel, and sends each task's output and result to core.
type commandRunner struct {
	schema   protocol.BuildSchema
	code     map[string]FactoryCommand
	core     coreCaller
	t        transfers
	draining func() bool // the instance drains: no new task
	logger   func() *slog.Logger
	now      func() time.Time
	// retryMin and retryMax pace the reports' resends; batch, heartbeat and
	// flush the output (outBatch, commandHeartbeat, commandFlush).
	retryMin, retryMax      time.Duration
	batch, heartbeat, flush time.Duration

	// ctx is the parent of every task; close cancels it first.
	ctx  context.Context
	stop context.CancelFunc
	// dctx bounds the reports; close cancels it after the grace.
	dctx  context.Context
	dstop context.CancelFunc
	wg    sync.WaitGroup

	mu      sync.Mutex
	tasks   map[string]*commandTask
	running int
	max     int
}

func newCommandRunner(schema protocol.BuildSchema, code map[string]FactoryCommand, core coreCaller, t transfers, max int,
	draining func() bool, logger func() *slog.Logger) *commandRunner {
	r := &commandRunner{schema: schema, code: code, core: core, t: t, max: max, draining: draining, logger: logger, now: time.Now,
		retryMin: minRetry, retryMax: maxRetry, batch: outBatch, heartbeat: commandHeartbeat, flush: commandFlush,
		tasks: map[string]*commandTask{}}
	r.ctx, r.stop = context.WithCancel(context.Background())
	r.dctx, r.dstop = context.WithCancel(context.Background())
	return r
}

// handleCommand serves factory.command.
func (r *commandRunner) handleCommand(_ context.Context, payload json.RawMessage) (any, error) {
	var req protocol.FactoryCommandRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "invalid payload: "+err.Error())
	}
	accepted := protocol.FactoryCommandReply{TaskID: req.TaskID, Accepted: true}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sweepLocked()
	if t, ok := r.tasks[req.TaskID]; ok {
		// The same task: accepted again, never run twice; one that ended
		// sends its result again, in case core missed it. One cancelled
		// before it came is accepted and never run.
		if t.state == finished && !t.delivering {
			r.deliverLocked(t)
		}
		return accepted, nil
	}
	if err := req.ValidateFor(r.schema); err != nil {
		r.logger().Warn("factory: a factory command's task refused: invalid call", "task_id", req.TaskID, "reason", err)
		return nil, coreerrors.New(protocol.CodeValidationFailed, clip("invalid call: "+err.Error()))
	}
	busy := ""
	switch {
	case r.ctx.Err() != nil:
		busy = "the factory is stopping"
	case r.draining != nil && r.draining():
		busy = "this instance is draining"
	case r.running >= r.max:
		busy = fmt.Sprintf("%d of %d factory commands' tasks running", r.running, r.max)
	}
	if busy != "" {
		r.logger().Debug("factory: a factory command's task refused: busy", "task_id", req.TaskID, "reason", busy)
		return nil, coreerrors.New(protocol.CodeBusy, busy)
	}
	ctx, cancel := context.WithCancel(r.ctx)
	t := &commandTask{id: req.TaskID, state: running, cancel: cancel, token: newTokenHolder(req.APIToken)}
	r.tasks[t.id] = t
	r.running++
	r.wg.Add(1)
	go r.run(ctx, t, req, r.code[req.Command])
	r.logger().Info("factory: a factory command's task accepted", "task_id", t.id, "command", req.Command,
		"session", req.Session.Number, "session_id", req.SessionID)
	return accepted, nil
}

// handleCancel serves factory.command.cancel. It succeeds for any task id; an
// unknown one is remembered, so a factory.command arriving after its cancel
// is accepted but never run. The task's code is stopped (its context ends),
// and no result goes: core ended the task when it sent the cancel.
func (r *commandRunner) handleCancel(_ context.Context, payload json.RawMessage) (any, error) {
	var req protocol.FactoryCommandCancelRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "invalid payload: "+err.Error())
	}
	if err := req.Validate(); err != nil {
		return nil, coreerrors.New(protocol.CodeValidationFailed, err.Error())
	}
	r.mu.Lock()
	t, ok := r.tasks[req.TaskID]
	switch {
	case !ok:
		r.tasks[req.TaskID] = &commandTask{id: req.TaskID, state: cancelled, cancel: func() {}, ended: r.now()}
	case t.state != cancelled:
		t.state = cancelled
		t.cancel()
		r.logger().Info("factory: a factory command's task stopped by core", "task_id", t.id)
	}
	r.mu.Unlock()
	return protocol.FactoryCommandCancelReply{TaskID: req.TaskID, Cancelled: true}, nil
}

// run carries out one task and reports it.
func (r *commandRunner) run(ctx context.Context, t *commandTask, req protocol.FactoryCommandRequest, code FactoryCommand) {
	defer r.wg.Done()
	defer t.cancel()
	started := r.now()
	task := &CommandTask{FactoryCommandRequest: req, transfers: r.t, out: newCommandOut(), token: t.token}
	octx, ostop := context.WithCancel(r.dctx)
	sent := make(chan struct{})
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer close(sent)
		r.sendOutput(octx, t, task.out)
	}()

	res, err := callCommand(ctx, code, task)
	task.out.close()
	// The output's last bytes reach core before the result, so core has all
	// of it when the task ends; a core that is not there holds the result up
	// for flush at most.
	select {
	case <-sent:
	case <-time.After(r.flush):
		r.logger().Warn("factory: a factory command's last output did not reach core in time", "task_id", t.id)
	}
	ostop()
	<-sent
	result := r.result(ctx, task, res, err)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.running--
	t.ended = r.now()
	if t.state == cancelled {
		return // core no longer waits for it
	}
	t.state, t.result = finished, &result
	attrs := []any{"task_id", t.id, "command", req.Command, "state", result.State, "ok", result.OK,
		"duration", r.now().Sub(started).Round(time.Millisecond).String()}
	if result.Err != "" {
		attrs = append(attrs, "err", result.Err)
	}
	r.logger().Info("factory: a factory command's task ended", attrs...)
	r.deliverLocked(t)
}

// commandPanic is a FactoryCommand's panic, as an error.
type commandPanic struct{ value any }

func (p *commandPanic) Error() string {
	return fmt.Sprint("the factory command's code panicked: ", p.value)
}

// callCommand runs code, turning a panic into an error.
func callCommand(ctx context.Context, code FactoryCommand, t *CommandTask) (res CommandResult, err error) {
	defer func() {
		if p := recover(); p != nil {
			res, err = CommandResult{}, &commandPanic{value: p}
		}
	}()
	return code.Run(ctx, t)
}

// result is the factory.command.result of a task that ended with res, err:
// its data put as a file for the task when it is larger than goes inline.
// Never one core would refuse: an invalid one fails the task, saying why.
func (r *commandRunner) result(ctx context.Context, task *CommandTask, res CommandResult, err error) protocol.FactoryCommandResult {
	failed := func(why string) protocol.FactoryCommandResult {
		if why == "" {
			why = "failed"
		}
		return protocol.FactoryCommandResult{TaskID: task.TaskID, State: protocol.EndFailed, Err: cutText(why, protocol.MaxComposeText)}
	}
	if err != nil {
		// A command that stopped because the factory is stopping says why only
		// through its context.
		var p *commandPanic
		if ctx.Err() != nil && r.ctx.Err() != nil && !errors.As(err, &p) {
			return failed("the factory stopped during the task")
		}
		return failed(err.Error())
	}
	out := protocol.FactoryCommandResult{TaskID: task.TaskID, State: protocol.EndDone, OK: res.OK, Exit: res.Exit}
	if !res.OK {
		out.Err = cutText(res.Err, protocol.MaxComposeText)
	}
	if res.Data != nil {
		data, err := json.Marshal(res.Data)
		if err != nil {
			return failed("data: " + err.Error())
		}
		if len(data) > protocol.MaxFactoryCommandInline {
			pctx, cancel := context.WithTimeout(r.dctx, resultTimeout)
			file, err := task.PutFile(pctx, "data.json", "application/json", bytes.NewReader(data))
			cancel()
			if err != nil {
				return failed("the task's data: " + err.Error())
			}
			out.DataFile = file.ID
		} else {
			out.Data = data
		}
	}
	for _, f := range res.Files {
		out.Files = append(out.Files, f.ID)
	}
	if verr := out.Validate(); verr != nil {
		return failed("invalid result: " + verr.Error())
	}
	return out
}

// sendOutput sends a task's output to core in reports, numbered from 1, until
// the output closes and is sent, ctx ends, or core does not take it: then it
// stops (the task too, when core no longer waits for it). While nothing is
// printed, an empty report every heartbeat says the task still runs.
func (r *commandRunner) sendOutput(ctx context.Context, t *commandTask, out *commandOut) {
	var seq int64
	beat := time.NewTimer(r.heartbeat)
	defer beat.Stop()
	report := func(b []byte) bool {
		seq++
		ok := r.sendReport(ctx, t, protocol.FactoryCommandOutput{TaskID: t.id, Seq: seq, Out: b})
		beat.Reset(r.heartbeat)
		return ok
	}
	for {
		select {
		case <-out.ready:
		case <-beat.C:
			if !report(nil) {
				out.stop()
				return
			}
			continue
		case <-ctx.Done():
			return
		}
		if !out.full() {
			select {
			case <-time.After(r.batch):
			case <-ctx.Done():
				return
			}
		}
		for {
			b, done := out.take(protocol.MaxFactoryCommandOut)
			if len(b) == 0 {
				if done {
					return
				}
				break
			}
			if !report(b) {
				out.stop()
				return
			}
		}
	}
}

// sendReport sends one output report until core takes it: one whose call was
// lost goes again with its seq. False when the output is to stop: core
// refused it (it no longer waits for the task, which then stops, or does not
// take it), the task was stopped, or ctx ended.
func (r *commandRunner) sendReport(ctx context.Context, t *commandTask, o protocol.FactoryCommandOutput) bool {
	wait := r.retryMin
	for {
		r.mu.Lock()
		stopped := t.state == cancelled
		r.mu.Unlock()
		if stopped {
			return false
		}
		cctx, cancel := context.WithTimeout(ctx, progressTimeout)
		var outReply protocol.FactoryCommandOutputReply
		err := r.core.Call(cctx, protocol.TypeFactoryCommandOutput, o, &outReply)
		cancel()
		var refused *coreerrors.Error
		switch {
		case err == nil:
			if outReply.APIToken != "" {
				t.token.set(outReply.APIToken)
			}
			return true
		case errors.As(err, &refused) && refused.Code == protocol.CodeNotFound:
			r.stopTask(t, "core no longer waits for the factory command's task; stopping it")
			return false
		case errors.As(err, &refused):
			r.logger().Warn("factory: core refused a factory command's output; the rest is not sent", "task_id", t.id,
				"code", refused.Code, "reason", refused.Message)
			return false
		}
		r.logger().Debug("factory: a factory command's output not delivered; retrying", "task_id", t.id, "seq", o.Seq, "err", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
		wait = min(wait*2, r.retryMax)
	}
}

// stopTask stops a running task core no longer waits for: no result goes.
func (r *commandRunner) stopTask(t *commandTask, why string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.state == running {
		t.state = cancelled
		t.cancel()
		r.logger().Info("factory: "+why, "task_id", t.id)
	}
}

// deliverLocked starts delivering t's result.
func (r *commandRunner) deliverLocked(t *commandTask) {
	t.delivering = true
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		r.deliver(t)
		r.mu.Lock()
		t.delivering = false
		r.mu.Unlock()
	}()
}

// deliver sends t's result until core replies, or the factory gives up at
// shutdown. Only lost calls are retried: a refusal ends it (not_found: core
// no longer waits for the task).
func (r *commandRunner) deliver(t *commandTask) {
	wait := r.retryMin
	for {
		r.mu.Lock()
		state, result := t.state, t.result
		r.mu.Unlock()
		if state == cancelled || result == nil {
			return
		}
		ctx, cancel := context.WithTimeout(r.dctx, resultTimeout)
		err := r.core.Call(ctx, protocol.TypeFactoryCommandResult, *result, nil)
		cancel()
		var refused *coreerrors.Error
		switch {
		case err == nil:
			r.logger().Info("factory: a factory command's result recorded", "task_id", t.id, "state", result.State)
			return
		case errors.As(err, &refused) && refused.Code == protocol.CodeNotFound:
			r.logger().Info("factory: core no longer waits for the factory command's task", "task_id", t.id)
			return
		case errors.As(err, &refused):
			r.logger().Warn("factory: core refused a factory command's result", "task_id", t.id, "code", refused.Code,
				"reason", refused.Message)
			return
		}
		r.logger().Warn("factory: a factory command's result not delivered; retrying", "task_id", t.id, "err", err,
			"retry_in", wait.String())
		select {
		case <-r.dctx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(wait*2, r.retryMax)
	}
}

// close stops every task, waits up to grace for their results to go out, then
// gives up on reports. A grace of zero does not wait.
func (r *commandRunner) close(grace time.Duration) {
	r.stop()
	if grace > 0 {
		done := make(chan struct{})
		go func() {
			r.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(grace):
			r.logger().Warn("factory: factory commands' tasks did not report within the shutdown grace", "grace", grace.String())
		}
	}
	r.dstop()
}

// sweepLocked forgets tasks that ended long enough ago.
func (r *commandRunner) sweepLocked() {
	now := r.now()
	for id, t := range r.tasks {
		if t.state != running && !t.delivering && now.After(t.ended.Add(retention)) {
			delete(r.tasks, id)
		}
	}
}

// commandOut is a task's output: what its code writes, queued for the reports
// that send it, maxTaskOutput bytes at most (core keeps no more).
type commandOut struct {
	// ready holds a token when bytes are queued or the output is closed.
	ready chan struct{}

	mu     sync.Mutex
	queue  []byte
	taken  int64 // bytes taken for the output, sent or queued
	closed bool
	off    bool // core does not take it: what is written is dropped
}

func newCommandOut() *commandOut { return &commandOut{ready: make(chan struct{}, 1)} }

// Write queues p for core, as much of it as the task's output still takes.
func (o *commandOut) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || o.off {
		return len(p), nil
	}
	room := max(maxTaskOutput-o.taken, 0)
	b := p[:min(int64(len(p)), room)]
	if len(b) > 0 {
		o.queue = append(o.queue, b...)
		o.taken += int64(len(b))
		o.signal()
	}
	return len(p), nil
}

// close ends the output: the sender finishes once the queue is empty.
func (o *commandOut) close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.closed {
		o.closed = true
		o.signal()
	}
}

// stop drops what is queued, and what is written from then on.
func (o *commandOut) stop() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.off, o.queue = true, nil
}

func (o *commandOut) signal() {
	select {
	case o.ready <- struct{}{}:
	default:
	}
}

// full reports whether a whole report is queued, or the output is closed:
// there is no point waiting for more.
func (o *commandOut) full() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.closed || len(o.queue) >= protocol.MaxFactoryCommandOut
}

// take removes the next report's bytes, n at most; done is true once the
// output is closed and nothing is left.
func (o *commandOut) take(n int) ([]byte, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	k := min(n, len(o.queue))
	b := bytes.Clone(o.queue[:k])
	o.queue = o.queue[k:]
	if len(o.queue) == 0 {
		o.queue = nil
	}
	return b, (o.closed || o.off) && len(o.queue) == 0
}
