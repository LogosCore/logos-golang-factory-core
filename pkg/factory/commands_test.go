package factory

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coreerrors "github.com/logoscore/logos-golang-module-core/pkg/errors"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

// A factory command's tasks (docs: contracts/factory-commands.md), driven
// through the runner's handlers with a fake core.

var whois = protocol.FactoryCommand{ID: "whois", Label: "Who holds the address",
	Params: []protocol.FieldSpec{{Key: "address", Type: protocol.FieldString, Label: "Address"}}}

func commandSchema() protocol.BuildSchema {
	s := testSchema()
	s.FactoryCommands = []protocol.FactoryCommand{whois}
	return s
}

// commandCall is a call core sends for whois, about a session of the test
// schema's build.
func commandCall() protocol.FactoryCommandRequest {
	sess := protocol.SessionRecord{SessionID: protocol.NewID(), Number: 1, OperationID: protocol.NewID(), BuildID: protocol.NewID(),
		Target: "dummy", Platform: "any/any", CreatedAt: time.Now().UTC(), Hello: protocol.SessionHello{OS: "any", Arch: "any"}}
	req, _ := json.Marshal(map[string]any{"build_id": sess.BuildID, "target": "dummy"})
	build := protocol.BuildRecord{BuildID: sess.BuildID, Target: "dummy", Platform: "any/any", SchemaVersion: 1,
		CreatedAt: sess.CreatedAt, Request: req}
	return protocol.FactoryCommandRequest{TaskID: protocol.NewID(), Command: "whois", Args: map[string]any{"address": "203.0.113.7"},
		Session: sess, Build: build, UploadURL: "http://127.0.0.1:1/tasks/x/files"}
}

func runs(res CommandResult) FactoryCommandFunc {
	return func(context.Context, *CommandTask) (CommandResult, error) { return res, nil }
}

// waitsForStop runs until its context ends, saying it started.
func waitsForStop(started chan<- struct{}) FactoryCommandFunc {
	return func(ctx context.Context, _ *CommandTask) (CommandResult, error) {
		started <- struct{}{}
		<-ctx.Done()
		return CommandResult{}, ctx.Err()
	}
}

func newTestRunner(t *testing.T, code FactoryCommand, core *fakeCore, max int) *commandRunner {
	t.Helper()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := newCommandRunner(commandSchema(), map[string]FactoryCommand{"whois": code}, core, transfers{http: http.DefaultClient}, max,
		nil, func() *slog.Logger { return quiet })
	r.retryMin, r.retryMax = 5*time.Millisecond, 10*time.Millisecond
	r.batch, r.heartbeat, r.flush = 5*time.Millisecond, time.Hour, time.Second
	t.Cleanup(func() { r.close(time.Second) })
	return r
}

func (r *commandRunner) send(t *testing.T, req protocol.FactoryCommandRequest) (any, error) {
	t.Helper()
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	return r.handleCommand(context.Background(), raw)
}

func accept(t *testing.T, r *commandRunner, req protocol.FactoryCommandRequest) {
	t.Helper()
	rep, err := r.send(t, req)
	if err != nil {
		t.Fatalf("factory.command: %v", err)
	}
	if a := rep.(protocol.FactoryCommandReply); !a.Accepted || a.TaskID != req.TaskID || a.Validate() != nil {
		t.Fatalf("reply %+v", a)
	}
}

func cancelTask(t *testing.T, r *commandRunner, id string) {
	t.Helper()
	rep, err := r.handleCancel(context.Background(), json.RawMessage(`{"task_id":"`+id+`"}`))
	if err != nil || !rep.(protocol.FactoryCommandCancelReply).Cancelled {
		t.Fatalf("cancel: %v %+v", err, rep)
	}
}

func codeOf(err error) string {
	var e *coreerrors.Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// A task accepted runs its code: what it prints goes to core as it comes,
// in reports numbered from 1, then its result.
func TestCommandRunsAndReports(t *testing.T) {
	core := newFakeCore()
	r := newTestRunner(t, FactoryCommandFunc(func(_ context.Context, task *CommandTask) (CommandResult, error) {
		task.Printf("looking up %s", task.Args["address"])
		_, _ = task.Out().Write([]byte(strings.Repeat("x", protocol.MaxFactoryCommandOut+10)))
		return CommandResult{OK: true, Data: map[string]any{"holder": "Example Net"}}, nil
	}), core, 1)
	req := commandCall()
	accept(t, r, req)
	waitFor(t, "the result", func() bool { _, res := core.commands(); return len(res) == 1 })
	outs, res := core.commands()
	var printed []byte
	for i, o := range outs {
		if o.Seq != int64(i+1) || o.TaskID != req.TaskID || len(o.Out) > protocol.MaxFactoryCommandOut || o.Validate() != nil {
			t.Fatalf("report %d: %+v", i, o)
		}
		printed = append(printed, o.Out...)
	}
	if want := "looking up 203.0.113.7\n" + strings.Repeat("x", protocol.MaxFactoryCommandOut+10); string(printed) != want {
		t.Fatalf("output %d bytes, want %d", len(printed), len(want))
	}
	got := res[0]
	if got.State != protocol.EndDone || !got.OK || string(got.Data) != `{"holder":"Example Net"}` || got.Validate() != nil {
		t.Fatalf("result %+v", got)
	}
	_, order := core.logged()
	if last := order[len(order)-1]; last != protocol.TypeFactoryCommandResult {
		t.Fatalf("the output came after the result: %v", order)
	}
}

// A task sent again is accepted again, never run twice; one that ended sends
// its result again.
func TestCommandRepeated(t *testing.T) {
	core := newFakeCore()
	var ran atomic.Int32
	r := newTestRunner(t, FactoryCommandFunc(func(context.Context, *CommandTask) (CommandResult, error) {
		ran.Add(1)
		return CommandResult{OK: true}, nil
	}), core, 1)
	req := commandCall()
	accept(t, r, req)
	waitFor(t, "the result", func() bool { _, res := core.commands(); return len(res) == 1 })
	accept(t, r, req)
	waitFor(t, "the result again", func() bool { _, res := core.commands(); return len(res) == 2 })
	if n := ran.Load(); n != 1 {
		t.Fatalf("ran %d times", n)
	}
}

// Past MaxConcurrentCommands, while draining and while the factory stops, a
// task is answered busy; a call that does not fit the schema is
// validation_failed.
func TestCommandRefused(t *testing.T) {
	core := newFakeCore()
	started := make(chan struct{}, 1)
	r := newTestRunner(t, waitsForStop(started), core, 1)
	accept(t, r, commandCall())
	<-started
	if _, err := r.send(t, commandCall()); codeOf(err) != protocol.CodeBusy {
		t.Fatalf("past the limit: %v", err)
	}
	draining := true
	r.max, r.draining = 2, func() bool { return draining }
	if _, err := r.send(t, commandCall()); codeOf(err) != protocol.CodeBusy || !strings.Contains(err.Error(), "draining") {
		t.Fatalf("while draining: %v", err)
	}
	draining = false
	unknown := commandCall()
	unknown.Command = "decode"
	if _, err := r.send(t, unknown); codeOf(err) != protocol.CodeValidationFailed || !strings.Contains(err.Error(), "decode") {
		t.Fatalf("a command the schema lacks: %v", err)
	}
	undeclared := commandCall()
	undeclared.Args["port"] = 43
	if _, err := r.send(t, undeclared); codeOf(err) != protocol.CodeValidationFailed {
		t.Fatalf("an arg the command lacks: %v", err)
	}
	if _, err := r.handleCommand(context.Background(), json.RawMessage(`{`)); codeOf(err) != protocol.CodeValidationFailed {
		t.Fatalf("a malformed call: %v", err)
	}
	r.stop()
	if _, err := r.send(t, commandCall()); codeOf(err) != protocol.CodeBusy || !strings.Contains(err.Error(), "stopping") {
		t.Fatalf("while stopping: %v", err)
	}
}

// A cancel stops the task's code, and no result goes: core ended the task.
// One that comes first is remembered: the task is accepted and never runs.
func TestCommandCancelled(t *testing.T) {
	core := newFakeCore()
	started := make(chan struct{}, 2)
	r := newTestRunner(t, waitsForStop(started), core, 2)
	req := commandCall()
	accept(t, r, req)
	<-started
	cancelTask(t, r, req.TaskID)
	waitFor(t, "the task to end", func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.running == 0 })

	early := commandCall()
	cancelTask(t, r, early.TaskID)
	accept(t, r, early)
	select {
	case <-started:
		t.Fatal("a task cancelled before it came ran")
	case <-time.After(50 * time.Millisecond):
	}
	if _, res := core.commands(); len(res) != 0 {
		t.Fatalf("results of cancelled tasks: %+v", res)
	}
	if _, err := r.handleCancel(context.Background(), json.RawMessage(`{"task_id":"x"}`)); codeOf(err) != protocol.CodeValidationFailed {
		t.Fatalf("a cancel of no task: %v", err)
	}
}

// Core no longer waits for the task (not_found to its output): its code
// stops, and no result goes.
func TestCommandNotWaitedFor(t *testing.T) {
	core := newFakeCore()
	core.fail = func(typ string, _ int) error {
		if typ == protocol.TypeFactoryCommandOutput {
			return coreerrors.New(protocol.CodeNotFound, "core does not wait for the task")
		}
		return nil
	}
	stopped := make(chan struct{})
	r := newTestRunner(t, FactoryCommandFunc(func(ctx context.Context, task *CommandTask) (CommandResult, error) {
		task.Printf("starting")
		<-ctx.Done()
		close(stopped)
		return CommandResult{}, ctx.Err()
	}), core, 1)
	accept(t, r, commandCall())
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the code was not stopped")
	}
	waitFor(t, "the task to end", func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.running == 0 })
	if _, res := core.commands(); len(res) != 0 {
		t.Fatalf("a result core does not wait for: %+v", res)
	}
}

// A task that prints nothing says it still runs, in empty reports; a report
// whose call was lost goes again with its seq.
func TestCommandHeartbeatAndResend(t *testing.T) {
	core := newFakeCore()
	core.fail = func(typ string, n int) error {
		if typ == protocol.TypeFactoryCommandOutput && n == 1 {
			return errors.New("the call was lost")
		}
		return nil
	}
	started := make(chan struct{}, 1)
	r := newTestRunner(t, waitsForStop(started), core, 1)
	r.heartbeat = 10 * time.Millisecond
	req := commandCall()
	accept(t, r, req)
	<-started
	waitFor(t, "beats", func() bool { outs, _ := core.commands(); return len(outs) >= 3 })
	cancelTask(t, r, req.TaskID)
	outs, _ := core.commands()
	for i, o := range outs {
		if o.Seq != int64(i+1) || len(o.Out) != 0 {
			t.Fatalf("beat %d: %+v", i, o)
		}
	}
	if _, _, calls := core.snapshot(); calls[protocol.TypeFactoryCommandOutput] != len(outs)+1 {
		t.Fatalf("calls %d, reports %d: the lost one not sent again", calls[protocol.TypeFactoryCommandOutput], len(outs))
	}
}

// How the code ended is what core hears: an error, or a panic, fails the
// task; a result not ok is done; a result core would refuse fails the task,
// saying why.
func TestCommandResults(t *testing.T) {
	exit := int64(2)
	for _, c := range []struct {
		name  string
		code  FactoryCommandFunc
		check func(r protocol.FactoryCommandResult) bool
	}{
		{"an error", func(context.Context, *CommandTask) (CommandResult, error) {
			return CommandResult{}, errors.New("the registry is down")
		},
			func(r protocol.FactoryCommandResult) bool {
				return r.State == protocol.EndFailed && r.Err == "the registry is down"
			}},
		{"an error with no message", func(context.Context, *CommandTask) (CommandResult, error) { return CommandResult{}, errors.New("") },
			func(r protocol.FactoryCommandResult) bool { return r.State == protocol.EndFailed && r.Err == "failed" }},
		{"a panic", func(context.Context, *CommandTask) (CommandResult, error) { panic("boom") },
			func(r protocol.FactoryCommandResult) bool {
				return r.State == protocol.EndFailed && strings.Contains(r.Err, "panicked: boom")
			}},
		{"not ok, with an exit", runs(CommandResult{Err: "no such address", Exit: &exit}),
			func(r protocol.FactoryCommandResult) bool {
				return r.State == protocol.EndDone && !r.OK && r.Err == "no such address" && r.Exit != nil && *r.Exit == 2
			}},
		{"ok, an err dropped", runs(CommandResult{OK: true, Err: "ignored"}),
			func(r protocol.FactoryCommandResult) bool { return r.State == protocol.EndDone && r.OK && r.Err == "" }},
		{"data no object", runs(CommandResult{OK: true, Data: []int{1, 2}}),
			func(r protocol.FactoryCommandResult) bool {
				return r.State == protocol.EndFailed && strings.Contains(r.Err, "invalid result: data must be a JSON object")
			}},
		{"data that does not encode", runs(CommandResult{OK: true, Data: map[string]any{"f": func() {}}}),
			func(r protocol.FactoryCommandResult) bool {
				return r.State == protocol.EndFailed && strings.HasPrefix(r.Err, "data: ")
			}},
		{"a long err", runs(CommandResult{Err: strings.Repeat("é", protocol.MaxComposeText)}),
			func(r protocol.FactoryCommandResult) bool {
				return len(r.Err) <= protocol.MaxComposeText && r.Validate() == nil
			}},
	} {
		t.Run(c.name, func(t *testing.T) {
			core := newFakeCore()
			r := newTestRunner(t, c.code, core, 1)
			accept(t, r, commandCall())
			waitFor(t, "the result", func() bool { _, res := core.commands(); return len(res) == 1 })
			_, res := core.commands()
			if !c.check(res[0]) || res[0].Validate() != nil {
				t.Fatalf("result %+v (%v)", res[0], res[0].Validate())
			}
		})
	}
}

// At shutdown, a task still running is stopped, and reports failed.
func TestCommandShutdown(t *testing.T) {
	core := newFakeCore()
	started := make(chan struct{}, 1)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := newCommandRunner(commandSchema(), map[string]FactoryCommand{"whois": waitsForStop(started)}, core,
		transfers{http: http.DefaultClient}, 1, nil, func() *slog.Logger { return quiet })
	r.batch = time.Millisecond
	accept(t, r, commandCall())
	<-started
	r.close(5 * time.Second)
	_, res := core.commands()
	if len(res) != 1 || res[0].State != protocol.EndFailed || res[0].Err != "the factory stopped during the task" {
		t.Fatalf("results %+v", res)
	}
}

// What a task's code reads of its call: a file param's file, a credential
// param's credential, its build's request and its artifact.
func TestCommandTaskReads(t *testing.T) {
	req := commandCall()
	req.Args = map[string]any{"capture": "f-1", "login": "c-1", "logins": []any{"c-1", "c-2"}}
	req.Files = map[string]protocol.BuildFile{"f-1": {ID: "f-1", Name: "edge.pcap"}}
	req.Credentials = map[string]protocol.Credential{"c-1": {ID: "c-1", Type: protocol.CredentialTypePlaintext},
		"c-2": {ID: "c-2", Type: protocol.CredentialTypeKey}}
	req.Build.Artifact = &protocol.BuildRecordArtifact{BuildArtifact: protocol.BuildArtifact{Filename: "a.exe", Size: 3,
		SHA256: strings.Repeat("ab", 32)}, URL: "/api/factory/tasks/t/artifact?sig=x"}
	task := &CommandTask{FactoryCommandRequest: req}
	if f, ok := task.File("capture"); !ok || f.Name != "edge.pcap" {
		t.Fatalf("file: %+v %v", f, ok)
	}
	if _, ok := task.File("login"); ok {
		t.Fatal("a credential read as a file")
	}
	if c, ok := task.Credential("login"); !ok || c.ID != "c-1" {
		t.Fatalf("credential: %+v %v", c, ok)
	}
	if list := task.CredentialList("logins"); len(list) != 2 || list[1].ID != "c-2" {
		t.Fatalf("credential list: %+v", list)
	}
	if b, err := task.BuildRequest(); err != nil || b.BuildID != req.Build.BuildID || b.Target != "dummy" {
		t.Fatalf("build request: %+v %v", b, err)
	}
	if a, ok := task.Artifact(); !ok || a.Name != "a.exe" || a.URL != req.Build.Artifact.URL || a.Size != 3 {
		t.Fatalf("artifact: %+v %v", a, ok)
	}
	req.Build.Artifact.Deleted, req.Build.Artifact.URL = true, ""
	if _, ok := (&CommandTask{FactoryCommandRequest: req}).Artifact(); ok {
		t.Fatal("a deleted artifact")
	}
}

// The output takes what core keeps of a task's, no more.
func TestCommandOutputCap(t *testing.T) {
	o := newCommandOut()
	n, err := o.Write(make([]byte, maxTaskOutput+100))
	if err != nil || n != maxTaskOutput+100 {
		t.Fatalf("write: %d %v", n, err)
	}
	total := 0
	for {
		b, _ := o.take(protocol.MaxFactoryCommandOut)
		if len(b) == 0 {
			break
		}
		total += len(b)
	}
	if total != maxTaskOutput {
		t.Fatalf("queued %d", total)
	}
}
