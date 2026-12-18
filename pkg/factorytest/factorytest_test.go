package factorytest

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/logoscore/logos-golang-factory-core/pkg/factory"
	coreerrors "github.com/logoscore/logos-golang-module-core/pkg/errors"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

var schema = protocol.BuildSchema{
	SchemaVersion: protocol.BuildSchemaV3, Version: 1,
	Channels: []protocol.BuildChannel{{ModuleName: "http", Num: 1, Versions: []int{2}, Kinds: []protocol.BuildKind{{Kind: protocol.KindReverseCall}}}},
	Targets: []protocol.BuildTarget{{ID: "copy", Format: "bin", Platforms: []string{"any/any"},
		Fields: []protocol.FieldSpec{{Key: "input", Num: 1, Type: protocol.FieldFile, Required: true}}}},
}

// copier uploads its input file as the artifact.
var copier = factory.BuilderFunc(func(ctx context.Context, job *factory.Job) (factory.Result, error) {
	f, _ := job.File("input")
	b, err := job.ReadFile(ctx, f)
	if err != nil {
		return factory.Result{}, err
	}
	return factory.Result{}, job.UploadArtifact(ctx, "copy.bin", "", bytes.NewReader(b))
})

func request(input protocol.BuildFile) protocol.BuildRequest {
	return protocol.BuildRequest{
		BuildID: "5b0c4f6e-8a1d-4c2b-9e7f-3d2a1b0c9e8f", Target: "copy", Platform: "any/any", SchemaVersion: 1,
		Values: map[string]any{"input": input.ID},
		Connections: []protocol.BuildConnection{{Endpoint: protocol.ChannelEndpointExport{
			Format: protocol.ChannelEndpointExportV2, Name: "edge", Kind: protocol.KindReverseCall,
			Channel: protocol.ExportChannel{ModuleName: "http", SchemaVersion: 2},
		}}},
		Files: map[string]protocol.BuildFile{input.ID: input},
	}
}

func TestBuild(t *testing.T) {
	st := NewStore(t)
	input := st.File("in-1", "input.bin", "", []byte("payload"))
	res, artifact := Build(t, schema, copier, st, request(input))
	if res.Status != protocol.BuildSucceeded || string(artifact) != "payload" || res.Artifact.SHA256 != input.SHA256 {
		t.Fatalf("result %+v, artifact %q", res, artifact)
	}
}

// commandSchema is schema with a factory command, inspect, that takes a
// capture file.
var commandSchema = func() protocol.BuildSchema {
	s := schema
	s.FactoryCommands = []protocol.FactoryCommand{{ID: "inspect", Label: "Inspect a capture",
		Params: []protocol.FieldSpec{{Key: "capture", Type: protocol.FieldFile, Label: "Capture"}}}}
	return s
}()

// inspect reads its capture, its build's input file and artifact, puts a
// report for the task, and returns more data than goes inline.
var inspect = factory.FactoryCommandFunc(func(ctx context.Context, t *factory.CommandTask) (factory.CommandResult, error) {
	read := func(f protocol.BuildFile, ok bool) string {
		if !ok {
			return "(none)"
		}
		b, err := t.ReadFile(ctx, f)
		if err != nil {
			return "(" + err.Error() + ")"
		}
		return string(b)
	}
	input, ok := t.Build.Files["in-1"]
	t.Printf("capture %s, input %s, artifact %s, from %s", read(t.File("capture")), read(input, ok), read(t.Artifact()), t.Session.PeerAddress)
	report, err := t.PutFile(ctx, "report.txt", "text/plain", strings.NewReader("all clear"))
	if err != nil {
		return factory.CommandResult{}, err
	}
	return factory.CommandResult{OK: true, Data: map[string]any{"blob": strings.Repeat("x", protocol.MaxFactoryCommandInline)},
		Files: []protocol.BuildFile{report}}, nil
})

func TestCommand(t *testing.T) {
	st := NewStore(t)
	sess := Session(commandSchema)
	sess.PeerAddress = "203.0.113.7"
	b := BuildOf(commandSchema, sess)
	b.Files = map[string]protocol.BuildFile{"in-1": st.File("in-1", "input.bin", "", []byte("payload"))}
	b.Artifact = st.BuildArtifact("copy.bin", "", []byte("artifact"))
	call := protocol.FactoryCommandRequest{Command: "inspect", Args: map[string]any{"capture": "cap-1"}, Session: sess, Build: b,
		Files: map[string]protocol.BuildFile{"cap-1": st.File("cap-1", "edge.pcap", "", []byte("pcap"))}}
	out := Command(t, commandSchema, inspect, st, call)
	res := out.Result
	if want := "capture pcap, input payload, artifact artifact, from 203.0.113.7\n"; string(out.Output) != want {
		t.Fatalf("output %q, want %q", out.Output, want)
	}
	if res.State != protocol.EndDone || !res.OK || res.DataFile == "" || len(res.Data) != 0 || len(res.Files) != 1 || res.Validate() != nil {
		t.Fatalf("result %+v", res)
	}
	data, ok := st.Put(res.DataFile)
	if !ok || data.TaskID != res.TaskID || !bytes.Contains(data.Content, []byte(`"blob":"xxx`)) {
		t.Fatalf("its data, put as a file: %+v", data.File)
	}
	report, ok := st.Put(res.Files[0])
	if !ok || string(report.Content) != "all clear" || report.TaskID != res.TaskID {
		t.Fatalf("its report: %+v", report)
	}
}

// A call that names no session gets one, and its build.
func TestCommandDefaults(t *testing.T) {
	st := NewStore(t)
	var got protocol.FactoryCommandRequest
	out := Command(t, commandSchema, factory.FactoryCommandFunc(func(_ context.Context, task *factory.CommandTask) (factory.CommandResult, error) {
		got = task.FactoryCommandRequest
		return factory.CommandResult{OK: true}, nil
	}), st, protocol.FactoryCommandRequest{Command: "inspect"})
	if out.Result.State != protocol.EndDone || got.Session.Number != 1 || got.Session.Target != "copy" || got.Build.BuildID != got.Session.BuildID ||
		got.UploadURL != st.UploadURL(got.TaskID) {
		t.Fatalf("call %+v", got)
	}
	if r, err := got.Build.ReadRequest(); err != nil || r.BuildID != got.Build.BuildID {
		t.Fatalf("its build's request: %+v %v", r, err)
	}
}

func TestBuildFailure(t *testing.T) {
	st := NewStore(t)
	input := st.File("in-1", "input.bin", "", []byte("payload"))
	input.SHA256 = st.File("in-2", "other.bin", "", []byte("other")).SHA256 // the download will not check out
	res, artifact := Build(t, schema, copier, st, request(input))
	if res.Status != protocol.BuildFailed || res.Error.Code != factory.CodeBuildFailed || artifact != nil {
		t.Fatalf("result %+v", res)
	}
}

// stepper plans two steps and reports both.
type stepper struct{ factory.BuilderFunc }

func (stepper) Steps(protocol.BuildRequest) []protocol.BuildStep {
	return []protocol.BuildStep{{ID: "read", Label: "Read the input"}, {ID: "write", Label: "Write the copy"}}
}

func TestRunReportsThePlan(t *testing.T) {
	st := NewStore(t)
	input := st.File("in-1", "input.bin", "", []byte("payload"))
	b := stepper{factory.BuilderFunc(func(ctx context.Context, job *factory.Job) (factory.Result, error) {
		job.Step("read", "")
		job.Step("write", "copying 7 bytes")
		return copier(ctx, job)
	})}
	out := Run(t, schema, b, st, request(input))
	if out.Result.Status != protocol.BuildSucceeded || string(out.Artifact) != "payload" {
		t.Fatalf("result %+v", out.Result)
	}
	if len(out.Steps) != 2 || out.Steps[1].ID != "write" {
		t.Fatalf("plan %+v", out.Steps)
	}
	// Progress is best effort: the last report is there, earlier ones may
	// have been replaced.
	if n := len(out.Progress); n == 0 || out.Progress[n-1].Step != "write" || out.Progress[n-1].Message != "copying 7 bytes" {
		t.Fatalf("progress %+v", out.Progress)
	}
}

// relay runs its input as a file a subtask uploads: it reads the end's
// output, puts it as a file for the task, and runs upload with it.
var relay = factory.ComposerFunc(func(ctx context.Context, c factory.ComposeCall) (factory.Decision, error) {
	if c.Event == factory.Start {
		return factory.RunSubtasks(factory.Subtask{Command: "shell", Args: map[string]any{"command": "cat /etc/hostname"}}), nil
	}
	out, err := c.Out(ctx, c.End)
	if err != nil {
		return factory.Decision{}, err
	}
	f, err := c.PutFile(ctx, "hostname.txt", "text/plain", bytes.NewReader(out))
	if err != nil {
		return factory.Decision{}, err
	}
	return factory.RunSubtasks(factory.Subtask{Command: "upload", Args: map[string]any{"file": f.ID, "path": "/tmp/h"}}), nil
})

func TestCompose(t *testing.T) {
	st := NewStore(t)
	d, err := Compose(t, relay, st, protocol.ComposeRequest{Command: "relay"})
	if err != nil || len(d.Run) != 1 || d.Run[0].Command != "shell" {
		t.Fatalf("start: %+v, %v", d, err)
	}
	// The shell's output came by link; the file put for the task is the
	// store's, named by the upload.
	end := &protocol.ComposeEnd{TaskID: protocol.NewID(), Command: "shell", State: protocol.EndDone, OK: true,
		OutURL: st.Link([]byte("minion-host\n"))}
	d, err = Compose(t, relay, st, protocol.ComposeRequest{Command: "relay", Event: protocol.ComposeEnded, End: end})
	if err != nil || len(d.Run) != 1 {
		t.Fatalf("ended: %+v, %v", d, err)
	}
	id, _ := d.Run[0].Args["file"].(string)
	p, ok := st.Put(id)
	if !ok || string(p.Content) != "minion-host\n" || p.File.Name != "hostname.txt" || p.File.MediaType != "text/plain" {
		t.Fatalf("put %+v (%v)", p, ok)
	}
}

func TestComposeRefusal(t *testing.T) {
	st := NewStore(t)
	failing := factory.ComposerFunc(func(context.Context, factory.ComposeCall) (factory.Decision, error) {
		return factory.RunOwnOp(nil), nil
	})
	// A command with no op of its own has no own op to run: the decision is
	// one core would refuse.
	if _, err := Compose(t, failing, st, protocol.ComposeRequest{Command: "relay"}); coreerrors.Code(err) != factory.CodeInvalidDecision {
		t.Fatalf("err = %v, want %s", err, factory.CodeInvalidDecision)
	}
}

func TestBundleInputArtifactHelper(t *testing.T) {
	st := NewStore(t)
	schema := protocol.BuildSchema{
		SchemaVersion: protocol.BuildSchemaV3,
		Version:       1,
		Targets: []protocol.BuildTarget{{
			ID:           "loader",
			Kind:         protocol.BuildKindBundle,
			Format:       protocol.FormatEXE,
			Platforms:    []string{"windows/amd64"},
			PlatformFrom: "payload",
			Inputs: []protocol.BuildInput{{
				Key:      "payload",
				Required: true,
				Accepts:  &protocol.ArtifactAccepts{Formats: []string{protocol.FormatBin}},
			}},
		}},
	}
	in := st.InputArtifact(protocol.BuildInputArtifact{Platform: "windows/amd64"}, []byte("PIC"))
	b := factory.BuilderFunc(func(ctx context.Context, job *factory.Job) (factory.Result, error) {
		got, ok := job.Input("payload")
		if !ok {
			return factory.Result{}, factory.Fail("no_input", "missing")
		}
		raw, err := job.ReadInput(ctx, got)
		if err != nil {
			return factory.Result{}, err
		}
		return factory.Result{}, job.UploadArtifact(ctx, "out.exe", "", strings.NewReader("EXE:"+string(raw)))
	})
	res, out := Build(t, schema, b, st, protocol.BuildRequest{
		Target:         "loader",
		SchemaVersion:  1,
		Values:         map[string]any{},
		Inputs:         map[string][]string{"payload": {in.BuildID}},
		InputArtifacts: map[string]protocol.BuildInputArtifact{in.BuildID: in},
	})
	if res.Status != protocol.BuildSucceeded || string(out) != "EXE:PIC" {
		t.Fatalf("result=%+v out=%q", res, out)
	}
}
