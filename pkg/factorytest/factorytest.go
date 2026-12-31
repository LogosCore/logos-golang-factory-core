// Package factorytest runs a factory's builder, composites and factory
// commands in process, for the factory's tests. A Store stands in for core's
// transfer endpoints, at absolute URLs a build's or a call's links can name;
// Run runs one build through the same checks, plan, Job and result as
// factory.Run, and returns what core would receive and the artifact uploaded;
// Compose answers one factory.compose call as factory.Run would; Command runs
// one factory command's task.
package factorytest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/logoscore/logos-golang-factory-core/pkg/factory"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

// Store serves build files and takes artifacts over HTTP, as core's transfer
// endpoints do; and, for a composite's calls, serves what an end's links name
// and takes the files a factory puts for a task.
type Store struct {
	srv     *httptest.Server
	mu      sync.Mutex
	files   map[string][]byte // by path
	uploads map[string][]byte // by path
	put     map[string]Put    // by file id
	links   int
	graphql http.HandlerFunc
}

// Put is a file a factory put for a task: as core keeps it, and its bytes.
type Put struct {
	File    protocol.BuildFile
	TaskID  string
	Content []byte
}

// NewStore starts a Store, closed when the test ends.
func NewStore(t testing.TB) *Store {
	t.Helper()
	s := &Store{files: map[string][]byte{}, uploads: map[string][]byte{}, put: map[string]Put{}}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serve))
	t.Cleanup(s.srv.Close)
	return s
}

// Client returns an HTTP client configured to talk to the Store.
func (s *Store) Client() *http.Client { return s.srv.Client() }

// OnGraphQL registers a handler for POST /api/v1/graphql requests made against
// the Store during factorytest calls.
func (s *Store) OnGraphQL(fn http.HandlerFunc) {
	s.mu.Lock()
	s.graphql = fn
	s.mu.Unlock()
}

func (s *Store) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost && r.URL.Path == "/api/v1/graphql" {
		s.mu.Lock()
		fn := s.graphql
		s.mu.Unlock()
		if fn != nil {
			fn(w, r)
			return
		}
		http.NotFound(w, r)
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.mu.Lock()
		body, ok := s.files[r.URL.Path]
		s.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(body)
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if task, ok := taskFiles(r.URL.Path); ok {
			s.takeFile(w, r, task, body)
			return
		}
		s.mu.Lock()
		s.uploads[r.URL.Path] = body
		s.mu.Unlock()
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// taskFiles reads the task of a path where files are put for it,
// /tasks/{task}/files.
func taskFiles(path string) (string, bool) {
	rest, ok := strings.CutPrefix(path, "/tasks/")
	if !ok {
		return "", false
	}
	task, ok := strings.CutSuffix(rest, "/files")
	return task, ok && task != "" && !strings.Contains(task, "/")
}

// takeFile keeps a file put for task, as core does, and answers with it.
func (s *Store) takeFile(w http.ResponseWriter, r *http.Request, task string, body []byte) {
	name := r.Header.Get(protocol.HeaderFileName)
	if name == "" {
		http.Error(w, "the file needs a name ("+protocol.HeaderFileName+")", http.StatusBadRequest)
		return
	}
	sum := sha256.Sum256(body)
	f := protocol.BuildFile{ID: protocol.NewID(), Name: name, Size: int64(len(body)), SHA256: hex.EncodeToString(sum[:]),
		MediaType: r.Header.Get("Content-Type")}
	f.URL = fmt.Sprintf("%s/tasks/%s/files/%s", s.srv.URL, task, f.ID)
	s.mu.Lock()
	s.put[f.ID] = Put{File: f, TaskID: task, Content: body}
	s.files[strings.TrimPrefix(f.URL, s.srv.URL)] = body
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(f)
}

// UploadURL is where a factory puts files for task: a call's UploadURL.
func (s *Store) UploadURL(task string) string { return s.srv.URL + "/tasks/" + task + "/files" }

// PayloadUploadURL is where a factory uploads a large factory.commands.prepare
// payload for task.
func (s *Store) PayloadUploadURL(task string) string {
	return s.srv.URL + "/tasks/" + task + "/payload"
}

// Payload returns the raw payload uploaded to PayloadUploadURL(task), if any.
func (s *Store) Payload(task string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	body, ok := s.uploads["/tasks/"+task+"/payload"]
	return body, ok
}

// Link serves content at a link of its own, as core serves an end's data or
// output that came by link (protocol.ComposeEnd.DataURL, OutURL).
func (s *Store) Link(content []byte) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.links++
	path := fmt.Sprintf("/links/%d", s.links)
	s.files[path] = content
	return s.srv.URL + path
}

// Put returns a file a factory put for a task, by its id.
func (s *Store) Put(id string) (Put, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.put[id]
	return p, ok
}

// File stores content and returns it as a build request carries it, for
// Request.Files and a file field's value (its ID).
func (s *Store) File(id, name, mediaType string, content []byte) protocol.BuildFile {
	path := "/files/" + id
	s.mu.Lock()
	s.files[path] = content
	s.mu.Unlock()
	sum := sha256.Sum256(content)
	return protocol.BuildFile{ID: id, Name: name, Size: int64(len(content)), SHA256: hex.EncodeToString(sum[:]),
		MediaType: mediaType, URL: s.srv.URL + path}
}

// InputArtifact stores content and returns in populated as a build request
// carries it in Request.InputArtifacts (filling BuildID, Factory, Target,
// Filename, Format, Platform, Size, SHA256 and URL when omitted).
func (s *Store) InputArtifact(in protocol.BuildInputArtifact, content []byte) protocol.BuildInputArtifact {
	in.Source = ""
	in.FileID = ""
	if in.BuildID == "" {
		in.BuildID = protocol.NewID()
	}
	if in.Factory == "" {
		in.Factory = "factory"
	}
	if in.Target == "" {
		in.Target = "target"
	}
	if in.Filename == "" {
		in.Filename = "input.bin"
	}
	if in.Format == "" {
		in.Format = protocol.FormatBin
	}
	if in.Platform == "" {
		in.Platform = "any/any"
	}
	path := "/inputs/" + in.BuildID
	s.mu.Lock()
	s.files[path] = content
	s.mu.Unlock()
	sum := sha256.Sum256(content)
	in.Size = int64(len(content))
	in.SHA256 = hex.EncodeToString(sum[:])
	in.URL = s.srv.URL + path
	return in
}

// InputFile stores content and returns in populated as a user-provided
// BuildFile input in Request.InputArtifacts (setting Source: "file", and
// filling FileID, Filename, Platform, Size, SHA256 and URL when omitted).
func (s *Store) InputFile(in protocol.BuildInputArtifact, content []byte) protocol.BuildInputArtifact {
	in.Source = protocol.BuildInputSourceFile
	in.BuildID = ""
	if in.FileID == "" {
		in.FileID = protocol.NewID()
	}
	if in.Filename == "" {
		in.Filename = "input.bin"
	}
	if in.Platform == "" {
		in.Platform = "any/any"
	}
	path := "/input-files/" + in.FileID
	s.mu.Lock()
	s.files[path] = content
	s.mu.Unlock()
	sum := sha256.Sum256(content)
	in.Size = int64(len(content))
	in.SHA256 = hex.EncodeToString(sum[:])
	in.URL = s.srv.URL + path
	return in
}

// Artifact returns what a build uploaded.
func (s *Store) Artifact(buildID string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	body, ok := s.uploads["/artifacts/"+buildID]
	return body, ok
}

// MaxArtifactSize is the max_size Build gives a request that has none.
const MaxArtifactSize = 64 << 20

// Outcome is what a build Run ran left: what core would have received (the
// plan, the progress reports that reached it, the result) and the artifact
// uploaded (nil when the build failed).
type Outcome struct {
	factory.Once
	Artifact []byte
}

// Run runs builder on req. It fills in what core adds to a request when req
// leaves it out: a build id, the artifact upload URL and max size, and a
// deadline a minute away. A request the factory refuses (it does not fit the
// schema) fails the test.
func Run(t testing.TB, schema protocol.BuildSchema, builder factory.Builder, store *Store, req protocol.BuildRequest) Outcome {
	t.Helper()
	if req.BuildID == "" {
		req.BuildID = protocol.NewID()
	}
	if req.Platform == "" {
		if tgt, ok := schema.Target(req.Target); ok {
			if tgt.PlatformFrom != "" {
				if ids := req.Inputs[tgt.PlatformFrom]; len(ids) == 1 {
					if in, ok := req.InputArtifacts[ids[0]]; ok {
						req.Platform = in.Platform
					}
				}
			} else if len(tgt.Platforms) == 1 {
				req.Platform = tgt.Platforms[0]
			}
		}
	}
	if req.Artifact.UploadURL == "" {
		req.Artifact.UploadURL = store.srv.URL + "/artifacts/" + req.BuildID
	}
	if req.Artifact.MaxSize == 0 {
		req.Artifact.MaxSize = MaxArtifactSize
	}
	if req.Deadline.IsZero() {
		req.Deadline = time.Now().Add(time.Minute)
	}
	ctx, cancel := context.WithDeadline(context.Background(), req.Deadline)
	defer cancel()
	once, err := factory.BuildOnce(ctx, schema, builder, req, store.srv.Client())
	if err != nil {
		t.Fatalf("factory refused the build: %v", err)
	}
	out := Outcome{Once: once}
	if once.Result.Status == protocol.BuildSucceeded {
		out.Artifact, _ = store.Artifact(req.BuildID)
	}
	return out
}

// Compose answers call with code, as factory.Run answers a factory.compose
// (factory.ComposeOnce). It fills in what core adds to a call when call
// leaves it out: the task, session and build ids, seq 1, the start event, a
// deadline a minute away, the store's upload URL for the task, a platform
// (any/any) and an os (linux). It returns the decision core would receive,
// or the error reply core would get (a *coreerrors.Error with its code). A
// call that is not one core sends fails the test.
func Compose(t testing.TB, code factory.Composer, store *Store, call protocol.ComposeRequest) (protocol.Decision, error) {
	t.Helper()
	for _, id := range []*string{&call.TaskID, &call.OperationID, &call.SessionID, &call.BuildID} {
		if *id == "" {
			*id = protocol.NewID()
		}
	}
	if call.Seq == 0 {
		call.Seq = 1
	}
	if call.Event == "" {
		call.Event = protocol.ComposeStart
	}
	if call.Deadline.IsZero() {
		call.Deadline = time.Now().Add(time.Minute)
	}
	if call.UploadURL == "" {
		call.UploadURL = store.UploadURL(call.TaskID)
	}
	if call.Platform == "" {
		call.Platform = "any/any"
	}
	if call.OS == "" {
		call.OS = "linux"
	}
	if call.Commands == nil {
		call.Commands = []string{}
	}
	if err := call.Validate(); err != nil {
		t.Fatalf("not a call core sends: %v", err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), call.Deadline)
	defer cancel()
	return factory.ComposeOnce(ctx, code, call, store.srv.Client())
}

// Preprocess answers call with code, as factory.Run answers a
// factory.preprocess (factory.PreprocessOnce). It fills in missing IDs,
// deadline, upload URL, target, platform and os from schema when omitted.
func Preprocess(t testing.TB, schema protocol.BuildSchema, code factory.Preprocessor, store *Store,
	call protocol.PreprocessRequest) (protocol.PreprocessReply, error) {
	t.Helper()
	if store == nil {
		store = NewStore(t)
	}
	for _, id := range []*string{&call.TaskID, &call.OperationID, &call.SessionID, &call.BuildID} {
		if *id == "" {
			*id = protocol.NewID()
		}
	}
	if call.Deadline.IsZero() {
		call.Deadline = time.Now().Add(time.Minute)
	}
	if call.UploadURL == "" {
		call.UploadURL = store.UploadURL(call.TaskID)
	}
	if call.Target == "" && len(schema.Targets) > 0 {
		call.Target = schema.Targets[0].ID
	}
	if call.Platform == "" {
		call.Platform = "any/any"
		if len(schema.Targets) > 0 && len(schema.Targets[0].Platforms) > 0 {
			call.Platform = schema.Targets[0].Platforms[0]
		}
	}
	if call.OS == "" {
		call.OS = "linux"
	}
	if err := call.Validate(); err != nil {
		t.Fatalf("not a call core sends: %v", err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), call.Deadline)
	defer cancel()
	return factory.PreprocessOnce(ctx, schema, code, call, store.srv.Client())
}

// Postprocess answers call with code, as factory.Run answers a
// factory.postprocess (factory.PostprocessOnce). It fills in missing IDs,
// deadline, upload URL, target, platform and os from schema when omitted.
func Postprocess(t testing.TB, schema protocol.BuildSchema, code factory.Postprocessor, store *Store,
	call protocol.PostprocessRequest) (protocol.PostprocessReply, error) {
	t.Helper()
	if store == nil {
		store = NewStore(t)
	}
	for _, id := range []*string{&call.TaskID, &call.OperationID, &call.SessionID, &call.BuildID} {
		if *id == "" {
			*id = protocol.NewID()
		}
	}
	if call.Deadline.IsZero() {
		call.Deadline = time.Now().Add(time.Minute)
	}
	if call.UploadURL == "" {
		call.UploadURL = store.UploadURL(call.TaskID)
	}
	if call.Target == "" && len(schema.Targets) > 0 {
		call.Target = schema.Targets[0].ID
	}
	if call.Platform == "" {
		call.Platform = "any/any"
		if len(schema.Targets) > 0 && len(schema.Targets[0].Platforms) > 0 {
			call.Platform = schema.Targets[0].Platforms[0]
		}
	}
	if call.OS == "" {
		call.OS = "linux"
	}
	if err := call.Validate(); err != nil {
		t.Fatalf("not a call core sends: %v", err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), call.Deadline)
	defer cancel()
	return factory.PostprocessOnce(ctx, schema, code, call, store.srv.Client())
}

// PrepareCommands answers call with code, as factory.Run answers a
// factory.commands.prepare (factory.PrepareCommandsOnce). It fills in missing
// IDs, action ("add"), ops (from schema), deadline, upload URL, target,
// platform, os and build.schema_version when omitted, and returns both the
// wire reply and the effective payload bytes (inline or uploaded to store).
func PrepareCommands(t testing.TB, schema protocol.BuildSchema, code factory.CommandPreparer, store *Store,
	call protocol.PrepareCommandsRequest) (protocol.PrepareCommandsReply, []byte, error) {
	t.Helper()
	if store == nil {
		store = NewStore(t)
	}
	for _, id := range []*string{&call.TaskID, &call.OperationID, &call.SessionID, &call.BuildID} {
		if *id == "" {
			*id = protocol.NewID()
		}
	}
	if call.Action == "" {
		call.Action = protocol.PrepareActionAdd
	}
	if len(call.Ops) == 0 && len(call.Commands) > 0 {
		for _, id := range call.Commands {
			if cmd, ok := schema.Command(id); ok {
				call.Ops = append(call.Ops, cmd.Op)
			}
		}
	}
	if call.Deadline.IsZero() {
		call.Deadline = time.Now().Add(time.Minute)
	}
	if call.UploadURL == "" {
		call.UploadURL = store.PayloadUploadURL(call.TaskID)
	}
	if call.Target == "" {
		for _, tgt := range schema.Targets {
			if !tgt.IsBundle() {
				call.Target = tgt.ID
				break
			}
		}
	}
	if call.Platform == "" {
		if tgt, ok := schema.Target(call.Target); ok && len(tgt.Platforms) > 0 {
			call.Platform = tgt.Platforms[0]
		} else {
			call.Platform = "any/any"
		}
	}
	if call.OS == "" {
		osName, _, _ := strings.Cut(call.Platform, "/")
		if osName == "" || osName == "any" {
			osName = "linux"
		}
		call.OS = osName
	}
	if call.Build.SchemaVersion == 0 {
		call.Build.SchemaVersion = schema.Version
	}
	if err := call.Validate(); err != nil {
		t.Fatalf("not a call core sends: %v", err)
	}
	ctx, cancel := context.WithDeadline(context.Background(), call.Deadline)
	defer cancel()
	rep, err := factory.PrepareCommandsOnce(ctx, schema, code, call, store.srv.Client())
	if err != nil {
		return rep, nil, err
	}
	if rep.PayloadUploaded {
		b, ok := store.Payload(call.TaskID)
		if !ok {
			t.Fatalf("reply set payload_uploaded without uploading to store")
		}
		return rep, b, nil
	}
	return rep, rep.Payload, nil
}

// BuildArtifact serves content as a session's build's artifact, as a factory
// command's call names it (protocol.BuildRecord.Artifact).
func (s *Store) BuildArtifact(filename, mediaType string, content []byte) *protocol.BuildRecordArtifact {
	sum := sha256.Sum256(content)
	return &protocol.BuildRecordArtifact{BuildArtifact: protocol.BuildArtifact{Filename: filename, Size: int64(len(content)),
		SHA256: hex.EncodeToString(sum[:]), MediaType: mediaType}, URL: s.Link(content)}
}

// Session is a session of schema's first target, on its first platform, as
// a factory command's call carries it: number 1, its hello the platform's os
// and arch, its build a new one's. Fields a test needs can be set on it.
func Session(schema protocol.BuildSchema) protocol.SessionRecord {
	target, platform := "", "any/any"
	for _, t := range schema.Targets {
		if !t.IsBundle() {
			target = t.ID
			if len(t.Platforms) > 0 {
				platform = t.Platforms[0]
			}
			break
		}
	}
	if target == "" && len(schema.Targets) > 0 {
		target = schema.Targets[0].ID
		if len(schema.Targets[0].Platforms) > 0 {
			platform = schema.Targets[0].Platforms[0]
		}
	}
	os, arch, _ := strings.Cut(platform, "/")
	return protocol.SessionRecord{SessionID: protocol.NewID(), Number: 1, OperationID: protocol.NewID(), BuildID: protocol.NewID(),
		Target: target, Platform: platform, CreatedAt: time.Now().UTC(), Hello: protocol.SessionHello{OS: os, Arch: arch}}
}

// BuildOf is session's build as a factory command's call carries it: its
// target and platform, made a minute before, its request a factory.build
// payload of the build's id, target, platform and schema version. Fields a
// test needs can be set on it (Request, Files, Artifact).
func BuildOf(schema protocol.BuildSchema, session protocol.SessionRecord) protocol.BuildRecord {
	req, _ := json.Marshal(map[string]any{"build_id": session.BuildID, "target": session.Target, "platform": session.Platform,
		"schema_version": schema.Version})
	return protocol.BuildRecord{BuildID: session.BuildID, Target: session.Target, Platform: session.Platform,
		SchemaVersion: schema.Version, CreatedAt: session.CreatedAt.Add(-time.Minute), Request: req}
}

// Command runs code on call, as factory.Run runs a factory.command
// (factory.CommandOnce), and returns what core would receive: the task's
// output and its result. It fills in what core adds to a call when call
// leaves it out: the task id, a session and its build (Session, BuildOf; a
// session made for a build call names, or a build for its session), and the
// store's upload URL for the task. A call that is not one core sends for
// schema, or that the factory refuses, fails the test.
func Command(t testing.TB, schema protocol.BuildSchema, code factory.FactoryCommand, store *Store, call protocol.FactoryCommandRequest) factory.CommandOutcome {
	t.Helper()
	if call.TaskID == "" {
		call.TaskID = protocol.NewID()
	}
	switch {
	case call.Session.SessionID == "" && call.Build.BuildID == "":
		call.Session = Session(schema)
		call.Build = BuildOf(schema, call.Session)
	case call.Session.SessionID == "":
		s := Session(schema)
		s.BuildID, s.Target, s.Platform = call.Build.BuildID, call.Build.Target, call.Build.Platform
		call.Session = s
	case call.Build.BuildID == "":
		call.Build = BuildOf(schema, call.Session)
	}
	if call.UploadURL == "" {
		call.UploadURL = store.UploadURL(call.TaskID)
	}
	if err := call.ValidateFor(schema); err != nil {
		t.Fatalf("not a call core sends: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := factory.CommandOnce(ctx, schema, code, call, store.srv.Client())
	if err != nil {
		t.Fatalf("factory refused the call: %v", err)
	}
	return out
}

// Build is Run for a test that only needs the result core would receive and
// the artifact uploaded (nil when the build failed).
func Build(t testing.TB, schema protocol.BuildSchema, builder factory.Builder, store *Store, req protocol.BuildRequest) (protocol.BuildResult, []byte) {
	t.Helper()
	out := Run(t, schema, builder, store, req)
	return out.Result, out.Artifact
}
