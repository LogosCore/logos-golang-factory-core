package factory

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/logoscore/logos-golang-protocol/protocol"
)

// Once is what core would see of a build BuildOnce ran: the plan sent with
// the acceptance, the progress reports that reached it, the live log's lines,
// each with its step, and the result. Progress is best effort: a newer report
// replaces one not sent yet, so a step may be missing from Progress. The log
// is whole: its last lines go before the result.
type Once struct {
	Steps    []protocol.BuildStep
	Progress []protocol.BuildProgress
	Log      []protocol.BuildLogLine
	Result   protocol.BuildResult
}

// BuildOnce runs one build in process, without core or a broker, the way Run
// serves a factory.build: req is checked against schema, planned, the builder
// runs with a Job, and what core would receive is returned. Files and the
// artifact move through req's links as in a real build (factorytest.Store
// serves them, at absolute URLs: there is no core whose paths they could
// be). It is for testing builders.
func BuildOnce(ctx context.Context, schema protocol.BuildSchema, b Builder, req protocol.BuildRequest, hc *http.Client) (Once, error) {
	if err := protocol.ValidateBuildSchema(schema); err != nil {
		return Once{}, fmt.Errorf("invalid build schema: %w", err)
	}
	if hc == nil {
		hc = &http.Client{}
	}
	core := &resultTrap{results: make(chan protocol.BuildResult, 1)}
	m := newManager(schema, b, core, hc, "", 1, func() *slog.Logger { return slog.New(slog.DiscardHandler) })
	m.logBatch = 0 // no core to spare: send lines as they come
	defer m.close(0)
	raw, err := json.Marshal(req)
	if err != nil {
		return Once{}, err
	}
	rep, err := m.handleBuild(ctx, raw)
	if err != nil {
		return Once{}, err
	}
	select {
	case r := <-core.results:
		// The last report may still be on its way: the build's goroutines
		// end right after the result.
		done := make(chan struct{})
		go func() {
			m.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
		}
		progress, lines := core.reports()
		return Once{Steps: rep.(protocol.BuildReply).Steps, Progress: progress, Log: lines, Result: r}, nil
	case <-ctx.Done():
		return Once{}, ctx.Err()
	}
}

// ComposeOnce answers one call in process, without core or a broker, the way
// Run serves a factory.compose: req is checked, code runs within the call's
// deadline, and its decision is finished (a large finish's output or data put
// as a file at req's UploadURL) and checked as core checks it. It returns the
// decision core would receive, or the error reply core would get: a
// *coreerrors.Error with its code (CodeComposeFailed, CodeInvalidDecision,
// CodePanic, protocol.CodeValidationFailed). The call's links are absolute
// URLs (factorytest.Store's): there is no core whose paths they could be. It
// is for testing composers.
func originOf(rawURL string) string {
	for _, scheme := range []string{"http://", "https://"} {
		if strings.HasPrefix(rawURL, scheme) {
			rest := rawURL[len(scheme):]
			if slash := strings.IndexByte(rest, '/'); slash >= 0 {
				return rawURL[:len(scheme)+slash]
			}
			return rawURL
		}
	}
	return ""
}

func ComposeOnce(ctx context.Context, code Composer, req protocol.ComposeRequest, hc *http.Client) (protocol.Decision, error) {
	if hc == nil {
		hc = &http.Client{}
	}
	c := newComposer(map[string]Composer{req.Command: code}, transfers{http: hc, core: originOf(req.UploadURL)}, 1, context.Background(),
		func() *slog.Logger { return slog.New(slog.DiscardHandler) })
	raw, err := json.Marshal(req)
	if err != nil {
		return protocol.Decision{}, err
	}
	rep, err := c.handleCompose(ctx, raw)
	if err != nil {
		return protocol.Decision{}, err
	}
	return rep.(protocol.Decision), nil
}

// PreprocessOnce answers one factory.preprocess call in process, without core
// or a broker, the way Run serves it.
func PreprocessOnce(ctx context.Context, schema protocol.BuildSchema, code Preprocessor, req protocol.PreprocessRequest,
	hc *http.Client) (protocol.PreprocessReply, error) {
	if err := protocol.ValidateBuildSchema(schema); err != nil {
		return protocol.PreprocessReply{}, fmt.Errorf("invalid build schema: %w", err)
	}
	if hc == nil {
		hc = &http.Client{}
	}
	r := newProcessRunner(schema, map[string]Preprocessor{req.Command: code}, nil, transfers{http: hc, core: originOf(req.UploadURL)},
		make(chan struct{}, 1), context.Background(), func() *slog.Logger { return slog.New(slog.DiscardHandler) })
	raw, err := json.Marshal(req)
	if err != nil {
		return protocol.PreprocessReply{}, err
	}
	rep, err := r.handlePreprocess(ctx, raw)
	if err != nil {
		return protocol.PreprocessReply{}, err
	}
	return rep.(protocol.PreprocessReply), nil
}

// PrepareCommandsOnce answers one factory.commands.prepare call in process,
// without core or a broker, the way Run serves it.
func PrepareCommandsOnce(ctx context.Context, schema protocol.BuildSchema, code CommandPreparer, req protocol.PrepareCommandsRequest,
	hc *http.Client) (protocol.PrepareCommandsReply, error) {
	if err := protocol.ValidateBuildSchema(schema); err != nil {
		return protocol.PrepareCommandsReply{}, fmt.Errorf("invalid build schema: %w", err)
	}
	if hc == nil {
		hc = &http.Client{}
	}
	r := newPrepareRunner(schema, code, transfers{http: hc},
		make(chan struct{}, 1), context.Background(), func() *slog.Logger { return slog.New(slog.DiscardHandler) })
	raw, err := json.Marshal(req)
	if err != nil {
		return protocol.PrepareCommandsReply{}, err
	}
	rep, err := r.handlePrepare(ctx, raw)
	if err != nil {
		return protocol.PrepareCommandsReply{}, err
	}
	return rep.(protocol.PrepareCommandsReply), nil
}

// PostprocessOnce answers one factory.postprocess call in process, without
// core or a broker, the way Run serves it.
func PostprocessOnce(ctx context.Context, schema protocol.BuildSchema, code Postprocessor, req protocol.PostprocessRequest,
	hc *http.Client) (protocol.PostprocessReply, error) {
	if err := protocol.ValidateBuildSchema(schema); err != nil {
		return protocol.PostprocessReply{}, fmt.Errorf("invalid build schema: %w", err)
	}
	if hc == nil {
		hc = &http.Client{}
	}
	r := newProcessRunner(schema, nil, map[string]Postprocessor{req.Command: code}, transfers{http: hc, core: originOf(req.UploadURL)},
		make(chan struct{}, 1), context.Background(), func() *slog.Logger { return slog.New(slog.DiscardHandler) })
	raw, err := json.Marshal(req)
	if err != nil {
		return protocol.PostprocessReply{}, err
	}
	rep, err := r.handlePostprocess(ctx, raw)
	if err != nil {
		return protocol.PostprocessReply{}, err
	}
	return rep.(protocol.PostprocessReply), nil
}

// CommandOutcome is what core would see of a factory command's task
// CommandOnce ran: what its output reports carried, in order, and its result.
type CommandOutcome struct {
	Output []byte
	Result protocol.FactoryCommandResult
}

// CommandOnce runs one factory command's task in process, without core or a
// broker, the way Run serves a factory.command: req is checked against schema
// (protocol.FactoryCommandRequest.ValidateFor), code runs with a CommandTask,
// and what core would receive is returned: the output and the result (a large
// data put as a file at req's UploadURL). A call the factory refuses comes
// back as the error reply core would get (a *coreerrors.Error with its code).
// The task's links are absolute URLs (factorytest.Store's): there is no core
// whose paths they could be. It is for testing factory commands.
func CommandOnce(ctx context.Context, schema protocol.BuildSchema, code FactoryCommand, req protocol.FactoryCommandRequest,
	hc *http.Client) (CommandOutcome, error) {
	if err := protocol.ValidateBuildSchema(schema); err != nil {
		return CommandOutcome{}, fmt.Errorf("invalid build schema: %w", err)
	}
	if hc == nil {
		hc = &http.Client{}
	}
	core := &commandTrap{results: make(chan protocol.FactoryCommandResult, 1)}
	r := newCommandRunner(schema, map[string]FactoryCommand{req.Command: code}, core, transfers{http: hc}, 1, nil,
		func() *slog.Logger { return slog.New(slog.DiscardHandler) })
	r.batch = 0 // no core to spare: send output as it comes
	defer r.close(0)
	raw, err := json.Marshal(req)
	if err != nil {
		return CommandOutcome{}, err
	}
	if _, err := r.handleCommand(ctx, raw); err != nil {
		return CommandOutcome{}, err
	}
	select {
	case res := <-core.results:
		return CommandOutcome{Output: core.output(), Result: res}, nil
	case <-ctx.Done():
		return CommandOutcome{}, ctx.Err()
	}
}

// HelloOnce runs one factory.hello call in process, without core or a broker,
// the way Run serves factory.hello: req is validated against schema, hook runs
// with a HelloCall, and the validated FactoryHelloReply is returned.
func HelloOnce(ctx context.Context, schema protocol.BuildSchema, hook HelloHook, req protocol.FactoryHelloRequest,
	hc *http.Client, coreURL string) (protocol.FactoryHelloReply, error) {
	if err := protocol.ValidateBuildSchema(schema); err != nil {
		return protocol.FactoryHelloReply{}, fmt.Errorf("invalid build schema: %w", err)
	}
	if err := checkHelloHook(schema, hook); err != nil {
		return protocol.FactoryHelloReply{}, err
	}
	if hc == nil {
		hc = &http.Client{}
	}
	r := newHelloRunner(schema, hook, transfers{http: hc, core: coreURL}, make(chan struct{}, 1), ctx,
		func() *slog.Logger { return slog.New(slog.DiscardHandler) })
	raw, err := json.Marshal(req)
	if err != nil {
		return protocol.FactoryHelloReply{}, err
	}
	out, err := r.handleHello(ctx, raw)
	if err != nil {
		return protocol.FactoryHelloReply{}, err
	}
	return out.(protocol.FactoryHelloReply), nil
}

// commandTrap stands in for core for CommandOnce: it keeps a task's output,
// checking each report as core does, and its result.
type commandTrap struct {
	results chan protocol.FactoryCommandResult
	mu      sync.Mutex
	out     []byte
}

func (c *commandTrap) Call(_ context.Context, typ string, payload, _ any) error {
	switch typ {
	case protocol.TypeFactoryCommandOutput:
		o, ok := payload.(protocol.FactoryCommandOutput)
		if !ok {
			return nil
		}
		if err := o.Validate(); err != nil {
			return fmt.Errorf("an invalid output report: %w", err)
		}
		c.mu.Lock()
		c.out = append(c.out, o.Out...)
		c.mu.Unlock()
	case protocol.TypeFactoryCommandResult:
		if r, ok := payload.(protocol.FactoryCommandResult); ok {
			select {
			case c.results <- r:
			default:
			}
		}
	}
	return nil
}

func (c *commandTrap) output() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.out)
}

// resultTrap stands in for core: it keeps the progress, the log and the
// result.
type resultTrap struct {
	results  chan protocol.BuildResult
	mu       sync.Mutex
	progress []protocol.BuildProgress
	lines    []protocol.BuildLogLine
}

func (c *resultTrap) Call(_ context.Context, typ string, payload, _ any) error {
	switch typ {
	case protocol.TypeFactoryBuildResult:
		if r, ok := payload.(*protocol.BuildResult); ok {
			select {
			case c.results <- *r:
			default:
			}
		}
	case protocol.TypeFactoryBuildProgress:
		if p, ok := payload.(protocol.BuildProgress); ok {
			c.mu.Lock()
			c.progress = append(c.progress, p)
			c.mu.Unlock()
		}
	case protocol.TypeFactoryBuildLog:
		if l, ok := payload.(protocol.BuildLogChunk); ok {
			if err := l.Validate(); err != nil {
				return fmt.Errorf("an invalid log chunk: %w", err)
			}
			c.mu.Lock()
			c.lines = append(c.lines, l.Lines...)
			c.mu.Unlock()
		}
	}
	return nil
}

func (c *resultTrap) reports() ([]protocol.BuildProgress, []protocol.BuildLogLine) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.progress), slices.Clone(c.lines)
}
