// Package factory runs a Logos factory module: module-core's control-plane
// session as module type "factory", with the factory's build schema declared
// at registration and its builds served on the rpc_queue.
//
// A factory implements Builder, and Planner to name the steps of each build.
// For each factory.build core sends, Run checks the request against the
// schema, accepts it with the build's plan (or replies busy), and calls Build
// with a Job: the request, the plan and the step it is on, a build log, the
// request's files and the artifact upload. When Build returns, Run sends
// factory.build.result to core until core acknowledges it or the build's
// deadline passes. See the docs repo: contracts/minion-build.md.
//
// Every factory is managed for its builds: Run adds a builds section to the
// factory's management (manage.go), with the build limit, drain and resume,
// and build counters, next to whatever the factory declares itself.
package factory

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/logoscore/logos-golang-factory-core/pkg/codeclink"
	"github.com/logoscore/logos-golang-module-core/pkg/coretls"
	"github.com/logoscore/logos-golang-module-core/pkg/lifecycle"
	"github.com/logoscore/logos-golang-module-core/pkg/mgmt"
	"github.com/logoscore/logos-golang-module-core/pkg/module"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

// ModuleType is the module type every factory registers with.
const ModuleType = protocol.ServiceFactory

// RPCQueue is a factory instance's rpc_queue: logos.factory.rpc.<instance>.
func RPCQueue(instance string) string { return module.RPCQueue(ModuleType, instance) }

// Defaults.
const (
	DefaultMaxConcurrentBuilds = 1
	// DefaultShutdownGrace is how long Run waits at shutdown for the builds
	// it cancelled to report before it deregisters.
	DefaultShutdownGrace = 10 * time.Second
)

// Builder builds minions.
type Builder interface {
	// Build builds one minion from job and uploads its artifact with
	// job.UploadArtifact, reporting each step of the plan it starts with
	// job.Step. It must return when ctx is done: the build was cancelled, ran
	// out of time, or the factory is stopping. An error fails the build; Fail
	// gives it a code of the factory's own.
	Build(ctx context.Context, job *Job) (Result, error)
}

// Planner is a Builder that names the steps of a build before it starts.
// A builder without it has one step, DefaultSteps.
type Planner interface {
	// Steps is the plan for a build of req, a request that fits the schema:
	// the steps Build goes through, in order, for these parameters (a step
	// that will not run for them is left out). Core gets it with the
	// acceptance and shows it as the build's pipeline. It must be quick and
	// valid (protocol.ValidateBuildSteps); an invalid plan is logged and
	// DefaultSteps used instead.
	Steps(req protocol.BuildRequest) []protocol.BuildStep
}

// DefaultStep is the one step of a builder that does not plan.
var DefaultStep = protocol.BuildStep{ID: "build", Label: "Build"}

// DefaultSteps is the plan of a builder that does not plan.
func DefaultSteps() []protocol.BuildStep { return []protocol.BuildStep{DefaultStep} }

// BuilderFunc adapts a function to Builder.
type BuilderFunc func(ctx context.Context, job *Job) (Result, error)

// Build calls f.
func (f BuilderFunc) Build(ctx context.Context, job *Job) (Result, error) { return f(ctx, job) }

// Result is what a successful build reports next to its artifact. What the
// minion can do is no part of it: the commands of the request
// (Job.HasCommand), which the builder builds in, all of them or fails.
type Result struct {
	// Warnings are shown with the build, e.g. "debug build: strings are not
	// obfuscated".
	Warnings []string
	// Traits are build-time capability or ABI traits to record on the
	// artifact (e.g. protocol.TraitSigned, protocol.TraitDebug). Each must be
	// declared in the target's Traits or OptionalTraits; factory-core merges
	// them with the target's static Traits in declaration order.
	Traits []string
	// Metadata are schema-declared structured output values for the artifact
	// (BuildSchema.Metadata and BuildTarget.Metadata), validated against
	// schema.PlatformMetadata(target, platform) before factory.build.result
	// is sent. Never write secret metadata values to logs, progress messages
	// or Job.Log.
	Metadata map[string]any
}

// Failure is a build error with a code of the factory's own, such as
// "compile_failed", reported in the result. Any other error is reported as
// "build_failed".
type Failure struct {
	Code    string
	Message string
}

func (f *Failure) Error() string { return f.Code + ": " + f.Message }

// Fail returns a Failure. code must match ^[a-z0-9][a-z0-9_.-]{0,62}$, or
// the build is reported as "build_failed".
func Fail(code, message string) error { return &Failure{Code: code, Message: message} }

// Config describes a factory instance.
type Config struct {
	// Config is the module session. Identity.ModuleType defaults to
	// ModuleType; any other is refused. Handlers may not take the build
	// operations, which Run serves itself. Core defaults to a new client.
	//
	// Management is the factory's own: Run adds the builds section to it,
	// so its manifest cannot use the section's keys (manage.go), and one
	// server serves one Run. Without it, Run makes the management of just
	// the builds section, which Logs can be served with.
	module.Config
	// Build is the build schema declared at registration. Required.
	Build *protocol.BuildSchema
	// Dev registers a development instance (protocol.RegisterFieldDev):
	// core offers it only the builds pinned to it, and runs on it only the
	// factory and composite commands of those builds' sessions.
	Dev bool
	// Builder builds the minions. Required.
	Builder Builder
	// MaxConcurrentBuilds is how many builds run at once; a factory.build
	// beyond it is refused with busy. Defaults to DefaultMaxConcurrentBuilds.
	// It is where the max_concurrent_builds property starts.
	MaxConcurrentBuilds int
	// HTTPClient downloads build files from core and uploads artifacts to
	// it. It needs no timeout of its own: every transfer is bounded by its
	// build's deadline. Defaults to module-core's coretls.Client: core's TLS
	// trust from the environment, as the module's other calls to core.
	HTTPClient *http.Client
	// ShutdownGrace defaults to DefaultShutdownGrace.
	ShutdownGrace time.Duration
	// Codec translates the layers of the minions' codec that are the
	// factory's own: required when Build names a suite or an envelope of
	// the factory's own (protocol.BuildSchema.Translates), refused
	// otherwise. Run keeps the factory link open for it (pkg/codeclink).
	Codec codeclink.Codec
	// CoreURL is core's base URL, http(s)://host[:port] (the channels'
	// sync call's: LOGOS_CORE_BASE_URL). Required: a factory.build's links
	// are paths on it (core streams the build's files and takes its
	// artifact), and the factory link opens on it, as do a composite's call's
	// links.
	CoreURL string
	// Preprocessors are the code of the schema's commands that declare
	// Preprocess, by command id (process.go): one for each, and for no other
	// id. Run serves factory.preprocess for them.
	Preprocessors map[string]Preprocessor
	// Postprocessors are the code of the schema's commands that declare
	// Postprocess, by command id (process.go): one for each, and for no other
	// id. Run serves factory.postprocess for them.
	Postprocessors map[string]Postprocessor
	// Composers are the code of the schema's composite commands, by command
	// id (compose.go): one for each composite command of Build, and for no
	// other id. Run serves factory.compose for them.
	Composers map[string]Composer
	// CommandPreparer builds or validates dynamic command payloads for live
	// sessions (dynamic_commands.go): required when Build declares dynamic
	// commands with add or remove_prepare, refused otherwise. Run serves
	// factory.commands.prepare for it.
	CommandPreparer CommandPreparer
	// HelloHook handles factory.hello calls when a minion says hello
	// (hello_hook.go): required when Build declares an enabled hello_hook on
	// the schema or any minion target, refused otherwise. Run serves
	// factory.hello for it.
	HelloHook HelloHook
	// MaxConcurrentDecisions is how many factory.compose, factory.preprocess,
	// factory.postprocess, factory.commands.prepare and factory.hello calls are
	// answered at once; one past it is answered busy, and core calls again.
	// Defaults to
	// DefaultMaxConcurrentDecisions.
	MaxConcurrentDecisions int
	// FactoryCommands are the code of the schema's factory commands, by
	// command id (commands.go): one for each factory command of Build, and
	// for no other id. Run serves factory.command and factory.command.cancel
	// for them.
	FactoryCommands map[string]FactoryCommand
	// MaxConcurrentCommands is how many factory commands' tasks run at
	// once; a factory.command past it is answered busy, and core offers the
	// task to another instance, or again. Defaults to
	// DefaultMaxConcurrentCommands. Draining the instance (its builds
	// section) stops new tasks too.
	MaxConcurrentCommands int
}

// checkComposers checks that code is the code of the schema's composite
// commands: one Composer for each, and none for another id.
func checkComposers(schema protocol.BuildSchema, code map[string]Composer) error {
	composite := map[string]bool{}
	for _, c := range schema.Commands {
		if !c.Composite {
			continue
		}
		composite[c.ID] = true
		if code[c.ID] == nil {
			return fmt.Errorf("the build schema's composite command %q needs its code: Composers[%q] is required", c.ID, c.ID)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(code)) {
		if !composite[id] {
			return fmt.Errorf("the build schema has no composite command %q: Composers names it", id)
		}
	}
	return nil
}

// Run keeps the factory registered and serving builds until ctx is
// cancelled. Then it cancels the running builds, waits up to ShutdownGrace
// for them to report, deregisters and returns nil. It returns an error only
// for an invalid Config.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Identity.ModuleType == "" {
		cfg.Identity.ModuleType = ModuleType
	}
	if cfg.Identity.ModuleType != ModuleType {
		return fmt.Errorf("factory: module type must be %q, got %q", ModuleType, cfg.Identity.ModuleType)
	}
	if cfg.Build == nil {
		return errors.New("factory: Build schema is required")
	}
	if err := protocol.ValidateBuildSchema(*cfg.Build); err != nil {
		return fmt.Errorf("factory: invalid build schema: %w", err)
	}
	if cfg.Builder == nil {
		return errors.New("factory: Builder is required")
	}
	if cfg.CoreURL == "" {
		return errors.New("factory: CoreURL is required: builds download their files from core and upload their artifacts to it")
	}
	if _, err := codeclink.LinkURL(cfg.CoreURL); err != nil {
		return fmt.Errorf("factory: %w", err)
	}
	// A codec of the factory's own: its names are the module's, and Run
	// keeps the factory link it is called over (docs: Codecs).
	switch translates := cfg.Build.Translates(); {
	case translates && cfg.Codec == nil:
		return fmt.Errorf("factory: the build schema names a codec of the factory's own (%s): Codec is required",
			strings.Join(cfg.Build.FactoryCodecs(), ", "))
	case !translates && cfg.Codec != nil:
		return errors.New("factory: Codec is for a build schema that names a suite or an envelope of the factory's own")
	case translates:
		if err := protocol.ValidateCodecOwner(*cfg.Build, cfg.Identity.ModuleName); err != nil {
			return fmt.Errorf("factory: %w", err)
		}
	}
	if err := checkComposers(*cfg.Build, cfg.Composers); err != nil {
		return fmt.Errorf("factory: %w", err)
	}
	if err := checkProcessors(*cfg.Build, cfg.Preprocessors, cfg.Postprocessors); err != nil {
		return fmt.Errorf("factory: %w", err)
	}
	if err := checkCommandPreparer(*cfg.Build, cfg.CommandPreparer); err != nil {
		return fmt.Errorf("factory: %w", err)
	}
	if err := checkHelloHook(*cfg.Build, cfg.HelloHook); err != nil {
		return fmt.Errorf("factory: %w", err)
	}
	if err := checkFactoryCommands(*cfg.Build, cfg.FactoryCommands); err != nil {
		return fmt.Errorf("factory: %w", err)
	}
	switch {
	case cfg.MaxConcurrentBuilds == 0:
		cfg.MaxConcurrentBuilds = DefaultMaxConcurrentBuilds
	case cfg.MaxConcurrentBuilds < 0:
		return errors.New("factory: MaxConcurrentBuilds must not be negative")
	}
	switch {
	case cfg.MaxConcurrentDecisions == 0:
		cfg.MaxConcurrentDecisions = DefaultMaxConcurrentDecisions
	case cfg.MaxConcurrentDecisions < 0:
		return errors.New("factory: MaxConcurrentDecisions must not be negative")
	}
	switch {
	case cfg.MaxConcurrentCommands == 0:
		cfg.MaxConcurrentCommands = DefaultMaxConcurrentCommands
	case cfg.MaxConcurrentCommands < 0:
		return errors.New("factory: MaxConcurrentCommands must not be negative")
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = DefaultShutdownGrace
	}
	if cfg.HTTPClient == nil {
		hc, err := coretls.Client()
		if err != nil {
			return fmt.Errorf("factory: core TLS settings: %w", err)
		}
		cfg.HTTPClient = hc
	}
	if cfg.Core == nil {
		cfg.Core = lifecycle.NewCoreClient()
	}
	for _, typ := range []string{protocol.TypeFactoryBuild, protocol.TypeFactoryBuildCancel, protocol.TypeFactoryCompose,
		protocol.TypeFactoryPreprocess, protocol.TypeFactoryPostprocess, protocol.TypeFactoryCommandsPrepare,
		protocol.TypeFactoryHello, protocol.TypeFactoryCommand, protocol.TypeFactoryCommandCancel} {
		if _, taken := cfg.Handlers[typ]; taken {
			return fmt.Errorf("factory: Handlers must not take %q", typ)
		}
	}
	logger := func() *slog.Logger {
		if cfg.Logger != nil {
			return cfg.Logger
		}
		return slog.Default()
	}

	m := newManager(*cfg.Build, cfg.Builder, cfg.Core, cfg.HTTPClient, cfg.CoreURL, cfg.MaxConcurrentBuilds, logger)
	mc := cfg.Config
	mc.Handlers = maps.Clone(cfg.Handlers)
	if mc.Handlers == nil {
		mc.Handlers = map[string]mgmt.HandlerFunc{}
	}
	mc.Handlers[protocol.TypeFactoryBuild] = m.handleBuild
	mc.Handlers[protocol.TypeFactoryBuildCancel] = m.handleCancel
	if len(cfg.Composers) > 0 {
		comp := newComposer(cfg.Composers, transfers{http: cfg.HTTPClient, core: cfg.CoreURL}, cfg.MaxConcurrentDecisions, ctx, logger)
		mc.Handlers[protocol.TypeFactoryCompose] = comp.handleCompose
	}
	decisionSlots := make(chan struct{}, cfg.MaxConcurrentDecisions)
	if len(cfg.Preprocessors) > 0 || len(cfg.Postprocessors) > 0 {
		proc := newProcessRunner(*cfg.Build, cfg.Preprocessors, cfg.Postprocessors, transfers{http: cfg.HTTPClient, core: cfg.CoreURL},
			decisionSlots, ctx, logger)
		if len(cfg.Preprocessors) > 0 {
			mc.Handlers[protocol.TypeFactoryPreprocess] = proc.handlePreprocess
		}
		if len(cfg.Postprocessors) > 0 {
			mc.Handlers[protocol.TypeFactoryPostprocess] = proc.handlePostprocess
		}
	}
	if cfg.CommandPreparer != nil {
		prep := newPrepareRunner(*cfg.Build, cfg.CommandPreparer, transfers{http: cfg.HTTPClient, core: cfg.CoreURL},
			decisionSlots, ctx, logger)
		mc.Handlers[protocol.TypeFactoryCommandsPrepare] = prep.handlePrepare
	}
	if cfg.HelloHook != nil {
		hh := newHelloRunner(*cfg.Build, cfg.HelloHook, transfers{http: cfg.HTTPClient, core: cfg.CoreURL},
			decisionSlots, ctx, logger)
		mc.Handlers[protocol.TypeFactoryHello] = hh.handleHello
	}
	var cmds *commandRunner
	if len(cfg.FactoryCommands) > 0 {
		cmds = newCommandRunner(*cfg.Build, cfg.FactoryCommands, cfg.Core, transfers{http: cfg.HTTPClient, core: cfg.CoreURL},
			cfg.MaxConcurrentCommands, m.isDraining, logger)
		mc.Handlers[protocol.TypeFactoryCommand] = cmds.handleCommand
		mc.Handlers[protocol.TypeFactoryCommandCancel] = cmds.handleCancel
	}
	// closeAll stops the builds and the factory commands' tasks at once, and
	// waits up to grace for both to report.
	closeAll := func(grace time.Duration) {
		var wg sync.WaitGroup
		if cmds != nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cmds.close(grace)
			}()
		}
		m.close(grace)
		wg.Wait()
	}
	opts := []lifecycle.Option{lifecycle.WithRegisterField(protocol.RegisterFieldBuild, *cfg.Build)}
	if cfg.Dev {
		opts = append(opts, lifecycle.WithRegisterField(protocol.RegisterFieldDev, true))
	}
	mc.Options = append(opts, cfg.Options...)
	if err := manage(&mc, m); err != nil {
		closeAll(0)
		return fmt.Errorf("factory: %w", err)
	}

	// The session outlives ctx: builds cancelled at shutdown still report to
	// core, and only then does the factory deregister.
	sessionCtx, stopSession := context.WithCancel(context.WithoutCancel(ctx))
	defer stopSession()
	done := make(chan error, 1)
	go func() { done <- module.Run(sessionCtx, mc) }()
	linkDone := make(chan struct{})
	linkCtx, stopLink := context.WithCancel(ctx)
	defer stopLink()
	go func() {
		defer close(linkDone)
		if cfg.Codec == nil {
			return
		}
		// Refused (403) until the instance is registered: the link backs off
		// and opens once it is.
		_ = codeclink.Run(linkCtx, codeclink.Options{BaseURL: cfg.CoreURL, Instance: cfg.Identity.Instance, Codec: cfg.Codec,
			Logger: logger()})
	}()
	select {
	case err := <-done: // an invalid module config; nothing was served
		stopLink()
		<-linkDone
		closeAll(0)
		return err
	case <-ctx.Done():
	}
	<-linkDone
	closeAll(cfg.ShutdownGrace)
	stopSession()
	return <-done
}
