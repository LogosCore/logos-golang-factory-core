# logos-golang-factory-core

Go SDK for Logos factory modules: the modules that build minions. It builds on
[`logos-golang-module-core`](https://github.com/logoscore/logos-golang-module-core)
(registration, liveness, management, logs) and adds what a factory does: it
declares a build schema at registration and serves builds.

The contract is the Minion Build page of the docs repo
(`contracts/minion-build.md`).

## Usage

A factory declares its build schema and implements `Builder`, and `Planner`
to name the steps of each build:

```go
type builder struct{}

// Steps is the plan for a build of req: core shows it as the build's pipeline.
func (builder) Steps(req protocol.BuildRequest) []protocol.BuildStep {
	return []protocol.BuildStep{{ID: "render", Label: "Render"}, {ID: "upload", Label: "Upload"}}
}

func (builder) Build(ctx context.Context, job *factory.Job) (factory.Result, error) {
	job.Step("render", "writing the minion")
	minion := render(job.Request) // values, commands, connections, files
	job.Step("upload", "")
	if err := job.UploadArtifact(ctx, "minion.json", "application/json", minion); err != nil {
		return factory.Result{}, err
	}
	return factory.Result{}, nil
}

schema := protocol.BuildSchema{ /* targets, fields, channels, commands */ }
err := factory.Run(ctx, factory.Config{
	Config: module.Config{
		AMQPURL:  amqpURL,
		Identity: lifecycle.Identity{ModuleName: "bob", Instance: "bob-1", Version: version},
	},
	Build:   &schema,
	Builder: builder{},
	CoreURL: os.Getenv("LOGOS_CORE_BASE_URL"), // https://core.example.com
})
```

`CoreURL` is required: a build's files and its artifact go through core
(`GET` and `PUT` on the links a `factory.build` carries, paths on core's
address), wherever the factory runs. Without an `HTTPClient`, they go with
module-core's `coretls.Client()`: core over HTTPS with a certificate no
system trusts (`LOGOS_CORE_CA_FILE`, `LOGOS_CORE_CERT_SHA256`,
`LOGOS_CORE_TLS_INSECURE`), as the module's other calls to core.

A builder that does not plan (a `BuilderFunc`, say) has one step,
`factory.DefaultStep` (`build`).

## What Run does for a build

- Checks each `factory.build` against the schema (`protocol.ValidateBuildRequest`)
  and replies at once: accepted with the build's plan (`Planner.Steps`; an
  invalid plan is logged and `DefaultSteps` sent instead), `validation_failed`,
  `unsupported_version` (another schema version), or `busy` (the build limit
  already running, the instance drained, or the factory stopping).
- Answers a repeated build id with the same plan,
  without building twice, and sends a finished build's result again.
- Runs `Builder.Build` with a context that ends at the build's deadline, when
  core cancels it (`factory.build.cancel`, or `not_found` on progress), or when
  the factory stops.
- Sends `factory.build.result` to core until core replies or the deadline
  passes. A builder error becomes a failed result: `Fail(code, message)` for a
  code of the factory's own, otherwise `build_failed`; the SDK's own codes are
  `no_artifact`, `invalid_result`, `timeout`, `shutdown` and `panic`.
- At shutdown it cancels running builds, gives them `ShutdownGrace` to report,
  then deregisters.

The `Job` a builder gets carries the request and target, the plan (`Steps`)
and `Step` to report the step it is on (best effort, never blocks; a step
outside the plan is dropped and logged once), a build log (`Log`, `Logf`:
sent to core as it is written, line by line, each line with its step and
time, `factory.build.log`; its last 64 KiB also go with the result), `File`, `ReadFile` and `Download` (checked by
size and SHA-256), and `UploadArtifact` (computes the size and SHA-256,
enforces `max_size`).

The schema's `commands` are what the minions can do. The operator picks a
build's, the target's required ones among them, and the request carries them
(`Request.Commands`, `HasCommand`): the builder builds those in and no others,
or fails the build when it cannot.

## Management

Every factory is managed for its builds. Run adds a **builds section** to the
factory's management (`mgmt.Server.Extend`), next to whatever the factory
declares itself in `module.Config.Management`, or as its whole management when
it declares none:

| | |
|---|---|
| Property | `max_concurrent_builds` (live; starts at `MaxConcurrentBuilds`) |
| Actions | `drain` (take no new builds; running ones finish), `resume`; each available only when it changes something (`available_when` on `draining`) |
| Status | `builds_running`, `builds_accepted_total`, `builds_succeeded_total`, `builds_failed_total`, `builds_cancelled_total`, `builds_refused_total`, `last_build_failure`, `last_build_failure_at`, `draining` |

These keys are taken: a factory's own manifest cannot use them. The live log
tail works like any module's: pass `module.Config.Logs` (a `logstream.Hub`
the factory's logger writes to, see module-core `pkg/logging`); it needs no
management of the factory's own.

```go
var level slog.LevelVar
logs := logstream.New(instance)
logger, _ := logging.New("json", os.Stderr, &level, logs)
slog.SetDefault(logger)

own, _ := mgmt.New(manifest) // the factory's own properties, actions, status
own.OnApply(func(ctx context.Context, live map[string]any) error { /* log_level, ... */ return nil })

err := factory.Run(ctx, factory.Config{
	Config: module.Config{AMQPURL: amqpURL, Identity: id, Management: own, Logs: logs},
	Build: &schema, Builder: builder, MaxConcurrentBuilds: 4,
})
```

## Codecs

A factory whose minions cannot speak core's codec (the CBOR envelope, the
`aes-256-cbc-hmac-sha256` suite) names a suite or an envelope of its own in
its build schema, `<module_name>.<name>`, with a `codec` declaration, and
translates that layer for core (docs: contracts/minion-messages/codecs). Run
does the rest when it gets a `Codec` and core's base URL: it keeps the
factory link (`pkg/codeclink`) open, reopening it as it drops (refused until
the instance is registered), and answers core's calls with the codec's three
methods, each within the call's deadline:

| Method | Core asks |
|---|---|
| `Inbound` | read a minion's message: open it with one of the candidate keys (the factory's suite), decode it (its envelope); say which key opened it |
| `Outbound` | write core's message: encode it (its envelope), seal it with the id's key (its suite) |
| `Keys` | make the suite's keys for a build, or for a stage (wrapped for the stage item's key; `Refused` for a suite without staging) |

`NotOpened`, `NotMessage` and `Refused` are the failures core tells apart;
any other error goes as `other`, and so does a result the call does not take
(a key index past the candidates, a stage's keys without the wrapped ones).

```go
schema.Crypto = "acme.xchacha"
schema.Codec = &protocol.BuildCodec{Growth: 120, Overhead: 64, Timeout: "2s"}

err := factory.Run(ctx, factory.Config{
	Config: module.Config{AMQPURL: amqpURL, Identity: id},
	Build: &schema, Builder: builder,
	Codec: acmeCodec{}, CoreURL: "http://logos-core:8080",
})
```

Run refuses a schema that names a codec of its own without a `Codec` (and the
other way round), and names of another module. For
tests, `codeclink.Answer` runs one call in process, and
`factorytest.NewCore` is core's end of a real link: it takes the instance's
link (403 while `Refuse`d) and sends it calls (`Call`), checked as core
checks them.

## Composite commands

A composite command's task runs the session's other commands as subtasks,
before and after the command's own op, as the factory's code decides
(docs: contracts/task-outsourcing). Run gets each composite command's code,
a `Composer`, by command id, and serves `factory.compose` for them:
`MaxConcurrentDecisions` calls at once (4 by default, `busy` past them),
each within the call's deadline, its decision checked as core checks it.

```go
err := factory.Run(ctx, factory.Config{
	Config: module.Config{AMQPURL: amqpURL, Identity: id},
	Build: &schema, Builder: builder, CoreURL: "http://logos-core:8080",
	Composers: map[string]factory.Composer{"archive": archive{}},
})
```

A `Composer` answers one call at a time and keeps nothing between calls:
what a task needs next time goes in its ctx (`Decision.Ctx`, read back with
`ComposeCall.ReadCtx`), so any instance may answer.

| A decision | |
|---|---|
| `RunSubtasks`, `RunOwnOp` | queue subtasks; send the command's own op |
| `Cancel`, `CancelOwnOp` | stop subtasks by their key; the own op |
| `.After(d)` | be called again after `d`, unless something ends first |
| `.Ctx(v)`, `.Status(line)` | keep `v` for the next calls; the line shown on the task |
| `Finish(ok, text)`, `.Out`, `.Data`, `.ResultOf` | end the task; a command with no op of its own gives its result |

`ComposeCall` reads an end's data and output when they came by link (`Data`,
`Out`), fetches the files ends list (`ReadFile`, `Download`), and puts a file
for the task (`PutFile`) that a later subtask may send. For tests,
`factorytest.Compose` answers one call as Run would, its links on a
`factorytest.Store`.

## Factory commands

A factory command is one the factory runs itself, never a minion: every
session of its builds has it (docs: contracts/factory-commands). Run gets
each one's code, a `FactoryCommand`, by command id, and serves
`factory.command` and `factory.command.cancel` for them:
`MaxConcurrentCommands` tasks at once (4 by default; `busy` past them,
while draining and while stopping), each accepted at once and run in the
background.

```go
err := factory.Run(ctx, factory.Config{
	Config: module.Config{AMQPURL: amqpURL, Identity: id},
	Build: &schema, Builder: builder, CoreURL: "http://logos-core:8080",
	FactoryCommands: map[string]factory.FactoryCommand{"whois": whois{}},
})
```

`Run` gets the task (`CommandTask`: the command's args, the session and its
build, the files and credentials the args name) and a context that ends when
the task is stopped, when core no longer waits for it, or when the factory
stops. What it writes to `Out` goes to core as it is written (an empty report
every minute while it prints nothing). It returns a `CommandResult` (`OK`,
`Err`, `Exit`, `Data`, `Files`), or an error, which fails the task, as a
panic does. A result core would refuse fails the task instead, saying why;
data past 16 KiB is put as a file for the task.

`CommandTask` reads what a param's arg names (`File`, `Credential`,
`CredentialList`), fetches the task's files and its build's (`ReadFile`,
`Download`, `Artifact`), reads the build's request (`BuildRequest`) and puts
a file for the task (`PutFile`). For tests, `factorytest.Command` runs one
task as Run would, its links on a `factorytest.Store` (`BuildArtifact`
serves a build's artifact), filling in a session and its build (`Session`,
`BuildOf`) when the call has none.

## Development

```bash
go build ./...
go test ./...
go vet ./...
```

The AMQP integration test is opt-in: it needs a RabbitMQ vhost no real core
consumes (see `pkg/factory/integration_test.go`):

```bash
INTEGRATION_AMQP_URL=amqp://logos:changeme_rabbitmq@localhost:5672/logos-it go test -run Integration ./...
```

Go 1.25.7.
