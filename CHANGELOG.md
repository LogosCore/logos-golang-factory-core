# Changelog

## v0.9.3

- Requires `logos-golang-protocol` v0.81.2 and `logos-golang-module-core`
  v0.5.3. No change of its own.

## v0.9.2

- Requires `logos-golang-protocol` v0.81.1 and `logos-golang-module-core`
  v0.5.2. No change of its own.

## v0.9.1

- Requires `logos-golang-protocol` v0.79.0 and `logos-golang-module-core`
  v0.5.1. No change of its own.

## v0.9.0

- **The link secret.** The factory link sends `Logos-Link-Secret`
  (module-core's `lifecycle.LinkSecret`) at each dial; `factorytest.Core`
  gives its instance a secret and takes the link only with it.
- Requires `logos-golang-protocol` v0.78.0 and `logos-golang-module-core`
  v0.5.0.

## v0.8.2

- Requires `logos-golang-protocol` v0.77.1 and `logos-golang-module-core`
  v0.4.2. No change of its own.

## v0.8.1

- Requires `logos-golang-protocol` v0.77.0 (media frames in parts) and
  `logos-golang-module-core` v0.4.1. No change of its own.

## v0.8.0

- **Development instances** (docs: contracts/minion-build, Choosing an
  instance). `Config.Dev` registers the factory as a development instance
  (the register field `dev`): core offers it only the builds pinned to it,
  and runs on it only the factory commands and composite commands of those
  builds' sessions.
- Requires `logos-golang-protocol` v0.76.0.

## v0.7.0

- **Factory commands** (docs: contracts/factory-commands). A factory gives
  the code of each factory command of its build schema in
  `Config.FactoryCommands`, a `FactoryCommand` by command id (Run refuses a
  factory command without one, and one for another id), and Run serves
  `factory.command` and `factory.command.cancel` for them:
  - each call is checked against the schema
    (`protocol.FactoryCommandRequest.ValidateFor`) and accepted at once, its
    task run in the background; a task sent again is accepted again and
    never run twice, and one cancelled before it came is accepted and never
    run;
  - `MaxConcurrentCommands` tasks at once (4 by default): past them, while
    the instance drains and while the factory stops, a task is answered
    `busy`;
  - the task's output is sent as it is written (`factory.command.output`:
    reports of 16 KiB at most, 4 MiB in all, an empty one every minute while
    nothing is printed), its last part before the result; `not_found` from
    core stops the task's code;
  - the result (`factory.command.result`) is sent until core answers: never
    an invalid one (the task fails, saying why), data past 16 KiB put as a
    file for the task; an error or a panic fails the task, as does a
    shutdown ("the factory stopped during the task").
- `CommandTask` is the call, with `Out` and `Printf`; `File`, `Credential`
  and `CredentialList`; `ReadFile`, `Download` and `Artifact`;
  `BuildRequest`; and `PutFile`. `CommandResult` is how it went.
- Tests: `CommandOnce` runs one task in process; `factorytest.Command` fills
  in what core adds (`factorytest.Session`, `BuildOf`), and
  `factorytest.Store.BuildArtifact` serves a build's artifact. The AMQP
  integration test runs a task too.
- A composite's `ComposeCall.PutFile` and a task's share one
  implementation.
- Requires `logos-golang-protocol` v0.65.0 and `logos-golang-module-core`
  v0.3.7.

## v0.6.0

- **Composite commands** (docs: contracts/task-outsourcing). A factory gives
  the code of each composite command of its build schema in
  `Config.Composers`, a `Composer` by command id (Run refuses a composite
  command without one, and one for another id), and Run serves
  `factory.compose` for them:
  - each call is checked (`protocol.ComposeRequest.Validate`), and its
    command's `Composer` runs with a context that ends a second before the
    call's deadline;
  - `MaxConcurrentDecisions` calls at once (4 by default): past them, and
    while the factory stops, a call is answered `busy`;
  - its `Decision` is checked as core checks it (`ValidateFor`): never an
    invalid one (`invalid_decision` instead); an error is `compose_failed`,
    a panic `panic`;
  - a finish's own output or data past 16 KiB is put as a file for the task.
- `Decision` is made with `RunSubtasks`, `RunOwnOp`, `Cancel`,
  `CancelOwnOp` and `Finish`, and added to with `After`, `Ctx`, `ClearCtx`,
  `Status`, `Out`, `Data` and `ResultOf`. A subtask's label goes on one line,
  and texts are cut to the protocol's limits.
- `ComposeCall` is the call, with `ReadCtx`; an end's `Data` and `Out`,
  fetched when they came by link; `ReadFile` and `Download` for the files
  ends list; and `PutFile`, a file for the task at the call's upload URL.
- Tests: `ComposeOnce` answers one call in process; `factorytest.Compose`
  fills in what core adds, and `factorytest.Store` takes the files put for a
  task (`UploadURL`, `Put`) and serves an end's links (`Link`).
- Requires `logos-golang-protocol` v0.58.0. Core does not send
  `factory.compose` yet.

## v0.5.4

- Requires `logos-golang-protocol` v0.57.0 (the screenshot result, a
  check-in interval of 0) and `logos-golang-module-core` v0.3.6. No change
  of its own.

## v0.5.3

- Requires `logos-golang-module-core` v0.3.5: a factory registers again
  after core or its RabbitMQ was away, and its build reports no longer wait
  behind the lifecycle's calls. No change of its own.

## v0.5.2

- Requires `logos-golang-protocol` v0.55.0 (the desktop fronts) and
  `logos-golang-module-core` v0.3.4. No change of its own.

## v0.5.1

- Requires `logos-golang-module-core` v0.3.3. No change of its own: it was
  meant to take `logos-golang-protocol` v0.55.0 and kept v0.54.0 (v0.5.2
  takes it).

## v0.5.0

- **The live build log.** What a builder writes to `Job.Log`/`Logf` goes to
  core as it is written (`factory.build.log`): line by line, each line with
  the plan step it was written in (the plan's first before any `Step`) and
  when, in numbered chunks (500 lines or 64 KiB at most, sent after 250 ms
  or when full), one at a time, a lost one sent again with its number. Its
  last lines go before the result. When core falls behind, the oldest
  queued lines go past 4 MiB, counted in the next chunk's `dropped`; a
  `not_found` stops the build, any other refusal (a core without the live
  log) stops the live log for that build. The result still carries the
  log's last 64 KiB. `BuildOnce` returns the lines (`Once.Log`). Requires
  `logos-golang-protocol` v0.54.0.

## v0.4.1

- Requires `logos-golang-protocol` v0.50.0 and `logos-golang-module-core`
  v0.3.2. A build request may carry a minion config
  (`Job.Request.MinionConfig`), checked with the rest of the request: the
  builder decides what of it goes into its minion. Build schemas number
  every channel, field and connection parameter, the tests' too.

## v0.4.0

- **Build files and artifacts go through core.** A `factory.build`'s links
  are paths on core's address (protocol `IsLink`: core streams the files
  and takes the artifact, its storage never reached by a factory), so a
  factory works wherever it reaches core. `Config.CoreURL` is required
  (`LOGOS_CORE_BASE_URL`); transfers use module-core's `coretls.Client()`
  when given no `HTTPClient`, as the factory link does. Requires
  `logos-golang-protocol` v0.49.0 and `logos-golang-module-core` v0.3.1.

## v0.3.1

- The factory link dials core with module-core's `coretls.Client()` (v0.3.0) when given no `HTTPClient`: core over HTTPS with a self-signed certificate (`LOGOS_CORE_CA_FILE`, `LOGOS_CORE_CERT_SHA256`, `LOGOS_CORE_TLS_INSECURE`).

## v0.3.0

- **Codecs** (docs: contracts/minion-messages/codecs): `pkg/codeclink` keeps
  the factory link for a factory that translates its minions' suite or
  envelope; a factory gives `factory.Config` a `Codec` (`Inbound`,
  `Outbound`, `Keys`) and `CoreURL`, and Run keeps the link. `codeclink.Answer`
  and `factorytest.Core` for tests. Requires `logos-golang-protocol` v0.48.1.

## v0.2.0

- **The minion id is now the build id**: build operations carry `build_id` (`BuildRequest.BuildID` and the rest), and the SDK names builds by it. Requires `logos-golang-protocol` v0.7.0 and `logos-golang-module-core` v0.2.1.

## v0.1.0

First version: the factory side of the Minion Build contract.

- `factory.Run` runs a factory on module-core's session: declares the build
  schema at registration and serves `factory.build` and
  `factory.build.cancel`.
- `Builder` / `BuilderFunc` build one minion from a `Job`: the request,
  progress, a build log, file downloads checked by SHA-256, and the artifact
  upload.
- Builds are validated against the schema, limited by `MaxConcurrentBuilds`,
  idempotent by minion id (the id of the build and of its minion),
  cancellable, bounded by their deadline, and their results are delivered to
  core until acknowledged. Running builds report `shutdown` before the factory
  deregisters.
- Every factory is managed for its builds: Run adds a builds section to the
  factory's own management, or makes one of just that section
  (`max_concurrent_builds`, live; `drain` and `resume`, each available only
  when it changes something; build counters, the last failure and
  `draining`). `module.Config.Logs` works with or without
  management of the factory's own.
- Requires `logos-golang-module-core` v0.2.0 and `logos-golang-protocol`
  v0.6.0.
