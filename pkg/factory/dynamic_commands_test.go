package factory_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/logoscore/logos-golang-factory-core/pkg/factory"
	"github.com/logoscore/logos-golang-factory-core/pkg/factorytest"
	coreerrors "github.com/logoscore/logos-golang-module-core/pkg/errors"
	"github.com/logoscore/logos-golang-module-core/pkg/lifecycle"
	"github.com/logoscore/logos-golang-module-core/pkg/module"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

func dynamicFactorySchema() protocol.BuildSchema {
	return protocol.BuildSchema{
		SchemaVersion: protocol.BuildSchemaV3,
		Version:       1,
		Crypto:        protocol.CryptoAES256CBCHMACSHA256,
		DynamicCommands: &protocol.BuildDynamicCommands{
			Add:    true,
			Remove: true,
		},
		Channels: []protocol.BuildChannel{{
			ModuleName: "http",
			Num:        1,
			Versions:   []int{1},
			Kinds:      []protocol.BuildKind{{Kind: protocol.KindReverseCall}},
		}},
		Targets: []protocol.BuildTarget{{
			ID:        "windows-exe",
			Format:    "exe",
			Platforms: []string{"windows/amd64"},
		}},
		Commands: []protocol.BuildCommand{
			{ID: "sleep", Op: 1, Required: true},
			{ID: "exit", Op: 2, Required: true},
			{ID: "ls", Op: 3},
			{
				ID: "bof",
				Op: 4,
				DynamicCommands: &protocol.DynamicCommandsOverride{
					RemovePrepare: protocol.Bool(true),
				},
			},
		},
	}
}

func TestRunRequiresCommandPreparerOnlyWhenNeeded(t *testing.T) {
	schema := dynamicFactorySchema()
	nopBuilder := factory.BuilderFunc(func(context.Context, *factory.Job) (factory.Result, error) {
		return factory.Result{}, nil
	})
	nopPrep := factory.CommandPreparerFunc(func(context.Context, factory.PrepareCommandsCall) ([]byte, error) {
		return nil, nil
	})

	// Missing CommandPreparer when add: true -> error before AMQP connect.
	err := factory.Run(context.Background(), factory.Config{
		Config:  module.Config{Identity: lifecycle.Identity{ModuleName: "example", Instance: "example-1"}},
		Build:   &schema,
		Builder: nopBuilder,
		CoreURL: "http://127.0.0.1:8002",
	})
	if err == nil || !strings.Contains(err.Error(), "CommandPreparer is required") {
		t.Fatalf("expected missing CommandPreparer error, got %v", err)
	}

	// Remove-only schema without remove_prepare needs NO CommandPreparer, and
	// refuses one if passed.
	remOnly := dynamicFactorySchema()
	remOnly.DynamicCommands = &protocol.BuildDynamicCommands{Add: false, Remove: true, RemovePrepare: false}
	remOnly.Commands[3].DynamicCommands = nil
	err = factory.Run(context.Background(), factory.Config{
		Config:          module.Config{Identity: lifecycle.Identity{ModuleName: "example", Instance: "example-1"}},
		Build:           &remOnly,
		Builder:         nopBuilder,
		CommandPreparer: nopPrep,
		CoreURL:         "http://127.0.0.1:8002",
	})
	if err == nil || !strings.Contains(err.Error(), "CommandPreparer is for a build schema") {
		t.Fatalf("expected unexpected CommandPreparer error, got %v", err)
	}
}

func TestPrepareCommandsInlineAutoUploadStreamAndErrors(t *testing.T) {
	schema := dynamicFactorySchema()
	store := factorytest.NewStore(t)

	// 1. Small inline payload.
	small := []byte("inline-module-bytes")
	rep, got, err := factorytest.PrepareCommands(t, schema, factory.CommandPreparerFunc(func(_ context.Context, c factory.PrepareCommandsCall) ([]byte, error) {
		if c.Action != protocol.PrepareActionAdd || len(c.Ops) != 2 || c.Ops[0] != 3 || c.Ops[1] != 4 {
			t.Fatalf("unexpected call: %+v", c.PrepareCommandsRequest)
		}
		return small, nil
	}), store, protocol.PrepareCommandsRequest{
		Commands: []string{"ls", "bof"},
	})
	if err != nil {
		t.Fatalf("inline PrepareCommands: %v", err)
	}
	if rep.PayloadUploaded || !bytes.Equal(got, small) {
		t.Fatalf("inline reply=%+v got=%q", rep, got)
	}

	// 2. Large payload (> 16 KiB) auto-uploads to UploadURL.
	large := bytes.Repeat([]byte("ABCDEF01"), (protocol.MaxPreparePayloadInline/8)+128)
	rep, got, err = factorytest.PrepareCommands(t, schema, factory.CommandPreparerFunc(func(context.Context, factory.PrepareCommandsCall) ([]byte, error) {
		return large, nil
	}), store, protocol.PrepareCommandsRequest{
		Commands: []string{"bof"},
	})
	if err != nil {
		t.Fatalf("large PrepareCommands: %v", err)
	}
	if !rep.PayloadUploaded || len(rep.Payload) != 0 || !bytes.Equal(got, large) {
		t.Fatalf("large reply=%+v len(got)=%d want=%d", rep, len(got), len(large))
	}

	// 3. Streamed UploadPayload from io.Reader.
	streamBytes := []byte("streamed-from-temp-file")
	rep, got, err = factorytest.PrepareCommands(t, schema, factory.CommandPreparerFunc(func(ctx context.Context, c factory.PrepareCommandsCall) ([]byte, error) {
		if err := c.UploadPayload(ctx, bytes.NewReader(streamBytes)); err != nil {
			return nil, err
		}
		return nil, nil
	}), store, protocol.PrepareCommandsRequest{
		Commands: []string{"ls"},
	})
	if err != nil {
		t.Fatalf("streamed PrepareCommands: %v", err)
	}
	if !rep.PayloadUploaded || !bytes.Equal(got, streamBytes) {
		t.Fatalf("streamed reply=%+v got=%q", rep, got)
	}

	// 4. Remove hook returning nil bytes (no payload needed).
	rep, got, err = factorytest.PrepareCommands(t, schema, factory.CommandPreparerFunc(func(_ context.Context, c factory.PrepareCommandsCall) ([]byte, error) {
		if c.Action != protocol.PrepareActionRemove {
			t.Fatalf("expected remove action, got %q", c.Action)
		}
		return nil, nil
	}), store, protocol.PrepareCommandsRequest{
		Action:   protocol.PrepareActionRemove,
		Commands: []string{"bof"},
	})
	if err != nil {
		t.Fatalf("remove PrepareCommands: %v", err)
	}
	if rep.PayloadUploaded || len(rep.Payload) != 0 || len(got) != 0 {
		t.Fatalf("expected empty reply, got %+v", rep)
	}

	// 5. Validation error passthrough, plain error wrapping, and panic recovery.
	_, _, err = factorytest.PrepareCommands(t, schema, factory.CommandPreparerFunc(func(context.Context, factory.PrepareCommandsCall) ([]byte, error) {
		return nil, coreerrors.New(protocol.CodeValidationFailed, "minion ABI v1 cannot load bof")
	}), store, protocol.PrepareCommandsRequest{Commands: []string{"bof"}})
	var ce *coreerrors.Error
	if !errors.As(err, &ce) || ce.Code != protocol.CodeValidationFailed || !strings.Contains(ce.Message, "ABI v1") {
		t.Fatalf("expected validation_failed error, got %v", err)
	}

	_, _, err = factorytest.PrepareCommands(t, schema, factory.CommandPreparerFunc(func(context.Context, factory.PrepareCommandsCall) ([]byte, error) {
		return nil, errors.New("compiler failed")
	}), store, protocol.PrepareCommandsRequest{Commands: []string{"ls"}})
	if !errors.As(err, &ce) || ce.Code != factory.CodePrepareCommandsFailed {
		t.Fatalf("expected prepare_commands_failed, got %v", err)
	}

	_, _, err = factorytest.PrepareCommands(t, schema, factory.CommandPreparerFunc(func(context.Context, factory.PrepareCommandsCall) ([]byte, error) {
		panic("boom")
	}), store, protocol.PrepareCommandsRequest{Commands: []string{"ls"}})
	if !errors.As(err, &ce) || ce.Code != factory.CodePanic {
		t.Fatalf("expected panic code, got %v", err)
	}

	// 6. Expired deadline refused immediately.
	_, err = factory.PrepareCommandsOnce(context.Background(), schema, nopPreparer(), protocol.PrepareCommandsRequest{
		TaskID:    protocol.NewID(),
		SessionID: protocol.NewID(),
		BuildID:   protocol.NewID(),
		Deadline:  time.Now().Add(-time.Second),
		Action:    protocol.PrepareActionAdd,
		Commands:  []string{"ls"},
		Ops:       []int{3},
		Target:    "windows-exe",
		Platform:  "windows/amd64",
		OS:        "windows",
		Build:     protocol.PrepareCommandsBuild{SchemaVersion: 1},
		UploadURL: store.PayloadUploadURL("x"),
	}, store.Client())
	if !errors.As(err, &ce) || ce.Code != protocol.CodeValidationFailed {
		t.Fatalf("expected deadline validation failure, got %v", err)
	}
}

func nopPreparer() factory.CommandPreparer {
	return factory.CommandPreparerFunc(func(context.Context, factory.PrepareCommandsCall) ([]byte, error) {
		return nil, nil
	})
}
