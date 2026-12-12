package factory_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/logoscore/logos-golang-factory-core/pkg/factory"
	"github.com/logoscore/logos-golang-factory-core/pkg/factorytest"
	coreerrors "github.com/logoscore/logos-golang-module-core/pkg/errors"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

func processTestSchema() protocol.BuildSchema {
	return protocol.BuildSchema{
		SchemaVersion: protocol.BuildSchemaV3,
		Version:       1,
		Channels: []protocol.BuildChannel{{
			ModuleName: "http", Num: 1, Versions: []int{1},
			Kinds: []protocol.BuildKind{{Kind: protocol.KindReverseCall}},
		}},
		Targets: []protocol.BuildTarget{{
			ID: "agent", Label: "Agent", Format: "exe", Platforms: []string{"windows/amd64"},
		}},
		Commands: []protocol.BuildCommand{
			{
				ID: "run-object", Op: 52, Label: "Run object",
				Preprocess: true, Postprocess: true, Result: protocol.ResultTable,
				Params: []protocol.FieldSpec{
					{Key: "object", Type: protocol.FieldFile, Label: "Object", Required: true},
					{Key: "entry", Type: protocol.FieldString, Label: "Entry", Default: "go"},
					{Key: "args", Type: protocol.FieldStringList, Label: "Args"},
				},
				WireParams: []protocol.FieldSpec{
					{Key: "pack", Num: 1, Type: protocol.FieldFile, Label: "Pack", Required: true},
				},
			},
			{
				ID: "pre-only", Op: 53, Label: "Pre only",
				Preprocess: true,
				Params: []protocol.FieldSpec{
					{Key: "cmd", Num: 1, Type: protocol.FieldString, Required: true},
				},
			},
		},
	}
}

func TestPreprocessAndPostprocessRoundTrip(t *testing.T) {
	schema := processTestSchema()
	st := factorytest.NewStore(t)

	objBytes := []byte("ELF-OR-COFF-BYTES")
	objFile := st.File("a3f1c8d0-6b2e-4f9a-8c1d-2e3f4a5b6c7d", "whoami.x64.o", "application/octet-stream", objBytes)

	type meta struct {
		Entry string   `json:"entry"`
		Args  []string `json:"args"`
	}

	pre := factory.PreprocessorFunc(func(ctx context.Context, c factory.PreprocessCall) (factory.PreprocessResult, error) {
		f, ok := c.File("object")
		if !ok {
			return factory.PreprocessResult{}, errors.New("missing object")
		}
		raw, err := c.ReadFile(ctx, f)
		if err != nil {
			return factory.PreprocessResult{}, err
		}
		if !bytes.Equal(raw, objBytes) {
			return factory.PreprocessResult{}, errors.New("unexpected bytes")
		}
		entry, _ := c.Args["entry"].(string)
		argv, _ := c.StringList("args")
		packed, err := c.PutFile(ctx, "payload.bin", "application/octet-stream", bytes.NewReader(append([]byte("PACK:"), raw...)))
		if err != nil {
			return factory.PreprocessResult{}, err
		}
		return factory.PreprocessResult{
			Args: map[string]any{"pack": packed.ID},
		}.WithCtx(meta{Entry: entry, Args: argv}), nil
	})

	preRep, err := factorytest.Preprocess(t, schema, pre, st, protocol.PreprocessRequest{
		Command: "run-object",
		Args:    map[string]any{"object": objFile.ID, "entry": "go", "args": []any{"whoami", "/all"}},
		Files:   map[string]protocol.BuildFile{objFile.ID: objFile},
		OS:      "windows",
		Arch:    "amd64",
	})
	if err != nil {
		t.Fatalf("Preprocess failed: %v", err)
	}
	packID, _ := preRep.Args["pack"].(string)
	put, ok := st.Put(packID)
	if !ok || string(put.Content) != "PACK:ELF-OR-COFF-BYTES" {
		t.Fatalf("unexpected packed upload: ok=%v content=%q", ok, put.Content)
	}

	post := factory.PostprocessorFunc(func(ctx context.Context, c factory.PostprocessCall) (factory.PostprocessResult, error) {
		var m meta
		if err := c.ReadCtx(&m); err != nil {
			return factory.PostprocessResult{}, err
		}
		if m.Entry != "go" || len(m.Args) != 2 {
			return factory.PostprocessResult{}, errors.New("ctx mismatch")
		}
		out, err := c.Out(ctx)
		if err != nil {
			return factory.PostprocessResult{}, err
		}
		// Return large output (> 16 KiB) to verify automatic out_file staging,
		// plus structured table data.
		large := bytes.Repeat(out, 2000)
		return factory.PostprocessOK().WithOut(large).WithData(map[string]any{
			"columns": []string{"User"},
			"rows":    [][]any{{"alice"}},
		}), nil
	})

	rawLink := st.Link([]byte("0123456789"))
	postRep, err := factorytest.Postprocess(t, schema, post, st, protocol.PostprocessRequest{
		Command:  "run-object",
		Args:     map[string]any{"object": objFile.ID, "entry": "go"},
		WireArgs: preRep.Args,
		Ctx:      preRep.Ctx,
		OS:       "windows",
		Result:   protocol.PostprocessInput{OK: true, OutURL: rawLink},
	})
	if err != nil {
		t.Fatalf("Postprocess failed: %v", err)
	}
	if !postRep.OK || postRep.OutFile == "" || len(postRep.Out) != 0 {
		t.Fatalf("expected staged out_file, got %+v", postRep)
	}
	staged, ok := st.Put(postRep.OutFile)
	if !ok || len(staged.Content) != 20000 {
		t.Fatalf("staged out_file: ok=%v len=%d", ok, len(staged.Content))
	}
	var table map[string]any
	if err := json.Unmarshal(postRep.Data, &table); err != nil || table["columns"] == nil {
		t.Fatalf("unexpected data: %s (%v)", postRep.Data, err)
	}
}

func TestProcessErrorsAndPanics(t *testing.T) {
	schema := processTestSchema()
	st := factorytest.NewStore(t)

	t.Run("preprocessor error maps to preprocess_failed", func(t *testing.T) {
		hook := factory.PreprocessorFunc(func(context.Context, factory.PreprocessCall) (factory.PreprocessResult, error) {
			return factory.PreprocessResult{}, errors.New("bad arch")
		})
		_, err := factorytest.Preprocess(t, schema, hook, st, protocol.PreprocessRequest{
			Command: "pre-only",
			Args:    map[string]any{"cmd": "id"},
		})
		var ce *coreerrors.Error
		if !errors.As(err, &ce) || ce.Code != factory.CodePreprocessFailed || !strings.Contains(ce.Message, "bad arch") {
			t.Fatalf("got %v", err)
		}
	})

	t.Run("preprocessor invalid reply maps to invalid_hook_reply", func(t *testing.T) {
		hook := factory.PreprocessorFunc(func(context.Context, factory.PreprocessCall) (factory.PreprocessResult, error) {
			return factory.PreprocessResult{}.WithCtxBytes([]byte("not allowed")), nil
		})
		_, err := factorytest.Preprocess(t, schema, hook, st, protocol.PreprocessRequest{
			Command: "pre-only",
			Args:    map[string]any{"cmd": "id"},
		})
		var ce *coreerrors.Error
		if !errors.As(err, &ce) || ce.Code != factory.CodeInvalidHookReply {
			t.Fatalf("got %v", err)
		}
	})

	t.Run("postprocessor panic maps to panic", func(t *testing.T) {
		hook := factory.PostprocessorFunc(func(context.Context, factory.PostprocessCall) (factory.PostprocessResult, error) {
			panic("boom")
		})
		_, err := factorytest.Postprocess(t, schema, hook, st, protocol.PostprocessRequest{
			Command: "run-object",
			Result:  protocol.PostprocessInput{OK: true},
		})
		var ce *coreerrors.Error
		if !errors.As(err, &ce) || ce.Code != factory.CodePanic {
			t.Fatalf("got %v", err)
		}
	})
}
