package factory_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/logoscore/logos-golang-factory-core/pkg/factory"
	"github.com/logoscore/logos-golang-factory-core/pkg/factorytest"
	coreerrors "github.com/logoscore/logos-golang-module-core/pkg/errors"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

func pureBundleTestSchema() protocol.BuildSchema {
	return protocol.BuildSchema{
		SchemaVersion: protocol.BuildSchemaV3,
		Version:       1,
		Targets: []protocol.BuildTarget{
			{
				ID:             "pic-to-exe",
				Kind:           protocol.BuildKindBundle,
				Format:         protocol.FormatEXE,
				Platforms:      []string{"windows/amd64", "windows/386"},
				PlatformFrom:   "payload",
				OptionalTraits: []string{protocol.TraitGUI, protocol.TraitConsole},
				Inputs: []protocol.BuildInput{{
					Key:      "payload",
					Required: true,
					Accepts: &protocol.ArtifactAccepts{
						Formats:   []string{protocol.FormatBin},
						Platforms: []string{"windows/amd64", "windows/386"},
						Traits:    []string{protocol.TraitPIC},
					},
				}},
				Fields: []protocol.FieldSpec{{
					Key: "subsystem", Type: protocol.FieldEnum, Default: "gui",
					Options: []protocol.EnumOption{{Value: "gui"}, {Value: "console"}},
				}},
				Metadata: []protocol.FieldSpec{{
					Key: "payload_size", Type: protocol.FieldBytes, Label: "Payload size", Required: true,
				}},
			},
			{
				ID:        "zip-archive",
				Kind:      protocol.BuildKindBundle,
				Format:    protocol.FormatZip,
				Platforms: []string{"any/any"},
				Inputs: []protocol.BuildInput{{
					Key:      "items",
					Required: true,
					Multiple: true,
					MaxItems: 8,
				}},
			},
		},
	}
}

func TestBundleBuildSingleInputAndReadInput(t *testing.T) {
	st := factorytest.NewStore(t)
	schema := pureBundleTestSchema()

	shellcode := []byte{0x90, 0x90, 0xcc, 0xc3}
	in := st.InputArtifact(protocol.BuildInputArtifact{
		Factory:  "bob",
		Target:   "shellcode",
		Filename: "minion.bin",
		Format:   protocol.FormatBin,
		Platform: "windows/amd64",
		Traits:   []string{protocol.TraitPIC},
		Metadata: map[string]any{protocol.MetadataEntryOffset: 2},
	}, shellcode)

	builder := factory.BuilderFunc(func(ctx context.Context, job *factory.Job) (factory.Result, error) {
		got, ok := job.Input("payload")
		if !ok {
			return factory.Result{}, factory.Fail("missing_input", "no payload")
		}
		if _, missing := job.Input("nonexistent"); missing {
			return factory.Result{}, factory.Fail("unexpected_input", "nonexistent should be false")
		}
		raw, err := job.ReadInput(ctx, got)
		if err != nil {
			return factory.Result{}, factory.Fail("read_failed", err.Error())
		}
		sub, _ := job.Request.Values["subsystem"].(string)
		out := append([]byte("MZ-"+sub+":"), raw...)
		if err := job.UploadArtifact(ctx, "loader.exe", "application/vnd.microsoft.portable-executable", bytes.NewReader(out)); err != nil {
			return factory.Result{}, err
		}
		return factory.Result{
			Traits:   []string{protocol.TraitGUI},
			Metadata: map[string]any{"payload_size": len(raw)},
		}, nil
	})

	res, body := factorytest.Build(t, schema, builder, st, protocol.BuildRequest{
		Target:         "pic-to-exe",
		SchemaVersion:  1,
		Values:         map[string]any{"subsystem": "gui"},
		Inputs:         map[string][]string{"payload": {in.BuildID}},
		InputArtifacts: map[string]protocol.BuildInputArtifact{in.BuildID: in},
	})
	if res.Status != protocol.BuildSucceeded || res.Artifact == nil {
		t.Fatalf("bundle build failed: %+v", res)
	}
	if string(body) != "MZ-gui:\x90\x90\xcc\xc3" {
		t.Fatalf("unexpected artifact bytes: %q", body)
	}
	if res.Artifact.Format != protocol.FormatEXE || res.Artifact.Platform != "windows/amd64" {
		t.Fatalf("unexpected artifact descriptor: %+v", res.Artifact)
	}
	if !slices.Equal(res.Artifact.Traits, []string{protocol.TraitGUI}) {
		t.Fatalf("unexpected artifact traits: %v", res.Artifact.Traits)
	}
}

func TestBundleBuildMultiInputDownloadAndLimits(t *testing.T) {
	st := factorytest.NewStore(t)
	schema := pureBundleTestSchema()

	inA := st.InputArtifact(protocol.BuildInputArtifact{Filename: "a.exe", Format: protocol.FormatEXE, Platform: "windows/amd64"}, []byte("AAA"))
	inB := st.InputArtifact(protocol.BuildInputArtifact{Filename: "b.elf", Format: protocol.FormatELF, Platform: "linux/amd64"}, []byte("BBBB"))

	dir := t.TempDir()
	builder := factory.BuilderFunc(func(ctx context.Context, job *factory.Job) (factory.Result, error) {
		items := job.Inputs("items")
		if len(items) != 2 {
			return factory.Result{}, factory.Fail("bad_count", "expected 2 items")
		}
		var combined bytes.Buffer
		for _, item := range items {
			dest := filepath.Join(dir, item.Filename)
			if err := job.DownloadInput(ctx, item, dest); err != nil {
				return factory.Result{}, factory.Fail("download_failed", err.Error())
			}
			b, err := os.ReadFile(dest)
			if err != nil {
				return factory.Result{}, err
			}
			combined.WriteString(item.Filename + "=")
			combined.Write(b)
			combined.WriteByte('\n')
		}
		// Verify ReadInput enforces MaxInMemoryInputBytes.
		huge := items[0]
		huge.Size = factory.MaxInMemoryInputBytes + 1
		if _, err := job.ReadInput(ctx, huge); err == nil || !strings.Contains(err.Error(), "ReadInput limit") {
			return factory.Result{}, factory.Fail("missing_limit", "expected ReadInput size limit error")
		}
		if err := job.UploadArtifact(ctx, "bundle.zip", "application/zip", &combined); err != nil {
			return factory.Result{}, err
		}
		return factory.Result{}, nil
	})

	res, body := factorytest.Build(t, schema, builder, st, protocol.BuildRequest{
		Target:         "zip-archive",
		Platform:       "any/any",
		SchemaVersion:  1,
		Values:         map[string]any{},
		Inputs:         map[string][]string{"items": {inA.BuildID, inB.BuildID}},
		InputArtifacts: map[string]protocol.BuildInputArtifact{inA.BuildID: inA, inB.BuildID: inB},
	})
	if res.Status != protocol.BuildSucceeded {
		t.Fatalf("multi-input bundle failed: %+v", res)
	}
	if want := "a.exe=AAA\nb.elf=BBBB\n"; string(body) != want {
		t.Fatalf("body = %q, want %q", body, want)
	}
}

func TestBundleInputChecksumFailureAndRefusal(t *testing.T) {
	schema := pureBundleTestSchema()

	// Corrupted bytes from server fail DownloadInput and leave nothing at dest.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = w.Write([]byte("corrupted!"))
	}))
	defer srv.Close()

	goodSum := sha256.Sum256([]byte("expected!!"))
	badID := protocol.NewID()
	dest := filepath.Join(t.TempDir(), "out.bin")
	builder := factory.BuilderFunc(func(ctx context.Context, job *factory.Job) (factory.Result, error) {
		in, _ := job.Input("items")
		if err := job.DownloadInput(ctx, in, dest); err != nil {
			return factory.Result{}, factory.Fail("bad_hash", err.Error())
		}
		return factory.Result{}, nil
	})
	once, err := factory.BuildOnce(context.Background(), schema, builder, protocol.BuildRequest{
		BuildID:       protocol.NewID(),
		Target:        "zip-archive",
		Platform:      "any/any",
		SchemaVersion: 1,
		Values:        map[string]any{},
		Inputs:        map[string][]string{"items": {badID}},
		InputArtifacts: map[string]protocol.BuildInputArtifact{
			badID: {
				BuildID:  badID,
				Factory:  "bob",
				Target:   "exe",
				Filename: "expected.bin",
				Size:     10,
				SHA256:   hex.EncodeToString(goodSum[:]),
				Format:   protocol.FormatBin,
				Platform: "any/any",
				URL:      srv.URL + "/inputs/" + badID,
			},
		},
		Artifact: protocol.ArtifactUpload{UploadURL: srv.URL + "/artifact", MaxSize: 1 << 20},
		Deadline: time.Now().Add(time.Minute),
	}, srv.Client())
	if err != nil {
		t.Fatalf("unexpected RPC error: %v", err)
	}
	if once.Result.Status != protocol.BuildFailed || once.Result.Error == nil || once.Result.Error.Code != "bad_hash" {
		t.Fatalf("expected bad_hash failure, got %+v", once.Result)
	}
	if _, statErr := os.Stat(dest); !os.IsNotExist(statErr) {
		t.Fatalf("expected no partial file left at %s", dest)
	}

	// Refusal when input format violates accepts.
	_, err = factory.BuildOnce(context.Background(), schema, builder, protocol.BuildRequest{
		BuildID:       protocol.NewID(),
		Target:        "pic-to-exe",
		Platform:      "windows/amd64",
		SchemaVersion: 1,
		Values:        map[string]any{"subsystem": "gui"},
		Inputs:        map[string][]string{"payload": {badID}},
		InputArtifacts: map[string]protocol.BuildInputArtifact{
			badID: {
				BuildID:  badID,
				Factory:  "bob",
				Target:   "exe",
				Filename: "not-pic.exe",
				Size:     10,
				SHA256:   hex.EncodeToString(goodSum[:]),
				Format:   protocol.FormatEXE,
				Platform: "windows/amd64",
				URL:      srv.URL + "/inputs/" + badID,
			},
		},
		Artifact: protocol.ArtifactUpload{UploadURL: srv.URL + "/artifact", MaxSize: 1 << 20},
		Deadline: time.Now().Add(time.Minute),
	}, srv.Client())
	if coreerrors.Code(err) != protocol.CodeValidationFailed {
		t.Fatalf("err = %v, want %s", err, protocol.CodeValidationFailed)
	}
}
