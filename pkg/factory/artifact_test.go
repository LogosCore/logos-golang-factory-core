package factory

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/logoscore/logos-golang-protocol/protocol"
)

func artifactTestSchema() protocol.BuildSchema {
	return protocol.BuildSchema{
		SchemaVersion: protocol.BuildSchemaV3,
		Version:       1,
		Channels: []protocol.BuildChannel{{
			ModuleName: "http", Num: 1, Versions: []int{3},
			Kinds: []protocol.BuildKind{{Kind: protocol.KindReverseCall}},
		}},
		Metadata: []protocol.FieldSpec{
			{Key: "mutex", Type: protocol.FieldString},
			{Key: "stager_key", Type: protocol.FieldSecret},
		},
		Targets: []protocol.BuildTarget{{
			ID:             "windows-dll",
			Format:         protocol.FormatDLL,
			Platforms:      []string{"windows/amd64", "windows/386"},
			Traits:         []string{protocol.TraitExport, protocol.TraitStatic},
			OptionalTraits: []string{protocol.TraitSigned, protocol.TraitDebug},
			Metadata: []protocol.FieldSpec{
				{Key: protocol.MetadataExports, Type: protocol.FieldStringList, Required: true},
				{Key: protocol.MetadataSigner, Type: protocol.FieldString},
				{Key: "x64_only", Type: protocol.FieldString, Platforms: []string{"windows/amd64"}},
			},
		}},
	}
}

func artifactTestRequest(st *store, platform string) protocol.BuildRequest {
	id := protocol.NewID()
	return protocol.BuildRequest{
		BuildID: id, Target: "windows-dll", Platform: platform, SchemaVersion: 1,
		Values: map[string]any{},
		Connections: []protocol.BuildConnection{{
			Endpoint: protocol.ChannelEndpointExport{
				Format: protocol.ChannelEndpointExportV2, Name: "edge", Kind: protocol.KindReverseCall,
				Channel: protocol.ExportChannel{ModuleName: "http", SchemaVersion: 3},
				Params:  map[string]any{"base_url": "https://edge.example.com"},
			},
		}},
		Artifact: protocol.ArtifactUpload{UploadURL: st.URL + "/artifacts/" + id, MaxSize: 1 << 20},
		Deadline: time.Now().Add(time.Minute),
	}
}

func TestBuildResultArtifactDescriptorAndMetadata(t *testing.T) {
	st := newStore(t)
	schema := artifactTestSchema()

	t.Run("stamps format, platform, merged traits and metadata", func(t *testing.T) {
		b := BuilderFunc(func(ctx context.Context, job *Job) (Result, error) {
			if err := job.UploadArtifact(ctx, "WinTelemetry.dll", "application/vnd.microsoft.portable-executable", strings.NewReader("dll-bytes")); err != nil {
				return Result{}, err
			}
			// Report optional traits out of order plus a duplicate of a static trait;
			// factory-core should normalize to target-declaration order.
			return Result{
				Traits: []string{protocol.TraitDebug, protocol.TraitExport, protocol.TraitSigned},
				Metadata: map[string]any{
					"exports":    []string{"StartTelemetry"},
					"mutex":      `Global\mtx_42`,
					"stager_key": "s3cr3t",
					"signer":     "CN=Example Corp",
					"x64_only":   "present",
				},
			}, nil
		})

		out, err := BuildOnce(context.Background(), schema, b, artifactTestRequest(st, "windows/amd64"), st.Client())
		if err != nil {
			t.Fatalf("BuildOnce: %v", err)
		}
		if out.Result.Status != protocol.BuildSucceeded {
			t.Fatalf("status = %s, error = %+v", out.Result.Status, out.Result.Error)
		}
		art := out.Result.Artifact
		if art == nil {
			t.Fatalf("artifact is nil")
		}
		if art.Format != protocol.FormatDLL {
			t.Errorf("format = %q, want %q", art.Format, protocol.FormatDLL)
		}
		if art.Platform != "windows/amd64" {
			t.Errorf("platform = %q, want windows/amd64", art.Platform)
		}
		wantTraits := []string{protocol.TraitExport, protocol.TraitStatic, protocol.TraitSigned, protocol.TraitDebug}
		if !slices.Equal(art.Traits, wantTraits) {
			t.Errorf("traits = %v, want %v", art.Traits, wantTraits)
		}
		if art.Metadata["mutex"] != `Global\mtx_42` || art.Metadata["stager_key"] != "s3cr3t" {
			t.Errorf("metadata = %#v", art.Metadata)
		}
	})

	t.Run("target without traits leaves artifact traits nil", func(t *testing.T) {
		s := testSchema()
		b := BuilderFunc(func(ctx context.Context, job *Job) (Result, error) {
			return Result{}, job.UploadArtifact(ctx, "out.json", "application/json", strings.NewReader("{}"))
		})
		out, err := BuildOnce(context.Background(), s, b, testRequest(st), st.Client())
		if err != nil {
			t.Fatalf("BuildOnce: %v", err)
		}
		if out.Result.Status != protocol.BuildSucceeded || out.Result.Artifact == nil {
			t.Fatalf("unexpected result: %+v", out.Result)
		}
		if out.Result.Artifact.Format != "json" || out.Result.Artifact.Platform != "any/any" {
			t.Errorf("format/platform = %q/%q, want json/any/any", out.Result.Artifact.Format, out.Result.Artifact.Platform)
		}
		if out.Result.Artifact.Traits != nil {
			t.Errorf("traits = %#v, want nil", out.Result.Artifact.Traits)
		}
	})

	failCases := []struct {
		name     string
		platform string
		res      Result
		wantSub  string
	}{
		{
			name:     "undeclared trait fails with invalid_result",
			platform: "windows/amd64",
			res: Result{
				Traits:   []string{"not-declared"},
				Metadata: map[string]any{"exports": []string{"Run"}},
			},
			wantSub: "not declared",
		},
		{
			name:     "missing required metadata fails with invalid_result",
			platform: "windows/amd64",
			res:      Result{},
			wantSub:  "metadata.exports",
		},
		{
			name:     "empty exports fails trait contract",
			platform: "windows/amd64",
			res: Result{
				Metadata: map[string]any{"exports": []string{}},
			},
			wantSub: "at least one exported symbol",
		},
		{
			name:     "undeclared metadata key fails with invalid_result",
			platform: "windows/amd64",
			res: Result{
				Metadata: map[string]any{"exports": []string{"Run"}, "bogus": "x"},
			},
			wantSub: "metadata.bogus",
		},
		{
			name:     "off-platform metadata key fails with invalid_result",
			platform: "windows/386",
			res: Result{
				Metadata: map[string]any{"exports": []string{"Run"}, "x64_only": "nope"},
			},
			wantSub: "only for windows/amd64",
		},
	}

	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			b := BuilderFunc(func(ctx context.Context, job *Job) (Result, error) {
				if err := job.UploadArtifact(ctx, "WinTelemetry.dll", "", strings.NewReader("dll-bytes")); err != nil {
					return Result{}, err
				}
				return tc.res, nil
			})
			out, err := BuildOnce(context.Background(), schema, b, artifactTestRequest(st, tc.platform), st.Client())
			if err != nil {
				t.Fatalf("BuildOnce: %v", err)
			}
			if out.Result.Status != protocol.BuildFailed {
				t.Fatalf("status = %s, want failed", out.Result.Status)
			}
			if out.Result.Error == nil || out.Result.Error.Code != CodeInvalidResult {
				t.Fatalf("error = %+v, want code %s", out.Result.Error, CodeInvalidResult)
			}
			if !strings.Contains(out.Result.Error.Message, tc.wantSub) {
				t.Fatalf("error message = %q, want substring %q", out.Result.Error.Message, tc.wantSub)
			}
		})
	}
}
