package factory

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/logoscore/logos-golang-protocol/protocol"
)

func TestJobUploadSidecar(t *testing.T) {
	var mu sync.Mutex
	got := map[string][]byte{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/api/factory/builds/b1/sidecars" {
			http.Error(w, "bad route", http.StatusNotFound)
			return
		}
		key := r.Header.Get(protocol.HeaderSidecarKey)
		if key == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mu.Lock()
		got[key] = data
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	req := protocol.BuildRequest{
		BuildID:  "5b0c4f6e-8a1d-4c2b-9e7f-3d2a1b0c9e8f",
		Target:   "windows-exe",
		Platform: "windows/amd64",
		Sidecars: &protocol.ArtifactUpload{
			UploadURL: "/api/factory/builds/b1/sidecars?expires=9999999999&sig=ok",
			MaxSize:   64,
		},
	}
	job := newJob(req, protocol.BuildTarget{ID: "windows-exe", Format: "exe"}, DefaultSteps(), srv.Client(), srv.URL)

	mapBytes := []byte("0x1000 main\n0x1040 helper\n")
	if err := job.UploadSidecar(context.Background(), "link.map", "minion.map", "text/plain", bytes.NewReader(mapBytes)); err != nil {
		t.Fatalf("UploadSidecar: %v", err)
	}

	// Replace same key.
	mapBytes2 := []byte("0x2000 main\n")
	if err := job.UploadSidecar(context.Background(), "link.map", "minion2.map", "text/plain", bytes.NewReader(mapBytes2)); err != nil {
		t.Fatalf("UploadSidecar replace: %v", err)
	}

	sidecars := job.uploadedSidecars()
	sc, ok := sidecars["link.map"]
	if !ok {
		t.Fatal("expected link.map in uploadedSidecars")
	}
	sum := sha256.Sum256(mapBytes2)
	if sc.Filename != "minion2.map" || sc.Size != int64(len(mapBytes2)) || sc.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("unexpected sidecar descriptor: %+v", sc)
	}
	mu.Lock()
	stored := got["link.map"]
	mu.Unlock()
	if !bytes.Equal(stored, mapBytes2) {
		t.Fatalf("server got %q, want %q", stored, mapBytes2)
	}

	// Oversized sidecar fails with CodeSidecarTooLarge.
	err := job.UploadSidecar(context.Background(), "big", "big.bin", "", bytes.NewReader(bytes.Repeat([]byte("x"), 65)))
	var f *Failure
	if !errors.As(err, &f) || f.Code != CodeSidecarTooLarge {
		t.Fatalf("expected Failure(%s), got %v", CodeSidecarTooLarge, err)
	}

	// Invalid key fails with CodeInvalidResult.
	err = job.UploadSidecar(context.Background(), "BAD/KEY", "x.map", "", bytes.NewReader([]byte("x")))
	if !errors.As(err, &f) || f.Code != CodeInvalidResult {
		t.Fatalf("expected Failure(%s), got %v", CodeInvalidResult, err)
	}

	// Exceeding MaxBuildSidecars fails with CodeInvalidResult.
	for i := 1; i < protocol.MaxBuildSidecars; i++ {
		if err := job.UploadSidecar(context.Background(), fmt.Sprintf("s%d", i), "x.bin", "", bytes.NewReader([]byte("a"))); err != nil {
			t.Fatalf("sidecar %d: %v", i, err)
		}
	}
	err = job.UploadSidecar(context.Background(), "extra", "x.bin", "", bytes.NewReader([]byte("a")))
	if !errors.As(err, &f) || f.Code != CodeInvalidResult {
		t.Fatalf("expected Failure(%s) on 17th sidecar, got %v", CodeInvalidResult, err)
	}
}

func TestReadAndDownloadSidecar(t *testing.T) {
	payload := []byte("symbol table bytes")
	sum := sha256.Sum256(payload)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/factory/builds/b1/sidecars/link.map" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	sc := protocol.BuildSidecar{
		Filename:  "minion.map",
		Size:      int64(len(payload)),
		SHA256:    hex.EncodeToString(sum[:]),
		MediaType: "text/plain",
		URL:       "/api/factory/builds/b1/sidecars/link.map?expires=9999999999&sig=ok",
	}
	call := HelloCall{
		FactoryHelloRequest: protocol.FactoryHelloRequest{
			Build: protocol.FactoryHelloBuild{
				Sidecars: map[string]protocol.BuildSidecar{"link.map": sc},
			},
		},
		transfers: transfers{http: srv.Client(), core: srv.URL},
	}

	got, err := call.ReadSidecar(context.Background(), "link.map")
	if err != nil {
		t.Fatalf("ReadSidecar: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("ReadSidecar got %q, want %q", got, payload)
	}

	dst := filepath.Join(t.TempDir(), "out.map")
	if err := call.DownloadSidecar(context.Background(), "link.map", dst); err != nil {
		t.Fatalf("DownloadSidecar: %v", err)
	}
	disk, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Equal(disk, payload) {
		t.Fatalf("DownloadSidecar got %q, want %q", disk, payload)
	}

	if _, err := call.ReadSidecar(context.Background(), "missing"); err == nil {
		t.Fatal("expected error for missing sidecar")
	}
}
