package factory

import (
	"context"
	"fmt"

	"github.com/logoscore/logos-golang-protocol/protocol"
)

// CodeSidecarTooLarge is returned by Job.UploadSidecar when a sidecar exceeds
// BuildRequest.Sidecars.MaxSize.
const CodeSidecarTooLarge = "sidecar_too_large"

func sidecarAsBuildFile(key string, sc protocol.BuildSidecar) protocol.BuildFile {
	return protocol.BuildFile{
		ID:        key,
		Name:      sc.Filename,
		Size:      sc.Size,
		SHA256:    sc.SHA256,
		MediaType: sc.MediaType,
		URL:       sc.URL,
	}
}

func (t transfers) readSidecar(ctx context.Context, sidecars map[string]protocol.BuildSidecar, key string) ([]byte, error) {
	sc, ok := sidecars[key]
	if !ok {
		return nil, fmt.Errorf("sidecar %q not found", key)
	}
	if sc.Size > MaxInMemoryInputBytes {
		return nil, fmt.Errorf("download sidecar %q (%s): %d bytes exceeds %d byte ReadSidecar limit; use DownloadSidecar",
			key, sc.Filename, sc.Size, MaxInMemoryInputBytes)
	}
	return t.readFile(ctx, sidecarAsBuildFile(key, sc))
}

func (t transfers) downloadSidecar(ctx context.Context, sidecars map[string]protocol.BuildSidecar, key, path string) error {
	sc, ok := sidecars[key]
	if !ok {
		return fmt.Errorf("sidecar %q not found", key)
	}
	return t.download(ctx, sidecarAsBuildFile(key, sc), path)
}

// Sidecar returns the build sidecar descriptor for key, if the build emitted one.
func (c HelloCall) Sidecar(key string) (protocol.BuildSidecar, bool) {
	sc, ok := c.Build.Sidecars[key]
	return sc, ok
}

// ReadSidecar downloads sidecar key into memory (up to MaxInMemoryInputBytes),
// checking its size and SHA-256.
func (c HelloCall) ReadSidecar(ctx context.Context, key string) ([]byte, error) {
	return c.readSidecar(ctx, c.Build.Sidecars, key)
}

// DownloadSidecar streams sidecar key to path, checking its size and SHA-256.
func (c HelloCall) DownloadSidecar(ctx context.Context, key, path string) error {
	return c.downloadSidecar(ctx, c.Build.Sidecars, key, path)
}

// Sidecar returns the build sidecar descriptor for key, if the build emitted one.
func (c PrepareCommandsCall) Sidecar(key string) (protocol.BuildSidecar, bool) {
	sc, ok := c.Build.Sidecars[key]
	return sc, ok
}

// ReadSidecar downloads sidecar key into memory (up to MaxInMemoryInputBytes),
// checking its size and SHA-256.
func (c PrepareCommandsCall) ReadSidecar(ctx context.Context, key string) ([]byte, error) {
	return c.readSidecar(ctx, c.Build.Sidecars, key)
}

// DownloadSidecar streams sidecar key to path, checking its size and SHA-256.
func (c PrepareCommandsCall) DownloadSidecar(ctx context.Context, key, path string) error {
	return c.downloadSidecar(ctx, c.Build.Sidecars, key, path)
}

// Sidecar returns the build sidecar descriptor for key, if the build emitted one.
func (c PreprocessCall) Sidecar(key string) (protocol.BuildSidecar, bool) {
	sc, ok := c.Sidecars[key]
	return sc, ok
}

// ReadSidecar downloads sidecar key into memory (up to MaxInMemoryInputBytes),
// checking its size and SHA-256.
func (c PreprocessCall) ReadSidecar(ctx context.Context, key string) ([]byte, error) {
	return c.readSidecar(ctx, c.Sidecars, key)
}

// DownloadSidecar streams sidecar key to path, checking its size and SHA-256.
func (c PreprocessCall) DownloadSidecar(ctx context.Context, key, path string) error {
	return c.downloadSidecar(ctx, c.Sidecars, key, path)
}

// Sidecar returns the build sidecar descriptor for key, if the build emitted one.
func (c PostprocessCall) Sidecar(key string) (protocol.BuildSidecar, bool) {
	sc, ok := c.Sidecars[key]
	return sc, ok
}

// ReadSidecar downloads sidecar key into memory (up to MaxInMemoryInputBytes),
// checking its size and SHA-256.
func (c PostprocessCall) ReadSidecar(ctx context.Context, key string) ([]byte, error) {
	return c.readSidecar(ctx, c.Sidecars, key)
}

// DownloadSidecar streams sidecar key to path, checking its size and SHA-256.
func (c PostprocessCall) DownloadSidecar(ctx context.Context, key, path string) error {
	return c.downloadSidecar(ctx, c.Sidecars, key, path)
}

// Sidecar returns the build sidecar descriptor for key, if the build emitted one.
func (c ComposeCall) Sidecar(key string) (protocol.BuildSidecar, bool) {
	sc, ok := c.Sidecars[key]
	return sc, ok
}

// ReadSidecar downloads sidecar key into memory (up to MaxInMemoryInputBytes),
// checking its size and SHA-256.
func (c ComposeCall) ReadSidecar(ctx context.Context, key string) ([]byte, error) {
	return c.readSidecar(ctx, c.Sidecars, key)
}

// DownloadSidecar streams sidecar key to path, checking its size and SHA-256.
func (c ComposeCall) DownloadSidecar(ctx context.Context, key, path string) error {
	return c.downloadSidecar(ctx, c.Sidecars, key, path)
}

func (t *CommandTask) effectiveSidecars() map[string]protocol.BuildSidecar {
	if len(t.Sidecars) > 0 {
		return t.Sidecars
	}
	return t.Build.Sidecars
}

// Sidecar returns the build sidecar descriptor for key, if the build emitted one.
func (t *CommandTask) Sidecar(key string) (protocol.BuildSidecar, bool) {
	sc, ok := t.effectiveSidecars()[key]
	return sc, ok
}

// ReadSidecar downloads sidecar key into memory (up to MaxInMemoryInputBytes),
// checking its size and SHA-256.
func (t *CommandTask) ReadSidecar(ctx context.Context, key string) ([]byte, error) {
	return t.readSidecar(ctx, t.effectiveSidecars(), key)
}

// DownloadSidecar streams sidecar key to path, checking its size and SHA-256.
func (t *CommandTask) DownloadSidecar(ctx context.Context, key, path string) error {
	return t.downloadSidecar(ctx, t.effectiveSidecars(), key, path)
}
