package factory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/logoscore/logos-golang-protocol/protocol"
)

// tokenHolder stores a task's current api_token safely across goroutines (e.g.
// while factory.command.output replies refresh it).
type tokenHolder struct {
	mu    sync.RWMutex
	token string
}

func newTokenHolder(token string) *tokenHolder {
	return &tokenHolder{token: token}
}

func (h *tokenHolder) get() string {
	if h == nil {
		return ""
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.token
}

func (h *tokenHolder) set(token string) {
	if h == nil || token == "" {
		return
	}
	h.mu.Lock()
	h.token = token
	h.mu.Unlock()
}

// GraphQLError is returned by GraphQL calls when core's GraphQL endpoint reports
// one or more errors in the response body.
type GraphQLError struct {
	Message string `json:"message"`
	Code    string `json:"code,omitempty"`
}

func (e GraphQLError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("%s (%s)", e.Message, e.Code)
	}
	return e.Message
}

func (t transfers) callAPI(ctx context.Context, token, method, path string, body io.Reader, contentType string, idempotencyKey ...string) (*http.Response, error) {
	if token == "" {
		return nil, errors.New("no api_token on this task call (declare api_scopes on the command)")
	}
	u, err := t.link(path)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if len(idempotencyKey) > 0 && idempotencyKey[0] != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey[0])
	}
	return t.http.Do(req)
}

func (t transfers) callGraphQL(ctx context.Context, token, query string, variables map[string]any, out any, idempotencyKey ...string) error {
	payload, err := json.Marshal(struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables,omitempty"`
	}{
		Query:     query,
		Variables: variables,
	})
	if err != nil {
		return fmt.Errorf("encode graphql request: %w", err)
	}
	resp, err := t.callAPI(ctx, token, http.MethodPost, "/api/v1/graphql", bytes.NewReader(payload), "application/json", idempotencyKey...)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return fmt.Errorf("read graphql response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("graphql HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var env struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message    string         `json:"message"`
			Extensions map[string]any `json:"extensions"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return fmt.Errorf("decode graphql response: %w", err)
	}
	if len(env.Errors) > 0 {
		code, _ := env.Errors[0].Extensions["code"].(string)
		return GraphQLError{Message: env.Errors[0].Message, Code: code}
	}
	if out != nil && len(env.Data) > 0 && string(env.Data) != "null" {
		if err := json.Unmarshal(env.Data, out); err != nil {
			return fmt.Errorf("decode graphql data: %w", err)
		}
	}
	return nil
}

func (t transfers) fetchJSON(ctx context.Context, token, path string, out any) error {
	resp, err := t.callAPI(ctx, token, http.MethodGet, path, nil, "")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return json.Unmarshal(raw, out)
}

func (t transfers) fetchSessionRecord(ctx context.Context, taskID, token string) (protocol.SessionRecord, error) {
	var rec protocol.SessionRecord
	err := t.fetchJSON(ctx, token, "/api/factory/tasks/"+taskID+"/session", &rec)
	return rec, err
}

func (t transfers) fetchBuildRecord(ctx context.Context, taskID, token string) (protocol.BuildRecord, error) {
	var rec protocol.BuildRecord
	err := t.fetchJSON(ctx, token, "/api/factory/tasks/"+taskID+"/build", &rec)
	return rec, err
}

func hasAPIScope(scopes []string, scope string) bool {
	return slices.Contains(scopes, scope)
}
