package factory

import (
	"context"
	"errors"
	"fmt"

	"github.com/logoscore/logos-golang-protocol/protocol"
)

// MachineInterface is one network interface on a discovered machine. Addresses
// must be in CIDR form (e.g. "10.0.5.12/24"); core drops loopback and
// link-local addresses automatically.
type MachineInterface struct {
	Name      string   `json:"name"`
	MAC       string   `json:"mac,omitempty"`
	Addresses []string `json:"addresses,omitempty"`
}

// MachineRoute is a routing-table entry on a discovered machine. Destination
// must be in CIDR form (e.g. "0.0.0.0/0"); core drops on-link (empty gateway)
// and non-pivot noise routes automatically.
type MachineRoute struct {
	Destination string `json:"destination"`
	Gateway     string `json:"gateway,omitempty"`
	Interface   string `json:"interface,omitempty"`
}

// MachineLogin is an observed user footprint on a discovered machine.
type MachineLogin struct {
	User     string `json:"user"`
	From     string `json:"from,omitempty"`
	TTY      string `json:"tty,omitempty"`
	LastSeen string `json:"lastSeen,omitempty"`
	Count    int    `json:"count,omitempty"`
}

// MachineEnrichment carries structured machine discoveries and/or raw recon CLI
// output to merge non-destructively into the call's session machine.
type MachineEnrichment struct {
	Hostname   string             `json:"hostname,omitempty"`
	OS         string             `json:"os,omitempty"`
	Interfaces []MachineInterface `json:"interfaces,omitempty"`
	Routes     []MachineRoute     `json:"routes,omitempty"`
	Logins     []MachineLogin     `json:"logins,omitempty"`
	RawText    string             `json:"rawText,omitempty"`
}

// EnrichedMachine is the session's Findings Machine returned by
// EnrichSessionMachine.
type EnrichedMachine struct {
	ID         string             `json:"id"`
	Rev        int64              `json:"rev"`
	Hostname   string             `json:"hostname"`
	OS         string             `json:"os"`
	Interfaces []MachineInterface `json:"interfaces"`
	Routes     []MachineRoute     `json:"routes"`
	Logins     []MachineLogin     `json:"logins"`
}

const enrichSessionMachineMutation = `mutation($sessionId: ID!, $input: EnrichSessionMachineInput!) {
  enrichSessionMachine(sessionId: $sessionId, input: $input) {
    id
    rev
    hostname
    os
    interfaces { name mac addresses }
    routes { destination gateway interface }
    logins { user from tty lastSeen count }
  }
}`

func (t transfers) enrichSessionMachine(
	ctx context.Context,
	token string,
	scopes []string,
	sessionID string,
	in MachineEnrichment,
	defaultIdem string,
	idempotencyKey ...string,
) (*EnrichedMachine, error) {
	if !hasAPIScope(scopes, protocol.ScopeMachinesWrite) {
		return nil, errors.New("task token lacks machines:write scope")
	}
	if sessionID == "" {
		return nil, errors.New("session_id is empty on this call")
	}
	idem := defaultIdem
	if len(idempotencyKey) > 0 && idempotencyKey[0] != "" {
		idem = idempotencyKey[0]
	}
	var resp struct {
		EnrichSessionMachine EnrichedMachine `json:"enrichSessionMachine"`
	}
	err := t.callGraphQL(ctx, token, enrichSessionMachineMutation, map[string]any{
		"sessionId": sessionID,
		"input":     in,
	}, &resp, idem)
	if err != nil {
		return nil, err
	}
	return &resp.EnrichSessionMachine, nil
}

// EnrichSessionMachine merges discovered interfaces, routes, logins, hostname,
// OS, or raw CLI output into the session's Findings Machine (requires
// machines:write).
func (c PostprocessCall) EnrichSessionMachine(ctx context.Context, in MachineEnrichment, idempotencyKey ...string) (*EnrichedMachine, error) {
	return c.enrichSessionMachine(ctx, c.APIToken, c.APIScopes, c.SessionID, in, c.TaskID+":postprocess:enrich-machine", idempotencyKey...)
}

// EnrichSessionMachine merges discovered machine data into the session's
// Findings Machine (requires machines:write).
func (c PreprocessCall) EnrichSessionMachine(ctx context.Context, in MachineEnrichment, idempotencyKey ...string) (*EnrichedMachine, error) {
	return c.enrichSessionMachine(ctx, c.APIToken, c.APIScopes, c.SessionID, in, c.TaskID+":preprocess:enrich-machine", idempotencyKey...)
}

// EnrichSessionMachine merges discovered machine data into the session's
// Findings Machine (requires machines:write).
func (c ComposeCall) EnrichSessionMachine(ctx context.Context, in MachineEnrichment, idempotencyKey ...string) (*EnrichedMachine, error) {
	return c.enrichSessionMachine(ctx, c.APIToken, c.APIScopes, c.SessionID, in, fmt.Sprintf("%s:compose:%d:enrich-machine", c.TaskID, c.Seq), idempotencyKey...)
}

// EnrichSessionMachine merges discovered machine data into the session's
// Findings Machine (requires machines:write).
func (t *CommandTask) EnrichSessionMachine(ctx context.Context, in MachineEnrichment, idempotencyKey ...string) (*EnrichedMachine, error) {
	return t.enrichSessionMachine(ctx, t.CurrentAPIToken(), t.APIScopes, t.SessionID, in, t.TaskID+":command:enrich-machine", idempotencyKey...)
}

// EnrichSessionMachine merges discovered machine data into the session's
// Findings Machine (requires machines:write).
func (c HelloCall) EnrichSessionMachine(ctx context.Context, in MachineEnrichment, idempotencyKey ...string) (*EnrichedMachine, error) {
	return c.enrichSessionMachine(ctx, c.APIToken, c.APIScopes, c.SessionID, in, c.CallID+":hello:enrich-machine", idempotencyKey...)
}
