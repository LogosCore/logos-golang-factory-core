package factory_test

import (
	"context"
	"errors"
	"testing"

	"github.com/logoscore/logos-golang-factory-core/pkg/factory"
	"github.com/logoscore/logos-golang-factory-core/pkg/factorytest"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

// Registry is a registry the factory reaches.
type Registry interface {
	Lookup(ctx context.Context, address string) (string, error)
}

// whois is the Factory Commands page's example (docs:
// contracts/factory-commands.md, A factory's code), as it is there: it looks
// an address up in a registry the factory reaches, the session's external
// address when the operator gave none.
type whois struct{ registry Registry }

func (w whois) Run(ctx context.Context, t *factory.CommandTask) (factory.CommandResult, error) {
	addr, _ := t.Args["address"].(string)
	if addr == "" {
		addr = t.Session.PeerAddress // the session's external address
	}
	if addr == "" {
		return factory.CommandResult{Err: "no address given, and the session has no external one"}, nil
	}
	t.Printf("looking up %s", addr)
	holder, err := w.registry.Lookup(ctx, addr)
	if err != nil {
		return factory.CommandResult{}, err // the factory could not run it: the task fails
	}
	t.Printf("%s: %s", addr, holder)
	return factory.CommandResult{OK: true, Data: map[string]any{"address": addr, "holder": holder}}, nil
}

// registry answers from a map; down, it cannot be reached.
type registry struct {
	holders map[string]string
	down    bool
}

func (r registry) Lookup(_ context.Context, address string) (string, error) {
	if r.down {
		return "", errors.New("the registry cannot be reached")
	}
	return r.holders[address], nil
}

var whoisSchema = func() protocol.BuildSchema {
	s := protocol.BuildSchema{SchemaVersion: protocol.BuildSchemaV3, Version: 1,
		Channels: []protocol.BuildChannel{{ModuleName: "http", Num: 1, Versions: []int{2}, Kinds: []protocol.BuildKind{{Kind: protocol.KindReverseCall}}}},
		Targets:  []protocol.BuildTarget{{ID: "windows-exe", Format: "exe", Platforms: []string{"windows/amd64"}}},
		FactoryCommands: []protocol.FactoryCommand{{ID: "whois", Label: "Who holds the address",
			Description: "Looks the address up in a registry the factory reaches.",
			Params:      []protocol.FieldSpec{{Key: "address", Type: protocol.FieldString, Label: "Address", Description: "Empty: the session's external address"}}}},
	}
	return s
}()

func TestWhoisExample(t *testing.T) {
	st := factorytest.NewStore(t)
	code := whois{registry: registry{holders: map[string]string{"203.0.113.7": "Example Net", "198.51.100.1": "Other Net"}}}
	sess := factorytest.Session(whoisSchema)
	sess.PeerAddress = "203.0.113.7"
	call := func(args map[string]any) protocol.FactoryCommandRequest {
		return protocol.FactoryCommandRequest{Command: "whois", Args: args, Session: sess}
	}

	// The session's own address, then one the operator gave.
	for _, c := range []struct {
		args         map[string]any
		addr, holder string
	}{{map[string]any{"address": ""}, "203.0.113.7", "Example Net"}, {map[string]any{"address": "198.51.100.1"}, "198.51.100.1", "Other Net"}} {
		out := factorytest.Command(t, whoisSchema, code, st, call(c.args))
		if want := "looking up " + c.addr + "\n" + c.addr + ": " + c.holder + "\n"; string(out.Output) != want {
			t.Fatalf("output %q, want %q", out.Output, want)
		}
		if r := out.Result; r.State != protocol.EndDone || !r.OK || string(r.Data) != `{"address":"`+c.addr+`","holder":"`+c.holder+`"}` {
			t.Fatalf("result %+v", r)
		}
	}

	// Nothing to look up: done, not ok.
	sess.PeerAddress = ""
	if r := factorytest.Command(t, whoisSchema, code, st, call(nil)).Result; r.State != protocol.EndDone || r.OK || r.Err == "" {
		t.Fatalf("no address: %+v", r)
	}
	// The registry down: the factory could not run it.
	sess.PeerAddress = "203.0.113.7"
	down := whois{registry: registry{down: true}}
	if r := factorytest.Command(t, whoisSchema, down, st, call(nil)).Result; r.State != protocol.EndFailed || r.Err != "the registry cannot be reached" {
		t.Fatalf("registry down: %+v", r)
	}
}
