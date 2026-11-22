package factory

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/logoscore/logos-golang-factory-core/pkg/codeclink"
	"github.com/logoscore/logos-golang-module-core/pkg/lifecycle"
	"github.com/logoscore/logos-golang-module-core/pkg/mgmt"
	"github.com/logoscore/logos-golang-module-core/pkg/module"
	"github.com/logoscore/logos-golang-protocol/protocol"
)

func TestRPCQueue(t *testing.T) {
	if got := RPCQueue("bob-1"); got != "logos.factory.rpc.bob-1" {
		t.Fatalf("RPCQueue = %q", got)
	}
}

func TestRunRefusesInvalidConfig(t *testing.T) {
	valid := func() Config {
		schema := testSchema()
		return Config{
			Config: module.Config{
				AMQPURL:  "amqp://guest:guest@127.0.0.1:1/",
				Identity: lifecycle.Identity{ModuleName: "bob", Instance: "bob-test"},
			},
			Build:   &schema,
			Builder: uploadAndReturn(Result{}),
			CoreURL: "http://127.0.0.1:1",
		}
	}
	noop := func(context.Context, json.RawMessage) (any, error) { return nil, nil }
	for _, c := range []struct {
		want   string
		mutate func(c *Config)
	}{
		{"module type must be", func(c *Config) { c.Identity.ModuleType = protocol.ServiceChannel }},
		{"Build schema is required", func(c *Config) { c.Build = nil }},
		{"invalid build schema", func(c *Config) { c.Build.Targets = nil }},
		{"Builder is required", func(c *Config) { c.Builder = nil }},
		{"CoreURL is required", func(c *Config) { c.CoreURL = "" }},
		{"core base URL", func(c *Config) { c.CoreURL = "core:8080" }},
		{"MaxConcurrentBuilds", func(c *Config) { c.MaxConcurrentBuilds = -1 }},
		{`must not take "factory.build"`, func(c *Config) {
			c.Handlers = map[string]mgmt.HandlerFunc{protocol.TypeFactoryBuild: noop}
		}},
		{`duplicate action "drain"`, func(c *Config) { // the builds section's
			own, err := mgmt.New(protocol.ManagementManifest{SchemaVersion: protocol.ManagementSchemaV1,
				Actions: []protocol.ActionSpec{{Name: ActionDrain, Risk: protocol.RiskHigh}}})
			if err != nil {
				t.Fatal(err)
			}
			c.Management = own
		}},
		{"AMQPURL is required", func(c *Config) { c.AMQPURL = "" }}, // module.Run's own check
		// A codec of the factory's own (docs: Codecs).
		{"names a codec of the factory's own (bob.xor): Codec is required", func(c *Config) { translating(c, nil) }},
		{"Codec is for a build schema that names", func(c *Config) { c.Codec, c.CoreURL = nopCodec{}, "http://core:8080" }},
		{`codec "bob.xor" is not module "acme"'s`, func(c *Config) { translating(c, nopCodec{}); c.Identity.ModuleName = "acme" }},
		// Past the checks, the link starts and stops with Run.
		{"AMQPURL is required", func(c *Config) { translating(c, nopCodec{}); c.AMQPURL = "" }},
		// Composite commands (docs: Task Outsourcing): each needs its code.
		{`composite command "relay" needs its code: Composers["relay"] is required`, func(c *Config) { compositing(c, nil) }},
		{`the build schema has no composite command "shell": Composers names it`, func(c *Config) {
			compositing(c, map[string]Composer{"relay": decides(Decision{}), "shell": decides(Decision{})})
		}},
		{"MaxConcurrentDecisions must not be negative", func(c *Config) {
			compositing(c, map[string]Composer{"relay": decides(Decision{})})
			c.MaxConcurrentDecisions = -1
		}},
		{`must not take "factory.compose"`, func(c *Config) {
			c.Handlers = map[string]mgmt.HandlerFunc{protocol.TypeFactoryCompose: noop}
		}},
		// Past the checks, factory.compose is served.
		{"AMQPURL is required", func(c *Config) { compositing(c, map[string]Composer{"relay": decides(Decision{})}); c.AMQPURL = "" }},
		// Factory commands (docs: Factory Commands): each needs its code.
		{`factory command "whois" needs its code: FactoryCommands["whois"] is required`, func(c *Config) { commanding(c, nil) }},
		{`the build schema has no factory command "decode": FactoryCommands names it`, func(c *Config) {
			commanding(c, map[string]FactoryCommand{"whois": runs(CommandResult{OK: true}), "decode": runs(CommandResult{OK: true})})
		}},
		{"MaxConcurrentCommands must not be negative", func(c *Config) {
			commanding(c, map[string]FactoryCommand{"whois": runs(CommandResult{OK: true})})
			c.MaxConcurrentCommands = -1
		}},
		{`must not take "factory.command"`, func(c *Config) {
			c.Handlers = map[string]mgmt.HandlerFunc{protocol.TypeFactoryCommand: noop}
		}},
		{`must not take "factory.command.cancel"`, func(c *Config) {
			c.Handlers = map[string]mgmt.HandlerFunc{protocol.TypeFactoryCommandCancel: noop}
		}},
		// Past the checks, factory.command is served.
		{"AMQPURL is required", func(c *Config) {
			commanding(c, map[string]FactoryCommand{"whois": runs(CommandResult{OK: true})})
			c.AMQPURL = ""
		}},
	} {
		cfg := valid()
		c.mutate(&cfg)
		if err := Run(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("want an error containing %q, got %v", c.want, err)
		}
	}
}

// translating makes c's schema name a suite of the factory's own, with
// codec translating it.
func translating(c *Config, codec codeclink.Codec) {
	c.Build.Crypto, c.Build.Codec = "bob.xor", &protocol.BuildCodec{Growth: 150}
	c.Codec, c.CoreURL = codec, "http://127.0.0.1:1"
}

// compositing gives c's schema a composite command, relay, with code as the
// factory's Composers.
func compositing(c *Config, code map[string]Composer) {
	c.Build.Commands = append(c.Build.Commands, protocol.BuildCommand{ID: "relay", Op: 3, Composite: true, Uses: []string{"shell"}})
	c.Composers = code
}

// commanding gives c's schema a factory command, whois, with code as the
// factory's FactoryCommands.
func commanding(c *Config, code map[string]FactoryCommand) {
	c.Build.FactoryCommands = append(c.Build.FactoryCommands, whois)
	c.FactoryCommands = code
}

// nopCodec answers nothing.
type nopCodec struct{}

func (nopCodec) Inbound(context.Context, codeclink.Inbound) (codeclink.Opened, error) {
	return codeclink.Opened{}, nil
}
func (nopCodec) Outbound(context.Context, codeclink.Outbound) ([]byte, error) { return nil, nil }
func (nopCodec) Keys(context.Context, codeclink.KeysFor) (codeclink.Keys, error) {
	return codeclink.Keys{}, nil
}
