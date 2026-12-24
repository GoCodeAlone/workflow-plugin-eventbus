package eventbus_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"strconv"
	"testing"
	"time"

	goplugin "github.com/GoCodeAlone/go-plugin"
	"github.com/GoCodeAlone/modular"
	"github.com/GoCodeAlone/workflow"
	eventbus "github.com/GoCodeAlone/workflow-plugin-eventbus"
	eventbusv1 "github.com/GoCodeAlone/workflow-plugin-eventbus/gen"
	"github.com/GoCodeAlone/workflow-plugin-eventbus/steps"
	"github.com/GoCodeAlone/workflow/config"
	ext "github.com/GoCodeAlone/workflow/plugin/external"
	pb "github.com/GoCodeAlone/workflow/plugin/external/proto"
	sdk "github.com/GoCodeAlone/workflow/plugin/external/sdk"
	pluginhttp "github.com/GoCodeAlone/workflow/plugins/http"
	pluginpipeline "github.com/GoCodeAlone/workflow/plugins/pipelinesteps"
	natsserver "github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
)

// One message contract exercised through the actual direct typed Go handler
// and the parsed YAML engine, including the shipped plugin subprocess RPC.
func TestPublishEntrypointContract(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: natsserver.RANDOM_PORT, JetStream: true, NoLog: true, NoSigs: true, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	ns.Start()
	t.Cleanup(func() { ns.Shutdown(); ns.WaitForShutdown() })
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS not ready")
	}
	nc, err := natsgo.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := nc.JetStream(natsgo.Context(ctx))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = js.AddStream(&natsgo.StreamConfig{Name: "CONTRACT", Subjects: []string{"events.>"}}); err != nil {
		t.Fatal(err)
	}
	cfg := &eventbusv1.ClusterConfig{Provider: "nats", DeployTarget: "digitalocean.app_platform", Dsn: ns.ClientURL()}
	broker, err := eventbus.NewClusterModule("contract-broker", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = broker.Init(); err != nil {
		t.Fatal(err)
	}
	if err = broker.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = broker.Stop(context.Background()) })

	client := goplugin.NewClient(&goplugin.ClientConfig{HandshakeConfig: ext.Handshake, Plugins: goplugin.PluginSet{"plugin": &ext.GRPCPlugin{CallbackServer: ext.NewCallbackServer(nil, nil, nil)}}, Cmd: exec.Command(buildBinary(t)), AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC}})
	t.Cleanup(client.Kill)
	transport, err := client.Client()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := transport.Dispense("plugin")
	if err != nil {
		t.Fatal(err)
	}
	pluginClient, ok := raw.(*ext.PluginClient)
	if !ok {
		t.Fatalf("unexpected client %T", raw)
	}
	adapter, err := ext.NewExternalPluginAdapter("workflow-plugin-eventbus", pluginClient, nil)
	if err != nil {
		t.Fatal(err)
	}
	rpc := pb.NewPluginServiceClient(pluginClient.Conn())
	cfgAny, err := anypb.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Use the same ordinary module RPC used by the engine; both brokers point
	// at the same disposable NATS stream but live in distinct processes.
	declareModule(t, context.Background(), rpc, "eventbus.broker", "contract-broker", cfgAny)

	assertMessage := func(t *testing.T, seq string, want []byte) {
		t.Helper()
		n, e := strconv.ParseUint(seq, 10, 64)
		if e != nil || n == 0 {
			t.Fatalf("invalid ack %q", seq)
		}
		m, e := js.GetMsg("CONTRACT", n)
		if e != nil {
			t.Fatal(e)
		}
		if m.Subject != "events.created" || string(m.Data) != string(want) || m.Header.Get("Trace") != "trace-contract" || m.Header.Get("Nats-Correlation-Id") != "corr-contract" {
			t.Fatalf("message mismatch subject=%q payload=%q header=%v", m.Subject, m.Data, m.Header)
		}
	}
	for _, tc := range []struct {
		name, yamlPayload, want string
		currentPayload          any
	}{
		{"raw-template", `'{"item":"{{ .item }}"}'`, `{"item":"synthetic"}`, `{"untrusted":"raw"}`},
		{"structured", "\n            item: '{{ .item }}'\n            count: 2", `{"count":2,"item":"synthetic"}`, map[string]any{"untrusted": true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("go", func(t *testing.T) {
				result, e := steps.PublishHandler(ctx, sdk.TypedStepRequest[*emptypb.Empty, *eventbusv1.PublishRequest]{Config: &emptypb.Empty{}, Input: &eventbusv1.PublishRequest{Subject: "events.created", BrokerRef: "contract-broker", Payload: []byte(tc.want), Headers: map[string]string{"Trace": "trace-contract"}, CorrelationId: "corr-contract"}})
				if e != nil {
					t.Fatal(e)
				}
				assertMessage(t, result.Output.GetSequence(), []byte(tc.want))
			})
			t.Run("yaml", func(t *testing.T) {
				h := buildPublishEngine(t, adapter, fmt.Sprintf(`modules:
  - name: router
    type: http.router
pipelines:
  publish-contract:
    trigger:
      type: http
      config:
        path: /publish-contract
        method: POST
    steps:
      - name: publish
        type: step.eventbus.publish
        config:
          subject: events.created
          broker_ref: contract-broker
          headers:
            Trace: trace-contract
          correlation_id: corr-contract
          payload: %s
`, tc.yamlPayload))
				result, err := h.ExecutePipelineContext(ctx, "publish-contract", map[string]any{"item": "synthetic", "broker_ref": map[string]any{"not": "a broker"}, "subject": "events.untrusted", "headers": map[string]any{"Trace": []any{1, 2}}, "correlation_id": 1, "payload": tc.currentPayload})
				if err != nil {
					t.Fatal(err)
				}
				seq, ok := result.StepOutputs["publish"]["sequence"].(string)
				if !ok {
					t.Fatal("missing typed sequence")
				}
				assertMessage(t, seq, []byte(tc.want))
			})
		})
	}
	t.Run("legacy-empty-wire", func(t *testing.T) {
		cfg, err := anypb.New(&emptypb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		input, err := anypb.New(&eventbusv1.PublishRequest{Subject: "events.created", BrokerRef: "contract-broker", Payload: []byte("legacy"), Headers: map[string]string{"Trace": "trace-contract"}, CorrelationId: "corr-contract"})
		if err != nil {
			t.Fatal(err)
		}
		created, err := rpc.CreateStep(ctx, &pb.CreateStepRequest{Type: "step.eventbus.publish", Name: "legacy", TypedConfig: cfg})
		mustNoRPCErr(t, "create legacy", err, created.GetError())
		result, err := rpc.ExecuteStep(ctx, &pb.ExecuteStepRequest{HandleId: created.HandleId, TypedConfig: cfg, TypedInput: input})
		mustNoRPCErr(t, "execute legacy", err, result.GetError())
		var output eventbusv1.PublishResponse
		if err = result.GetTypedOutput().UnmarshalTo(&output); err != nil {
			t.Fatal(err)
		}
		assertMessage(t, output.GetSequence(), []byte("legacy"))
	})
	t.Run("empty-config-yaml-input", func(t *testing.T) {
		h := buildPublishEngine(t, adapter, `modules:
  - name: router
    type: http.router
pipelines:
  input-publish:
    trigger:
      type: http
      config:
        path: /input-publish
        method: POST
    steps:
      - name: publish
        type: step.eventbus.publish
        config: {}
`)
		result, err := h.ExecutePipelineContext(ctx, "input-publish", map[string]any{"subject": "events.created", "broker_ref": "contract-broker", "payload": base64.StdEncoding.EncodeToString([]byte("input")), "headers": map[string]any{"Trace": "trace-contract"}, "correlation_id": "corr-contract"})
		if err != nil {
			t.Fatal(err)
		}
		seq, ok := result.StepOutputs["publish"]["sequence"].(string)
		if !ok {
			t.Fatal("missing typed sequence")
		}
		assertMessage(t, seq, []byte("input"))
		for _, tc := range []struct {
			name             string
			payload, headers any
		}{
			{"raw-non-base64", `{"reject":true}`, map[string]any{"Trace": "trace-contract"}},
			{"structured-payload", map[string]any{"reject": true}, map[string]any{"Trace": "trace-contract"}},
			{"invalid-headers", base64.StdEncoding.EncodeToString([]byte("reject")), map[string]any{"Trace": []any{1, 2}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				before, err := js.StreamInfo("CONTRACT")
				if err != nil {
					t.Fatal(err)
				}
				_, err = h.ExecutePipelineContext(ctx, "input-publish", map[string]any{"subject": "events.created", "broker_ref": "contract-broker", "payload": tc.payload, "headers": tc.headers, "correlation_id": "corr-contract"})
				if err == nil {
					t.Fatal("malformed typed input accepted")
				}
				after, err := js.StreamInfo("CONTRACT")
				if err != nil {
					t.Fatal(err)
				}
				if after.State.Msgs != before.State.Msgs {
					t.Fatal("malformed typed input published message")
				}
			})
		}
	})
	t.Run("resolved-empty-subject-is-not-input-mode", func(t *testing.T) {
		h := buildPublishEngine(t, adapter, `modules:
  - name: router
    type: http.router
pipelines:
  reject-empty:
    trigger:
      type: http
      config:
        path: /reject-empty
        method: POST
    steps:
      - name: publish
        type: step.eventbus.publish
        config:
          subject: '{{ .empty_subject }}'
`)
		before, err := js.StreamInfo("CONTRACT")
		if err != nil {
			t.Fatal(err)
		}
		_, err = h.ExecutePipelineContext(ctx, "reject-empty", map[string]any{"empty_subject": "", "subject": "events.created", "broker_ref": "contract-broker"})
		if err == nil {
			t.Fatal("authored blank subject inherited runtime routing")
		}
		after, err := js.StreamInfo("CONTRACT")
		if err != nil {
			t.Fatal(err)
		}
		if after.State.Msgs != before.State.Msgs {
			t.Fatal("refused config published message")
		}
	})
	t.Run("unknown-config", func(t *testing.T) {
		f := adapter.StepFactories()["step.eventbus.publish"]
		if _, e := f("unrecognized", map[string]any{"subject": "events.created", "stream_name": "not-a-broker"}, nil); e == nil {
			t.Fatal("unknown config accepted")
		}
	})
}

// Build the real Workflow engine with only the builtins this contract needs.
// wftest's all-builtins harness would unnecessarily select the actor plugin's
// newer broker and testcontainers versions in this independently released plugin.
func buildPublishEngine(t *testing.T, adapter *ext.ExternalPluginAdapter, source string) *workflow.StdEngine {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	app := modular.NewStdApplication(nil, logger)
	engine := workflow.NewStdEngine(app, logger)
	t.Cleanup(func() { _ = engine.Stop(context.Background()) })
	if err := engine.LoadPlugin(pluginhttp.New()); err != nil {
		t.Fatal(err)
	}
	if err := engine.LoadPlugin(pluginpipeline.New()); err != nil {
		t.Fatal(err)
	}
	if err := engine.LoadPluginWithOverride(adapter); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadFromString(source)
	if err != nil {
		t.Fatal(err)
	}
	if err = engine.BuildFromConfig(cfg); err != nil {
		t.Fatal(err)
	}
	return engine
}
