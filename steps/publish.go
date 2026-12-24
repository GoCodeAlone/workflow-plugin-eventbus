// Package steps provides typed step handlers for the workflow-plugin-eventbus
// plugin: publish, consume, and ack operations dispatched through the
// providers.RuntimeBroker abstraction.
package steps

import (
	"context"
	"encoding/json"
	"fmt"

	eventbus "github.com/GoCodeAlone/workflow-plugin-eventbus"
	eventbusv1 "github.com/GoCodeAlone/workflow-plugin-eventbus/gen"
	sdk "github.com/GoCodeAlone/workflow/plugin/external/sdk"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
)

// PublishHandler implements step.eventbus.publish. It dispatches the publish
// through the broker named by PublishRequest.broker_ref via LookupRuntime,
// then calls RuntimeBroker.Publish on the registered runtime/connection pair.
//
// Legacy fallback: when broker_ref is empty AND exactly one broker module is
// registered, that broker is used automatically. The fallback exists so
// configs predating the broker_ref proto field continue to work in single-bus
// deployments; multi-bus workflows must set broker_ref explicitly.
//
// Direct typed callers supply all parameters via the input message.
func PublishHandler(
	ctx context.Context,
	req sdk.TypedStepRequest[*emptypb.Empty, *eventbusv1.PublishRequest],
) (*sdk.TypedStepResult[*eventbusv1.PublishResponse], error) {
	input := req.Input
	if input.GetSubject() == "" {
		return nil, fmt.Errorf("step.eventbus.publish: subject is required")
	}

	rb, conn, err := eventbus.LookupRuntimeWithFallback(input.GetBrokerRef())
	if err != nil {
		return nil, fmt.Errorf("step.eventbus.publish: %w", err)
	}

	resp, err := rb.Publish(ctx, conn, input)
	if err != nil {
		return nil, fmt.Errorf("step.eventbus.publish: %w", err)
	}

	return &sdk.TypedStepResult[*eventbusv1.PublishResponse]{Output: resp}, nil
}

// publishConfigured adapts the authored YAML config to the same typed request
// used by direct Go callers. No field-level merge with pipeline Current: an
// authored config governs the entire publish, including broker and subject.
func publishConfigured(ctx context.Context, req sdk.TypedStepRequest[*eventbusv1.PublishConfig, *eventbusv1.PublishInput]) (*sdk.TypedStepResult[*eventbusv1.PublishResponse], error) {
	var input *eventbusv1.PublishRequest
	cfg := req.Config
	if cfg != nil && len(cfg.ProtoReflect().GetUnknown()) != 0 {
		return nil, fmt.Errorf("step.eventbus.publish: unknown config fields")
	}
	if proto.Size(cfg) != 0 {
		var payload []byte
		if value := cfg.GetPayload(); value != nil {
			if text, ok := value.GetKind().(*structpb.Value_StringValue); ok {
				payload = []byte(text.StringValue)
			} else {
				var err error
				payload, err = json.Marshal(value.AsInterface())
				if err != nil {
					return nil, fmt.Errorf("step.eventbus.publish: encode payload: %w", err)
				}
			}
		}
		input = &eventbusv1.PublishRequest{Subject: cfg.GetSubject(), Payload: payload, Headers: cfg.GetHeaders(), CorrelationId: cfg.GetCorrelationId(), BrokerRef: cfg.GetBrokerRef()}
	} else if req.Input != nil {
		// The negotiated projection deliberately delays type checking until
		// input-only mode. Preserve PublishRequest's strict protojson rules
		// (in particular, bytes must be base64 text, headers string-valued).
		if len(req.Input.ProtoReflect().GetUnknown()) != 0 {
			return nil, fmt.Errorf("step.eventbus.publish: unknown input fields")
		}
		data, err := protojson.Marshal(req.Input)
		if err != nil {
			return nil, fmt.Errorf("step.eventbus.publish: encode typed input: %w", err)
		}
		input = &eventbusv1.PublishRequest{}
		if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(data, input); err != nil {
			return nil, fmt.Errorf("step.eventbus.publish: decode typed input: %w", err)
		}
	}
	return PublishHandler(ctx, sdk.TypedStepRequest[*emptypb.Empty, *eventbusv1.PublishRequest]{Config: &emptypb.Empty{}, Input: input})
}
