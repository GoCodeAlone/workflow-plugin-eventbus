package steps

import (
	eventbusv1 "github.com/GoCodeAlone/workflow-plugin-eventbus/gen"
	sdk "github.com/GoCodeAlone/workflow/plugin/external/sdk"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Compile-time assertions: each factory implements sdk.TypedStepProvider.
var (
	_ sdk.TypedStepProvider = (*sdk.TypedStepFactory[*emptypb.Empty, *eventbusv1.PublishRequest, *eventbusv1.PublishResponse])(nil)
	_ sdk.TypedStepProvider = (*sdk.TypedStepFactory[*emptypb.Empty, *eventbusv1.ConsumeRequest, *eventbusv1.ConsumeResponse])(nil)
	_ sdk.TypedStepProvider = (*sdk.TypedStepFactory[*emptypb.Empty, *eventbusv1.AckRequest, *eventbusv1.AckResponse])(nil)
)

// PublishFactory is the original typed-input provider. Existing Go callers
// and explicit Empty-config wire clients retain this contract.
var PublishFactory = sdk.NewTypedStepFactory(
	"step.eventbus.publish",
	&emptypb.Empty{},
	&eventbusv1.PublishRequest{},
	PublishHandler,
)

// ConfiguredPublishFactory serves the negotiated PublishConfig contract while
// retaining original typed input-only clients that create with nil or Empty.
var ConfiguredPublishFactory sdk.TypedStepProvider = configuredPublishFactory{}

type configuredPublishFactory struct{}

var publishConfigFactory = sdk.NewTypedStepFactory("step.eventbus.publish", &eventbusv1.PublishConfig{}, &eventbusv1.PublishInput{}, publishConfigured)

func (configuredPublishFactory) TypedStepTypes() []string {
	return publishConfigFactory.TypedStepTypes()
}
func (configuredPublishFactory) CreateTypedStep(typeName, name string, config *anypb.Any) (sdk.StepInstance, error) {
	if config == nil || config.MessageIs(&emptypb.Empty{}) {
		return PublishFactory.CreateTypedStep(typeName, name, config)
	}
	return publishConfigFactory.CreateTypedStep(typeName, name, config)
}

// ConsumeFactory is the TypedStepProvider for step.eventbus.consume.
var ConsumeFactory = sdk.NewTypedStepFactory(
	"step.eventbus.consume",
	&emptypb.Empty{},
	&eventbusv1.ConsumeRequest{},
	ConsumeHandler,
)

// AckFactory is the TypedStepProvider for step.eventbus.ack.
var AckFactory = sdk.NewTypedStepFactory(
	"step.eventbus.ack",
	&emptypb.Empty{},
	&eventbusv1.AckRequest{},
	AckHandler,
)

// All returns all step TypedStepProvider factories exported by this package.
// Register each with the plugin's sdk.Server via WithTypedStepProvider.
func All() []sdk.TypedStepProvider {
	return []sdk.TypedStepProvider{
		ConfiguredPublishFactory,
		ConsumeFactory,
		AckFactory,
	}
}
