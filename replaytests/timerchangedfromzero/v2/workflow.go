package timerchangedfromzero

import (
	"time"

	"go.temporal.io/sdk/workflow"
)

// avoid showing up on diff
var _ = time.Second

func SampleWorkflow(ctx workflow.Context) error {
	return workflow.NewTimer(ctx, time.Second).Get(ctx, nil)
}
