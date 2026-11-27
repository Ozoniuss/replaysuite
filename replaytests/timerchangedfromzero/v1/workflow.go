package timerchangedfromzero

import (
	"time"

	"go.temporal.io/sdk/workflow"
)

// avoid showing up on diff
var _ = time.Second

func SampleWorkflow(ctx workflow.Context) error {
	return workflow.NewTimer(ctx, 0).Get(ctx, nil)
}
