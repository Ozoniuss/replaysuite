package loopiterationschanged

import (
	"context"
	"time"

	"go.temporal.io/sdk/workflow"
)

func SendReminder(ctx context.Context) error {
	return nil
}

func SampleWorkflow(ctx workflow.Context) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToCloseTimeout: time.Minute,
	})
	for range 2 {
		if err := workflow.ExecuteActivity(ctx, SendReminder).Get(ctx, nil); err != nil {
			return err
		}
	}
	return nil
}
