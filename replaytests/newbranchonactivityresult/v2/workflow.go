package newbranchonactivityresult

import (
	"context"
	"time"

	"go.temporal.io/sdk/workflow"
)

func GetPaymentStatus(ctx context.Context) (string, error) {
	return "approved", nil
}

func NotifyReviewer(ctx context.Context) error {
	return nil
}

func SampleWorkflow(ctx workflow.Context) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		ScheduleToCloseTimeout: time.Minute,
	})
	var status string
	if err := workflow.ExecuteActivity(ctx, GetPaymentStatus).Get(ctx, &status); err != nil {
		return err
	}
	if status == "requires_review" {
		if err := workflow.ExecuteActivity(ctx, NotifyReviewer).Get(ctx, nil); err != nil {
			return err
		}
	}
	return nil
}
