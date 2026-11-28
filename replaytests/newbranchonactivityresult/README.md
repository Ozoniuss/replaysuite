# New branch on activity result

Adding a branch on an activity result can lead to NDEs. In this example, the
workflow also executes `NotifyReviewer` when `GetPaymentStatus` returns
`requires_review`.

This can happen when running workflows that got `requires_review` from
`GetPaymentStatus`, but haven't completed, resume execution on a worker with
the new code, which then executes one more activity, the same as
[adding an activity call](../activityadded/).

```diff
--- v1/workflow.go
+++ v2/workflow.go
@@ -1,27 +1,32 @@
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
+	if status == "requires_review" {
+		if err := workflow.ExecuteActivity(ctx, NotifyReviewer).Get(ctx, nil); err != nil {
+			return err
+		}
+	}
 	return nil
 }
```
