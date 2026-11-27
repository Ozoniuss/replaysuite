# Activity added

Adding an activity call to a workflow can lead to NDEs. In this example, the
workflow also executes `SendReceipt` after `ChargeCard`.

```diff
--- v1/workflow.go
+++ v2/workflow.go
@@ -1,26 +1,29 @@
 package activityadded
 
 import (
 	"context"
 	"time"
 
 	"go.temporal.io/sdk/workflow"
 )
 
 func ChargeCard(ctx context.Context) error {
 	return nil
 }
 
 func SendReceipt(ctx context.Context) error {
 	return nil
 }
 
 func SampleWorkflow(ctx workflow.Context) error {
 	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
 		ScheduleToCloseTimeout: time.Minute,
 	})
 	if err := workflow.ExecuteActivity(ctx, ChargeCard).Get(ctx, nil); err != nil {
 		return err
 	}
+	if err := workflow.ExecuteActivity(ctx, SendReceipt).Get(ctx, nil); err != nil {
+		return err
+	}
 	return nil
 }
```
