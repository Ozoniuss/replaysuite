# Activity removed

Removing an activity call from a workflow can lead to NDEs. In this example, the
workflow no longer executes `SendReceipt` after `ChargeCard`.

```diff
--- v1/workflow.go
+++ v2/workflow.go
@@ -1,29 +1,26 @@
 package activityremoved
 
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
-	if err := workflow.ExecuteActivity(ctx, SendReceipt).Get(ctx, nil); err != nil {
-		return err
-	}
 	return nil
 }
```
