# Activity name changed

Changing the name of an activity called by a workflow can lead to NDEs. In this
example, `ChargeCard` is renamed to `ChargeCustomer`.

```diff
--- v1/workflow.go
+++ v2/workflow.go
@@ -1,19 +1,19 @@
 package activitynamechanged
 
 import (
 	"context"
 	"time"
 
 	"go.temporal.io/sdk/workflow"
 )
 
-func ChargeCard(ctx context.Context) error {
+func ChargeCustomer(ctx context.Context) error {
 	return nil
 }
 
 func SampleWorkflow(ctx workflow.Context) error {
 	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
 		ScheduleToCloseTimeout: time.Minute,
 	})
-	return workflow.ExecuteActivity(ctx, ChargeCard).Get(ctx, nil)
+	return workflow.ExecuteActivity(ctx, ChargeCustomer).Get(ctx, nil)
 }
```
