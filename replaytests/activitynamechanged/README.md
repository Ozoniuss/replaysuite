# Activity name changed

The workflow keeps the same logic, but the activity it executes is renamed from
`ChargeCard` to `ChargeCustomer`.

Activities registered without an explicit name use the function name as their
activity type. The history recorded by v1 contains an `ActivityTaskScheduled`
event for `ChargeCard`, while v2 schedules `ChargeCustomer` at the same point.
Replaying the v1 history against v2 fails with a nondeterminism error.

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
