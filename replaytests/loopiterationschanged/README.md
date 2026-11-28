# Loop iterations changed

Changing the number of iterations of a loop can lead to NDEs. In this example,
the workflow executes `SendReminder` three times instead of two.

The loop itself is not what makes this non-deterministic. The extra iteration
executes one more activity, so this is the same as
[adding an activity call](../activityadded/).

```diff
--- v1/workflow.go
+++ v2/workflow.go
@@ -1,24 +1,24 @@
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
-	for range 2 {
+	for range 3 {
 		if err := workflow.ExecuteActivity(ctx, SendReminder).Get(ctx, nil); err != nil {
 			return err
 		}
 	}
 	return nil
 }
```
