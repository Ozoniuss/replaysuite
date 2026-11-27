# Timer changed from zero

Changing a timer's duration from or to `0` can lead to NDEs. In this example,
the timer duration changes from `0` to one second.

Whether this is non-deterministic depends on the SDK language, see
[non-deterministic changes](https://docs.temporal.io/workflow-definition#non-deterministic-change).

```diff
--- v1/workflow.go
+++ v2/workflow.go
@@ -1,14 +1,14 @@
 package timerchangedfromzero
 
 import (
 	"time"
 
 	"go.temporal.io/sdk/workflow"
 )
 
 // avoid showing up on diff
 var _ = time.Second
 
 func SampleWorkflow(ctx workflow.Context) error {
-	return workflow.NewTimer(ctx, 0).Get(ctx, nil)
+	return workflow.NewTimer(ctx, time.Second).Get(ctx, nil)
 }
```
