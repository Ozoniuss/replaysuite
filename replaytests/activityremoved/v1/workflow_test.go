package activityremoved

import (
	"testing"

	"github.com/Ozoniuss/replaysuite"
)

var suite replaysuite.WorkflowTestSuite

func TestSampleWorkflow(t *testing.T) {
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivity(ChargeCard)
	env.RegisterActivity(SendReceipt)

	env.ExecuteWorkflow(SampleWorkflow)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}
