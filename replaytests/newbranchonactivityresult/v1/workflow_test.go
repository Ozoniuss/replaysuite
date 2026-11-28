package newbranchonactivityresult

import (
	"testing"

	"github.com/Ozoniuss/replaysuite"
	"github.com/stretchr/testify/mock"
)

var suite replaysuite.WorkflowTestSuite

func TestSampleWorkflow_RequiresReview(t *testing.T) {
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivity(NotifyReviewer)

	// simulate the case where workflow returns a result that causes branching
	// in the new code
	env.OnActivity(GetPaymentStatus, mock.Anything).Return("requires_review", nil)

	env.ExecuteWorkflow(SampleWorkflow)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
}
