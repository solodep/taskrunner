package worker

import (
	"context"
	"testing"

	"taskrunner/internal/orders"
)

func TestRunRejectsInvalidLease(t *testing.T) {
	noop := func(context.Context, string) (orders.Result, error) { return orders.Result{}, nil }
	if err := Run(context.Background(), true, 0, noop); err == nil {
		t.Fatal("zero lease accepted")
	}
}
