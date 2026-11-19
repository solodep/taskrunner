package orders

import (
	"context"
	"strings"
	"testing"
)

func TestDemoDataset(t *testing.T) {
	got, err := Compute(context.Background(), "orders-v1")
	if err != nil || got != (Result{Count: 3, TotalKopecks: 12500}) {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

func TestInvalidAmount(t *testing.T) {
	_, err := summarize(context.Background(), strings.NewReader("order_id,amount_kopecks\n1,-3\n"))
	if err == nil {
		t.Fatal("accepted negative amount")
	}
}
