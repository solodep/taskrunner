package orders

import (
	"context"
	"strings"
	"testing"
)

func TestCSVBoundaries(t *testing.T) {
	const header = "order_id,amount_kopecks\n"
	for _, tc := range []struct {
		name, rows string
		valid      bool
		want       Result
	}{
		{"empty dataset", "", true, Result{}},
		{"zero amount", "x,0\n", true, Result{Count: 1}},
		{"max amount", "x,9223372036854775807\n", true, Result{Count: 1, TotalKopecks: 9223372036854775807}},
		{"sum overflow", "x,9223372036854775807\ny,1\n", false, Result{}},
		{"out of range", "x,9223372036854775808\n", false, Result{}},
		{"missing column", "x\n", false, Result{}},
		{"extra column", "x,1,2\n", false, Result{}},
		{"blank ID", " \t,1\n", false, Result{}},
		{"bad encoding", "\xff,1\n", false, Result{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, err := summarize(context.Background(), strings.NewReader(header+tc.rows))
			if (err == nil) != tc.valid || v != tc.want {
				t.Errorf("result %+v, err=%v", v, err)
			}
		})
	}
}
