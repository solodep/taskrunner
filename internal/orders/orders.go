package orders

import (
	"context"
	"embed"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

//go:embed orders-v1.csv
var datasets embed.FS

type Result struct {
	Count        int64 `json:"count"`
	TotalKopecks int64 `json:"total_kopecks"`
}

func Compute(ctx context.Context, dataset string) (Result, error) {
	if dataset != "orders-v1" {
		return Result{}, fmt.Errorf("unknown dataset %q", dataset)
	}
	file, err := datasets.Open("orders-v1.csv")
	if err != nil {
		return Result{}, err
	}
	defer file.Close()
	return summarize(ctx, file)
}

func summarize(ctx context.Context, input io.Reader) (Result, error) {
	reader := csv.NewReader(input)
	header, err := reader.Read()
	if err != nil {
		return Result{}, fmt.Errorf("CSV header: %w", err)
	}
	if len(header) != 2 || header[0] != "order_id" || header[1] != "amount_kopecks" {
		return Result{}, errors.New("bad CSV columns")
	}
	var result Result
	for {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		row, err := reader.Read()
		if err == io.EOF {
			return result, nil
		}
		if err != nil {
			return Result{}, err
		}
		amount, err := strconv.ParseInt(row[1], 10, 64)
		if !utf8.ValidString(row[0]) || strings.TrimSpace(row[0]) == "" || err != nil || amount < 0 || result.TotalKopecks > math.MaxInt64-amount {
			return Result{}, fmt.Errorf("bad row %d", result.Count+1)
		}
		result.Count++
		result.TotalKopecks += amount
	}
}
