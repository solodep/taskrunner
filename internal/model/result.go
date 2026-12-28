// Package model задает формат результата, общий для вычисления, хранения и API.
package model

type Result struct {
	Count        int64 `json:"count"`
	TotalKopecks int64 `json:"total_kopecks"`
}
