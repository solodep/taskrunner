package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		log.Fatal("set TEST_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		closeCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		_ = db.Close(closeCtx)
	}()
	var prevDB, prevStart, prevEnd time.Time
	jumps := 0
	start := time.Now()
	for i := 0; i < 450; i++ {
		var dbTime time.Time
		begin := time.Now()
		if err := db.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&dbTime); err != nil {
			log.Fatal(err)
		}
		end := time.Now()
		if i > 0 {
			d := dbTime.Sub(prevDB)
			lo := begin.Sub(prevEnd)
			hi := end.Sub(prevStart)
			if d > hi+100*time.Millisecond || d < lo-100*time.Millisecond {
				fmt.Printf("sample=%d db=%s db_delta=%v elapsed_bounds=[%v,%v]\n", i, dbTime.UTC().Format(time.RFC3339Nano), d, lo, hi)
				jumps++
			}
		}
		prevDB, prevStart, prevEnd = dbTime, begin, end
		time.Sleep(120 * time.Millisecond)
	}
	fmt.Printf("samples=450 elapsed=%v jumps=%d\n", time.Since(start), jumps)
}
