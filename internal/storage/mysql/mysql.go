package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func Open(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(10)
	// Let MySQL's wait_timeout govern actively used connections. A short global
	// lifetime can expire the long-running Dispatcher pool in sync and leave it
	// repeatedly receiving bad connections. Idle connections are still recycled.
	db.SetConnMaxIdleTime(5 * time.Minute)

	// A MySQL container can report that its temporary initialization server is
	// accepting connections before the final server has completed startup. Keep
	// the application startup resilient to that short window instead of making
	// every process exit and rely on Compose restarts.
	connectCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	var lastErr error
	for {
		pingCtx, pingCancel := context.WithTimeout(connectCtx, 2*time.Second)
		lastErr = db.PingContext(pingCtx)
		pingCancel()
		if lastErr == nil {
			return db, nil
		}

		select {
		case <-connectCtx.Done():
			db.Close()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("mysql startup connection timed out: %w", lastErr)
		case <-time.After(time.Second):
		}
	}
}
