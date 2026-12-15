package event

import "context"

// StatusCounts is a read-only aggregate; received counts only the received state.
func (r *Repository) StatusCounts(ctx context.Context) (map[string]int64, error) {
	counts := map[string]int64{StatusReceived: 0, StatusQueued: 0, StatusProcessing: 0, StatusRetryScheduled: 0, StatusProcessed: 0, StatusDeadLetter: 0}
	rows, err := r.DB.QueryContext(ctx, "SELECT status, COUNT(*) FROM webhook_events GROUP BY status")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, err
		}
		counts[status] = count
	}
	return counts, rows.Err()
}
