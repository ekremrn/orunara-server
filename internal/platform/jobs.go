package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

func (p *Platform) Run(ctx context.Context, name string, sample bool) (Report, error) {
	var report Report
	var disk syscall.Statfs_t
	if syscall.Statfs(p.Root, &disk) == nil {
		report.FreeBytes = int64(disk.Bavail) * disk.Bsize
	}
	f, e := os.OpenFile(filepath.Join(p.Root, "job.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return report, e
	}
	defer f.Close()
	if e = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		return report, errors.New("another data job is running")
	}
	if _, e = p.DB.Exec("UPDATE job_runs SET result='interrupted',finished=CURRENT_TIMESTAMP WHERE result='running'"); e != nil {
		return report, e
	}
	result, e := p.DB.Exec("INSERT INTO job_runs(name,result) VALUES(?,'running')", name)
	if e != nil {
		return report, e
	}
	id, _ := result.LastInsertId()
	report.Sample = sample
	report.checkpoint = func(s string) {
		report.Checkpoint = s
		b, _ := json.Marshal(report)
		if _, err := p.DB.Exec("UPDATE job_runs SET details=? WHERE id=?", string(b), id); err != nil {
			slog.Error("checkpoint", "id", id, "error", err)
		}
	}
	report.checkpoint("starting")
	start := time.Now()
	v := Binance()
	switch name {
	case "data spot":
		e = p.spotImport(ctx, sample, &report)
	case "fixture remove":
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			return report, err
		}
		defer tx.Rollback()
		for _, table := range []string{"scenarios", "episodes", "data_segments", "data_quality_issues"} {
			_, e = tx.Exec("DELETE FROM " + table + " WHERE instrument IN (SELECT id FROM instruments WHERE origin='synthetic')")
			if e != nil {
				break
			}
		}
		if e == nil {
			_, e = tx.Exec("DELETE FROM sync_cursors WHERE source IN (SELECT id FROM instruments WHERE origin='synthetic')")
		}
		if e == nil {
			_, e = tx.Exec("DELETE FROM instruments WHERE origin='synthetic'")
		}
		if e == nil {
			e = tx.Commit()
		} else {
			tx.Rollback()
		}
	case "fixture":
		e = p.Fixture(ctx)
		if e == nil {
			e = p.Verify(ctx, true, &report)
		}
	case "data discover":
		e = p.Discover(ctx, v, &report)
	case "data bootstrap", "data sync":
		e = p.Discover(ctx, v, &report)
		if e == nil {
			e = p.Sync(ctx, v, sample, name == "data sync", &report)
		}
		if e == nil {
			e = p.Build(ctx, v, sample, &report)
		}
	case "data repair":
		e = p.Sync(ctx, v, sample, true, &report)
		if e == nil {
			e = p.Build(ctx, v, sample, &report)
		}
	case "data validate":
		e = p.Verify(ctx, false, &report)
		if e == nil {
			e = p.reconcile(ctx, &report)
		}
	case "scenarios build":
		e = p.Build(ctx, v, sample, &report)
	case "scenarios verify":
		e = p.Verify(ctx, true, &report)
	default:
		e = errors.New("unknown job")
	}
	if e != nil {
		report.failure(e)
	}
	state := "ok"
	if report.Failures > 0 {
		state = "incomplete"
		e = fmt.Errorf("%d failures, inspect jobs status", report.Failures)
	}
	if state == "ok" && report.Checkpoint == "starting" {
		report.Checkpoint = "complete"
	}
	b, _ := json.Marshal(report)
	_, err := p.DB.Exec("UPDATE job_runs SET finished=CURRENT_TIMESTAMP,result=?,details=? WHERE id=?", state, string(b), id)
	if err != nil {
		return report, err
	}
	slog.Info("job", "id", id, "name", name, "elapsed_ms", time.Since(start).Milliseconds(), "result", state, "error_code", e)
	return report, e
}
func (p *Platform) Status(jobs bool) ([]map[string]any, error) {
	q := `SELECT i.id,i.origin,i.eligible,i.first_period,i.last_period,COUNT(s.period) AS planned,SUM(CASE WHEN s.state='verified' THEN 1 ELSE 0 END) AS verified,COALESCE(SUM(s.bytes),0) AS bytes,COALESCE((SELECT MAX(checkpoint) FROM sync_cursors c WHERE c.source=i.id),0) AS checkpoint FROM instruments i LEFT JOIN data_segments s ON s.instrument=i.id GROUP BY i.id ORDER BY i.id`
	if jobs {
		q = "SELECT * FROM job_runs ORDER BY id DESC LIMIT 20"
	}
	rows, e := p.DB.Query(q)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	names, _ := rows.Columns()
	out := []map[string]any{}
	for rows.Next() {
		v := make([]any, len(names))
		args := make([]any, len(v))
		for i := range v {
			args[i] = &v[i]
		}
		if e = rows.Scan(args...); e != nil {
			return nil, e
		}
		m := map[string]any{}
		for i, k := range names {
			m[k] = v[i]
			if k == "details" {
				var details Report
				if raw, ok := v[i].(string); ok && json.Unmarshal([]byte(raw), &details) == nil {
					m[k] = details
				}
			}
		}
		out = append(out, m)
	}
	return out, rows.Err()
}
