package platform

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"orunara.local/server/config"
)

type Period struct {
	Month string
	Bytes int64
}
type Provider interface {
	Discover(context.Context, string) ([]Period, error)
	Checksum(context.Context, string, string, string) (string, error)
	Archive(context.Context, string, string, string, string) ([]Bar, int64, error)
}
type Vision struct {
	Client        *http.Client
	Listing, Base string
}

func Binance() *Vision {
	return &Vision{&http.Client{Timeout: 35 * time.Second}, "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision", "https://data.binance.vision"}
}
func (v *Vision) get(ctx context.Context, u string, limit int64) ([]byte, error) {
	var last error
	var delay time.Duration
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(max(delay, time.Duration(attempt*attempt)*time.Second)):
			}
		}
		req, e := http.NewRequestWithContext(ctx, "GET", u, nil)
		if e != nil {
			return nil, e
		}
		res, e := v.Client.Do(req)
		if e != nil {
			last = e
			continue
		}
		if res.StatusCode != 200 {
			res.Body.Close()
			last = fmt.Errorf("%s: HTTP %d", u, res.StatusCode)
			delay = 0
			if h := res.Header.Get("Retry-After"); h != "" {
				if n, err := strconv.Atoi(h); err == nil {
					delay = time.Duration(n) * time.Second
				} else if d, err := http.ParseTime(h); err == nil {
					delay = time.Until(d)
				}
				if delay > 30*time.Second {
					return nil, fmt.Errorf("%w, retry after %s", last, h)
				}
			}
			if res.StatusCode != 429 && res.StatusCode < 500 {
				return nil, last
			}
			continue
		}
		data, e := io.ReadAll(io.LimitReader(res.Body, limit+1))
		res.Body.Close()
		if e != nil {
			last = e
			continue
		}
		if int64(len(data)) > limit {
			return nil, errors.New("upstream response exceeded size limit")
		}
		return data, nil
	}
	return nil, last
}
func (v *Vision) Discover(ctx context.Context, symbol string) ([]Period, error) {
	monthly, e := v.list(ctx, symbol, "monthly", "")
	if e != nil {
		return nil, e
	}
	after := ""
	if len(monthly) > 0 {
		d, _ := time.Parse("2006-01", monthly[len(monthly)-1].Month)
		after = d.AddDate(0, 1, -1).Format("2006-01-02")
	}
	daily, e := v.list(ctx, symbol, "daily", after)
	if e != nil {
		return nil, e
	}
	return append(monthly, daily...), nil
}
func periodBounds(period string) (time.Time, time.Time, error) {
	layout := "2006-01"
	if len(period) == 10 {
		layout = "2006-01-02"
	}
	d, e := time.Parse(layout, period)
	if len(period) == 10 {
		return d, d.AddDate(0, 0, 1), e
	}
	return d, d.AddDate(0, 1, 0), e
}
func (v *Vision) list(ctx context.Context, symbol, kind, after string) ([]Period, error) {
	prefix := "data/spot/" + kind + "/klines/" + symbol + "/15m/"
	q := url.Values{"prefix": {prefix}, "list-type": {"2"}}
	if after != "" {
		q.Set("start-after", prefix+symbol+"-15m-"+after+".zip.CHECKSUM")
	}
	var out []Period
	for {
		b, e := v.get(ctx, v.Listing+"?"+q.Encode(), 2<<20)
		if e != nil {
			return nil, e
		}
		var page struct {
			Truncated bool   `xml:"IsTruncated"`
			Next      string `xml:"NextContinuationToken"`
			Contents  []struct {
				Key  string
				Size int64
			}
		}
		if e = xml.Unmarshal(b, &page); e != nil {
			return nil, e
		}
		for _, it := range page.Contents {
			if !strings.HasSuffix(it.Key, ".zip") {
				continue
			}
			m := strings.TrimSuffix(strings.TrimPrefix(path.Base(it.Key), symbol+"-15m-"), ".zip")
			if _, _, e = periodBounds(m); e != nil {
				return nil, e
			}
			out = append(out, Period{m, it.Size})
		}
		if !page.Truncated {
			break
		}
		if page.Next == "" || page.Next == q.Get("continuation-token") {
			return nil, errors.New("invalid list continuation")
		}
		q.Set("continuation-token", page.Next)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Month < out[j].Month })
	return out, nil
}
func (v *Vision) url(symbol, interval, month string) string {
	kind := "monthly"
	if len(month) == 10 {
		kind = "daily"
	}
	return fmt.Sprintf("%s/data/spot/%s/klines/%s/%s/%s-%s-%s.zip", v.Base, kind, symbol, interval, symbol, interval, month)
}
func (v *Vision) Checksum(ctx context.Context, symbol, interval, month string) (string, error) {
	b, e := v.get(ctx, v.url(symbol, interval, month)+".CHECKSUM", 1024)
	if e != nil {
		return "", e
	}
	f := strings.Fields(string(b))
	if len(f) < 1 || len(f[0]) != 64 {
		return "", errors.New("malformed published SHA-256")
	}
	return strings.ToLower(f[0]), nil
}
func fixed(s string) (int64, error) {
	a, b, _ := strings.Cut(s, ".")
	if a == "" || strings.HasPrefix(a, "-") || len(b) > 8 && strings.Trim(b[8:], "0") != "" {
		return 0, errors.New("invalid fixed-scale decimal")
	}
	if len(b) > 8 {
		b = b[:8]
	}
	return strconv.ParseInt(a+b+strings.Repeat("0", 8-len(b)), 10, 64)
}
func parseArchive(data []byte, checksum string, step int64) ([]Bar, error) {
	if digest(data) != checksum {
		return nil, errors.New("source SHA-256 mismatch")
	}
	z, e := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if e != nil {
		return nil, e
	}
	if len(z.File) != 1 || z.File[0].UncompressedSize64 > 64<<20 {
		return nil, errors.New("unexpected ZIP members or size")
	}
	f, e := z.File[0].Open()
	if e != nil {
		return nil, e
	}
	defer f.Close()
	rd := csv.NewReader(io.LimitReader(f, 64<<20))
	rd.FieldsPerRecord = 12
	rd.ReuseRecord = true
	var out []Bar
	for {
		rec, e := rd.Read()
		if e == io.EOF {
			break
		}
		if e != nil {
			return nil, e
		}
		ts, e := strconv.ParseInt(rec[0], 10, 64)
		if e != nil {
			return nil, e
		}
		unit := int64(1000)
		if ts >= 1e15 {
			unit = 1000000
		}
		if ts%unit != 0 {
			return nil, errors.New("subsecond open")
		}
		b := Bar{T: ts / unit}
		for i, dst := range []*int64{&b.O, &b.H, &b.L, &b.C, &b.V, nil, &b.Quote} {
			if dst != nil {
				*dst, e = fixed(rec[i+1])
				if e != nil {
					return nil, e
				}
			}
		}
		b.Trades, e = strconv.ParseInt(rec[8], 10, 64)
		if e != nil {
			return nil, e
		}
		out = append(out, b)
		if len(out) > 44640 {
			return nil, errors.New("oversized monthly partition")
		}
	}
	return out, validate(out, step)
}

type invalidSource struct{ error }

func (v *Vision) Archive(ctx context.Context, symbol, interval, month, hash string) ([]Bar, int64, error) {
	b, e := v.get(ctx, v.url(symbol, interval, month), 24<<20)
	if e != nil {
		return nil, 0, e
	}
	rows, e := parseArchive(b, hash, Intervals[interval])
	if e != nil && digest(b) == hash {
		e = invalidSource{e}
	}
	return rows, int64(len(b)), e
}

type Report struct {
	Success, Failures, Excluded, Bytes, FreeBytes, PlannedBytes int64
	Sample                                                      bool
	checkpoint                                                  func(string)
	Checkpoint                                                  string
	Details                                                     []string
}

func (r *Report) failure(e error) {
	r.Failures++
	if len(r.Details) < 60 {
		r.Details = append(r.Details, e.Error())
	}
	slog.Warn("period pending", "error", e)
}
func (p *Platform) Discover(ctx context.Context, v Provider, r *Report) error {
	var fs syscall.Statfs_t
	if e := syscall.Statfs(p.Root, &fs); e == nil {
		r.FreeBytes = int64(fs.Bavail) * fs.Bsize
	}
	for _, symbol := range config.Load().Symbols {
		id := "binance-vision/" + symbol
		ls, e := v.Discover(ctx, symbol)
		if e != nil {
			r.failure(fmt.Errorf("%s: %w", symbol, e))
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		if len(ls) == 0 {
			r.Excluded++
			continue
		}
		tx, e := p.DB.BeginTx(ctx, nil)
		if e != nil {
			return e
		}
		_, e = tx.Exec(`INSERT INTO instruments(id,provider,symbol,origin,first_period,last_period) VALUES(?,'binance-vision',?,'real',?,?) ON CONFLICT(id) DO UPDATE SET first_period=excluded.first_period,last_period=excluded.last_period`, id, symbol, ls[0].Month, ls[len(ls)-1].Month)
		var estimate int64
		months := 0
		lastMonth := ""
		for _, per := range ls {
			if e != nil {
				break
			}
			d, next, _ := periodBounds(per.Month)
			if len(per.Month) == 7 {
				months++
				lastMonth = per.Month
			}
			_, e = tx.Exec("INSERT OR IGNORE INTO data_segments(instrument,interval,period,start,end,bytes) VALUES(?,900,?,?,?,?)", id, per.Month, d.Unix(), next.Unix(), per.Bytes)
			estimate += per.Bytes
		}
		if e != nil {
			tx.Rollback()
			return e
		}
		if e = tx.Commit(); e != nil {
			return e
		}
		r.Success++
		first, _, _ := periodBounds(ls[0].Month)
		last, _, _ := periodBounds(lastMonth)
		holes := 0
		if months > 0 {
			holes = (last.Year()-first.Year())*12 + int(last.Month()-first.Month()) + 1 - months
		}
		r.Details = append(r.Details, fmt.Sprintf("%s %s..%s: %d months, %d monthly holes, %d additional daily archives, %d download bytes", symbol, ls[0].Month, ls[len(ls)-1].Month, months, holes, len(ls)-months, estimate))
		r.PlannedBytes += estimate
		if r.checkpoint != nil {
			r.checkpoint(symbol + " discovery")
		}
	}
	return nil
}
func (p *Platform) hydrate(ctx context.Context, v Provider, id, interval, month string, recheck bool, r *Report) error {
	symbol := strings.TrimPrefix(id, "binance-vision/")
	var old, state string
	p.DB.QueryRow("SELECT source_sha,state FROM data_segments WHERE instrument=? AND interval=? AND period=?", id, Intervals[interval], month).Scan(&old, &state)
	if state == "verified" && !recheck {
		return nil
	}
	hash, e := v.Checksum(ctx, symbol, interval, month)
	if e == nil && state == "rejected" && hash == old {
		r.Excluded++
		return fmt.Errorf("%s %s %s rejected until upstream correction", id, interval, month)
	}
	if e == nil && state == "verified" && hash == old {
		return nil
	}
	d, next, _ := periodBounds(month)
	end := next.Unix()
	if e == nil {
		var rows []Bar
		var size int64
		rows, size, e = v.Archive(ctx, symbol, interval, month, hash)
		r.Bytes += size
		if e == nil && (rows[0].T != d.Unix() || rows[len(rows)-1].T+Intervals[interval] != end) {
			e = invalidSource{errors.New("incomplete archive period")}
		}
		if e == nil {
			e = p.install(ctx, id, month, hash, Intervals[interval], rows)
		}
	}
	if e != nil {
		tx, err := p.DB.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		changed := old != "" && hash != "" && hash != old
		_, err = tx.Exec(`INSERT INTO data_segments(instrument,interval,period,start,end,last_error,attempts) VALUES(?,?,?,?,?,?,1) ON CONFLICT(instrument,interval,period) DO UPDATE SET attempts=attempts+1,last_error=excluded.last_error,state=CASE WHEN ? THEN 'pending' ELSE state END`, id, Intervals[interval], month, d.Unix(), end, e.Error(), changed)
		if err != nil {
			return err
		}
		if changed {
			if _, err = tx.Exec("UPDATE scenarios SET state='pending',reason='corrected archive awaiting repair' WHERE instrument=? AND history_start<? AND end>?", id, end, d.Unix()); err != nil {
				return err
			}
		}
		repair := "pending"
		var invalid invalidSource
		if errors.As(e, &invalid) {
			repair = "awaiting corrected archive"
			_, err = tx.Exec("UPDATE data_segments SET state='rejected',source_sha=? WHERE instrument=? AND interval=? AND period=?", hash, id, Intervals[interval], month)
			if err != nil {
				return err
			}
		}
		if _, err = tx.Exec("INSERT INTO data_quality_issues(instrument,period,issue,severity,repair) VALUES(?,?,?,'error',?)", id, month, e.Error(), repair); err != nil {
			return err
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		return fmt.Errorf("%s %s %s: %w", symbol, interval, month, e)
	}
	_, e = p.DB.Exec("UPDATE data_quality_issues SET repair='verified' WHERE instrument=? AND period=? AND repair<>'verified'", id, month)
	r.Success++
	if r.checkpoint != nil {
		r.checkpoint(id + " " + interval + " " + month)
	}
	return e
}
func (p *Platform) Sync(ctx context.Context, v Provider, sample, recheck bool, r *Report) error {
	q := "SELECT instrument,period,interval FROM data_segments WHERE instrument LIKE 'binance-vision/%'"
	if sample {
		q += " AND instrument='binance-vision/BTCUSDT' AND period BETWEEN '2024-01' AND '2025-01'"
	}
	rows, e := p.DB.Query(q + " ORDER BY instrument,interval DESC,period")
	if e != nil {
		return e
	}
	type task struct {
		id, month string
		step      int64
	}
	var tasks []task
	for rows.Next() {
		var t task
		if e = rows.Scan(&t.id, &t.month, &t.step); e != nil {
			rows.Close()
			return e
		}
		tasks = append(tasks, t)
	}
	rows.Close()
	for _, t := range tasks {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		iv := "15m"
		if t.step == 60 {
			iv = "1m"
		}
		if len(t.month) == 10 {
			var covered bool
			p.DB.QueryRow("SELECT EXISTS(SELECT 1 FROM data_segments WHERE instrument=? AND interval=? AND period=? AND state='verified')", t.id, t.step, t.month[:7]).Scan(&covered)
			if covered {
				continue
			}
		}
		if e = p.hydrate(ctx, v, t.id, iv, t.month, recheck, r); e != nil {
			r.failure(e)
		}
	}
	return p.checkpoints()
}
func (p *Platform) checkpoints() error {
	for _, symbol := range config.Load().Symbols {
		id := "binance-vision/" + symbol
		for _, step := range []int64{60, 900} {
			ss, e := p.segments(id, step, 0, 1<<50)
			if e != nil {
				return e
			}
			if len(ss) == 0 {
				continue
			}
			start, end := ss[0].start, ss[0].start
			checkpoint := end
			first := true
			eligible := false
			for _, s := range ss {
				if s.start > end {
					first = false
					start = s.start
				}
				end = s.end
				if first {
					checkpoint = end
				}
				if end >= time.Unix(start, 0).UTC().AddDate(0, policy.MinimumCoverageMonths, 0).Unix() {
					eligible = true
				}
			}
			if _, e = p.DB.Exec("INSERT OR REPLACE INTO sync_cursors VALUES(?,?,?)", id, step, checkpoint); e != nil {
				return e
			}
			if step == 900 {
				if _, e = p.DB.Exec("UPDATE instruments SET eligible=? WHERE id=?", eligible, id); e != nil {
					return e
				}
			}
		}
	}
	return nil
}
