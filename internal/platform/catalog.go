package platform

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"orunara.local/server/config"
)

var Intervals = map[string]int64{"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1D": 86400, "1W": 604800}
var policy = config.Load()

type Scenario struct {
	ID         string `json:"id"`
	Episode    string `json:"episode"`
	Style      string `json:"style"`
	Interval   string `json:"interval"`
	Volatility string `json:"volatility"`
	Regime     string `json:"regime"`
	Origin     string `json:"origin"`
	Anchor     int64  `json:"anchor"`
	End        int64  `json:"end"`
	Price      int64  `json:"priceE8,string"`
	History    int64  `json:"historyStart"`
	Instrument string `json:"-"`
}

const selection = `SELECT s.id,s.episode,s.style,s.initial_interval,s.volatility,s.regime,i.origin,s.anchor,s.end,s.anchor_price,s.history_start,s.instrument FROM scenarios s JOIN instruments i ON i.id=s.instrument WHERE s.state='ready'`

type scanner interface{ Scan(...any) error }

func scanScenario(r scanner) (Scenario, error) {
	var s Scenario
	e := r.Scan(&s.ID, &s.Episode, &s.Style, &s.Interval, &s.Volatility, &s.Regime, &s.Origin, &s.Anchor, &s.End, &s.Price, &s.History, &s.Instrument)
	return s, e
}
func stable(s string) string        { return digest([]byte(s))[:24] }
func overlap(a, b, c, d int64) bool { return 2*(min(b, d)-max(a, c)) >= min(b-a, d-c) }
func (p *Platform) publish(id, style, vol, regime string, anchor, price, history int64) error {
	end := anchor + policy.Styles[style].ExecutionHours*3600
	ss, e := p.segments(id, 60, anchor-policy.FineLookbackDays*86400, end)
	if e != nil {
		return e
	}
	cursor := anchor - policy.FineLookbackDays*86400
	for _, s := range ss {
		if s.start > cursor {
			break
		}
		cursor = max(cursor, s.end)
	}
	if cursor < end {
		return errors.New("pending continuous minute coverage")
	}
	ss, e = p.segments(id, 900, history, anchor)
	if e != nil {
		return e
	}
	cursor = history
	for _, s := range ss {
		if s.start > cursor {
			break
		}
		cursor = max(cursor, s.end)
	}
	if cursor < anchor {
		return errors.New("pending chart context")
	}
	tx, e := p.DB.Begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	sid := stable(fmt.Sprintf("%s/spot/%d", id, anchor))
	ep := ""
	r, e := tx.Query("SELECT id,start,end FROM episodes WHERE instrument=? AND start<? AND end>? ORDER BY ABS(start-?),id", id, end, anchor, anchor)
	if e != nil {
		return e
	}
	for r.Next() {
		var k string
		var a, b int64
		if e = r.Scan(&k, &a, &b); e != nil {
			r.Close()
			return e
		}
		if overlap(anchor, end, a, b) {
			ep = k
			break
		}
	}
	r.Close()
	if ep == "" {
		ep = stable("episode/" + sid)
		if _, e = tx.Exec("INSERT INTO episodes VALUES(?,?,?,?)", ep, id, anchor, end); e != nil {
			return e
		}
	}
	_, e = tx.Exec(`INSERT INTO scenarios VALUES(?,?,?,?,?,?,?,?,?,?,?,'ready','verified context and execution',?,?) ON CONFLICT(id) DO UPDATE SET episode=COALESCE(scenarios.episode,excluded.episode),state='ready',reason=excluded.reason,anchor_price=excluded.anchor_price,volatility=excluded.volatility,regime=excluded.regime,history_start=excluded.history_start`, sid, id, ep, style, anchor, end, policy.Styles[style].InitialInterval, vol, regime, policy.Seed, policy.Revision, price, history)
	if e != nil {
		return e
	}
	return tx.Commit()
}
func bucket(t, d int64) int64 {
	if d == 604800 {
		return (t+259200)/d*d - 259200
	}
	return t / d * d
}
func merge(out *[]Bar, b Bar, d int64) {
	b.T = bucket(b.T, d)
	a := *out
	if len(a) == 0 || a[len(a)-1].T != b.T {
		*out = append(a, b)
		return
	}
	last := &a[len(a)-1]
	last.H = max(last.H, b.H)
	last.L = min(last.L, b.L)
	last.C = b.C
	last.V += b.V
	last.Quote += b.Quote
	last.Trades += b.Trades
}
func (p *Platform) history(ctx context.Context, s Scenario, d, cursor, before int64, n int) ([]Bar, error) {
	end := min(cursor, before)
	first := s.History
	if d < 900 {
		var start sql.NullInt64
		e := p.DB.QueryRow("SELECT min(start) FROM data_segments WHERE instrument=? AND interval=60 AND state='verified'", s.Instrument).Scan(&start)
		if e != nil {
			return nil, e
		}
		first = max(first, start.Int64)
	}
	start := max(first, bucket(end-1, d)-int64(n-1)*d)
	out := []Bar{}
	if start >= end {
		return out, nil
	}
	add := func(b Bar) { merge(&out, b, d) }
	coarseEnd := min(end, s.Anchor) / 900 * 900
	if d >= 900 && coarseEnd > start {
		if e := p.rangeBars(ctx, s.Instrument, 900, start, coarseEnd, add); e != nil {
			return nil, e
		}
		start = coarseEnd
	}
	if end > start {
		if e := p.rangeBars(ctx, s.Instrument, 60, start, end, add); e != nil {
			return nil, e
		}
	}
	return out, nil
}
func fixtureMinute(t int64) Bar {
	i := float64(t / 60)
	price := func(i float64) int64 {
		return int64((122 + 6*math.Sin(i/831) + 2*math.Sin(i/109) + 0.8*math.Sin(i/13) + 0.15*math.Sin(i*1.73)) * scale)
	}
	o, c := price(i-1), price(i)
	v := int64(10+int64(i)%19) * scale
	return Bar{t, o, max(o, c) + int64((0.07+0.06*math.Sin(i))*scale), min(o, c) - int64((0.08+0.06*math.Cos(i))*scale), c, v, v / scale * c, 12}
}
func (p *Platform) Fixture(ctx context.Context) error {
	id := "synthetic/SLATE"
	_, e := p.DB.Exec("INSERT OR IGNORE INTO instruments(id,provider,symbol,origin,eligible) VALUES(?,'synthetic','SLATE','synthetic',1)", id)
	if e != nil {
		return e
	}
	first := time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)
	fine := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2023, 4, 1, 0, 0, 0, 0, time.UTC)
	for date := first; date.Before(end); date = date.AddDate(0, 1, 0) {
		next := date.AddDate(0, 1, 0)
		period := date.Format("2006-01")
		var count int
		expected := 1
		if !date.Before(fine) {
			expected = 2
		}
		if e = p.DB.QueryRow("SELECT count(*) FROM data_segments WHERE instrument=? AND period=? AND state='verified'", id, period).Scan(&count); e != nil {
			return e
		}
		if count == expected {
			continue
		}
		var minutes, coarse []Bar
		for t := date.Unix(); t < next.Unix(); t += 60 {
			b := fixtureMinute(t)
			merge(&coarse, b, 900)
			if expected == 2 {
				minutes = append(minutes, b)
			}
		}
		if e = p.install(ctx, id, period, "synthetic-v1", 900, coarse); e != nil {
			return e
		}
		if expected == 2 {
			if e = p.install(ctx, id, period, "synthetic-v1", 60, minutes); e != nil {
				return e
			}
		}
	}
	for i, style := range []string{"scalp", "intraday", "swing", "scalp", "intraday", "scalp"} {
		anchor := time.Date(2023, 1, 13+i*9, 10, 15, 0, 0, time.UTC).Unix()
		if e = p.publish(id, style, []string{"low", "high"}[i%2], []string{"range", "trend"}[(i/2)%2], anchor, fixtureMinute(anchor-60).C, first.Unix()); e != nil {
			return e
		}
	}
	return nil
}
func (p *Platform) extension(s Scenario) (int64, bool, error) {
	ss, e := p.segments(s.Instrument, 60, s.Anchor, 1<<50)
	if e != nil {
		return 0, false, e
	}
	end := s.Anchor
	for _, seg := range ss {
		if seg.start > end {
			break
		}
		end = max(end, seg.end)
	}
	return end, s.Origin == "synthetic", nil
}
