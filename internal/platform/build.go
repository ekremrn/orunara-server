package platform

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"orunara.local/server/config"
)

type candidate struct {
	anchor, price     int64
	rank, vol, regime string
	published         bool
}

func (c candidate) diversity(other candidate) int {
	score := 0
	if c.vol != other.vol {
		score++
	}
	if c.regime != other.regime {
		score++
	}
	a, b := time.Unix(c.anchor, 0).UTC(), time.Unix(other.anchor, 0).UTC()
	weekend := func(t time.Time) bool { return t.Weekday() == time.Saturday || t.Weekday() == time.Sunday }
	if weekend(a) != weekend(b) {
		score++
	}
	if a.Hour()/6 != b.Hour()/6 {
		score++
	}
	return score
}
func rankedPool(list []candidate, quota int) []candidate {
	sort.Slice(list, func(i, j int) bool { return list[i].rank < list[j].rank })
	var chosen, rest []candidate
	for _, c := range list {
		if c.published {
			chosen = append(chosen, c)
		} else {
			rest = append(rest, c)
		}
	}
	for len(chosen) < quota && len(rest) > 0 {
		best, score := 0, -1
		for i, c := range rest {
			n := 0
			for _, old := range chosen {
				n += c.diversity(old)
			}
			if n > score {
				best, score = i, n
			}
		}
		chosen = append(chosen, rest[best])
		rest = append(rest[:best], rest[best+1:]...)
	}
	return chosen
}
func labels(b []Bar, p config.Policy) (string, string, bool) {
	if len(b) < p.LiquidityDays*96 || len(b) < p.AtrBars+1 {
		return "", "", false
	}
	var quote, atr float64
	for _, x := range b[len(b)-p.LiquidityDays*96:] {
		quote += float64(x.Quote) / scale
	}
	window := b[len(b)-p.AtrBars:]
	prior := b[len(b)-p.AtrBars-1].C
	for _, x := range window {
		atr += float64(max(x.H, prior)-min(x.L, prior)) / float64(prior)
		prior = x.C
	}
	vol, regime := "low", "range"
	if atr/float64(len(window)) >= p.HighAtrFraction {
		vol = "high"
	}
	if math.Abs(float64(prior-window[0].O)/float64(window[0].O)) >= p.TrendFraction {
		regime = "trend"
	}
	return vol, regime, quote/float64(p.LiquidityDays) >= p.MinDailyQuote
}
func (p *Platform) Build(ctx context.Context, v Provider, sample bool, r *Report) error {
	for _, sym := range config.Load().Symbols {
		if sample && sym != "BTCUSDT" {
			continue
		}
		id := "binance-vision/" + sym
		month := ""
		if sample {
			month = "2025-01"
		}
		err := p.buildInstrument(ctx, id, month, sample, r, func(period string) error {
			return p.hydrate(ctx, v, id, "1m", period, false, r)
		})
		if err != nil {
			return err
		}
	}
	return p.checkpoints()
}
func (p *Platform) buildInstrument(ctx context.Context, id, onlyMonth string, sample bool, r *Report, minute func(string) error) error {
	pol := config.Load()
	var eligible bool
	if e := p.DB.QueryRow("SELECT eligible FROM instruments WHERE id=?", id).Scan(&eligible); e != nil || !eligible {
		r.Excluded++
		return nil
	}
	ss, e := p.segments(id, 900, 0, 1<<50)
	if e != nil {
		return e
	}
	var contiguous, prev int64
	for _, seg := range ss {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if prev != seg.start {
			contiguous = seg.start
		}
		prev = seg.end
		if seg.end-seg.start <= 86400 {
			continue
		}
		month := time.Unix(seg.start, 0).UTC().Format("2006-01")
		if onlyMonth != "" && month != onlyMonth {
			continue
		}
		for ix, style := range []string{"scalp", "intraday", "swing"} {
			if sample && ix != 0 {
				continue
			}
			var list []candidate
			for day := seg.start; day < seg.end; day += 86400 {
				rank := stable(fmt.Sprintf("%s/%s/%s/%d", pol.Seed, id, style, day))
				a := day + int64((int(rank[0])+int(rank[1]))%32*3+ix)*900
				lookback := pol.Styles[style].ContextDays * 86400
				if a-contiguous < max(lookback, int64(pol.LiquidityDays)*86400) {
					continue
				}
				var past []Bar
				e = p.rangeBars(ctx, id, 900, a-int64(pol.LiquidityDays)*86400-900, a, func(b Bar) { past = append(past, b) })
				if e != nil {
					r.Excluded++
					continue
				}
				vol, reg, ok := labels(past, pol)
				sid := stable(fmt.Sprintf("%s/spot/%d", id, a))
				var existing bool
				p.DB.QueryRow("SELECT EXISTS(SELECT 1 FROM scenarios WHERE id=? AND episode IS NOT NULL)", sid).Scan(&existing)
				if !ok {
					r.Excluded++
					_, e = p.DB.Exec("INSERT INTO scenarios(id,instrument,style,anchor,end,state,reason,revision,seed) VALUES(?,?,?,?,?,'rejected','below trailing liquidity threshold',?,?) ON CONFLICT(id) DO UPDATE SET state='rejected',reason=excluded.reason", sid, id, style, a, a+pol.Styles[style].ExecutionHours*3600, pol.Revision, pol.Seed)
					if e != nil {
						return e
					}
					continue
				}
				_, e = p.DB.Exec(`INSERT INTO scenarios(id,instrument,style,anchor,end,initial_interval,volatility,regime,seed,revision,state,reason,anchor_price,history_start)
 VALUES(?,?,?,?,?,?,?,?,?,?,'candidate',?,?,?) ON CONFLICT(id) DO UPDATE SET state=CASE WHEN scenarios.state='rejected' THEN 'candidate' ELSE scenarios.state END,volatility=excluded.volatility,regime=excluded.regime`,
					sid, id, style, a, a+pol.Styles[style].ExecutionHours*3600, pol.Styles[style].InitialInterval, vol, reg, pol.Seed, pol.Revision, "historical bucket rank "+rank, past[len(past)-1].C, contiguous)
				if e != nil {
					return e
				}
				list = append(list, candidate{a, past[len(past)-1].C, rank, vol, reg, existing})
			}
			quota := pol.PerStylePerMonth
			if sample {
				quota = 1
			}
			for _, c := range rankedPool(list, quota) {
				anchor, vol, reg := c.anchor, c.vol, c.regime
				sid := stable(fmt.Sprintf("%s/spot/%d", id, anchor))
				_, e = p.DB.Exec(`INSERT OR IGNORE INTO scenarios(id,instrument,style,anchor,end,initial_interval,volatility,regime,seed,revision,state,reason,anchor_price,history_start) VALUES(?,?,?,?,?,?,?,?,?,?,'pending','selected by historical bucket rank',?,?) ON CONFLICT(id) DO UPDATE SET state=CASE WHEN scenarios.state='ready' THEN 'ready' ELSE 'pending' END,reason=excluded.reason`, sid, id, style, anchor, anchor+pol.Styles[style].ExecutionHours*3600, pol.Styles[style].InitialInterval, vol, reg, pol.Seed, pol.Revision, c.price, contiguous)
				if e != nil {
					return e
				}
				start := time.Unix(anchor-pol.FineLookbackDays*86400, 0).UTC()
				dt := time.Date(start.Year(), start.Month(), 1, 0, 0, 0, 0, time.UTC)
				ok := true
				for ; dt.Unix() < anchor+pol.Styles[style].ExecutionHours*3600; dt = dt.AddDate(0, 1, 0) {
					if e = minute(dt.Format("2006-01")); e != nil {
						r.failure(e)
						ok = false
						break
					}
				}
				if ok {
					if e = p.publish(id, style, vol, reg, anchor, c.price, contiguous); e != nil {
						r.failure(e)
					} else {
						r.Success++
					}
				}
			}
		}
	}
	return nil

}
func (p *Platform) Verify(ctx context.Context, scenarios bool, r *Report) error {
	if scenarios {
		rs, e := p.DB.Query(selection)
		if e != nil {
			return e
		}
		var list []Scenario
		for rs.Next() {
			s, e := scanScenario(rs)
			if e != nil {
				rs.Close()
				return e
			}
			list = append(list, s)
		}
		rs.Close()
		for _, s := range list {
			if e = p.rangeBars(ctx, s.Instrument, 60, s.Anchor, s.End, func(Bar) {}); e == nil {
				d := Intervals[s.Interval]
				_, e = p.history(ctx, s, d, s.Anchor-150*d, s.Anchor, 150)
			}
			if e != nil {
				r.failure(e)
				if _, err := p.DB.Exec("UPDATE scenarios SET state='pending',reason=? WHERE id=?", e.Error(), s.ID); err != nil {
					return err
				}
			} else {
				r.Success++
			}
		}
		return nil
	}
	rows, e := p.DB.Query("SELECT instrument,interval,period,object_key,stored_sha,start,end FROM data_segments WHERE state='verified'")
	if e != nil {
		return e
	}
	type check struct {
		id, period, key, hash string
		step, start, end      int64
	}
	var checks []check
	for rows.Next() {
		var c check
		if e = rows.Scan(&c.id, &c.step, &c.period, &c.key, &c.hash, &c.start, &c.end); e != nil {
			rows.Close()
			return e
		}
		checks = append(checks, c)
	}
	rows.Close()
	for _, c := range checks {
		p.mu.Lock()
		delete(p.cache, c.hash)
		p.mu.Unlock()
		bars, err := p.object(ctx, c.key, c.hash)
		if err == nil {
			err = validate(bars, c.step)
		}
		if err == nil {
			r.Success++
			continue
		}
		r.failure(err)
		tx, e := p.DB.Begin()
		if e != nil {
			return e
		}
		if _, e = tx.Exec("UPDATE data_segments SET state='pending',last_error=? WHERE object_key=?", err.Error(), c.key); e == nil {
			_, e = tx.Exec("UPDATE scenarios SET state='pending',reason='stored segment failed validation' WHERE instrument=? AND history_start<? AND end>?", c.id, c.end, c.start)
		}
		if e == nil {
			_, e = tx.Exec("INSERT INTO data_quality_issues(instrument,period,issue,severity,repair) VALUES(?,?,?,'error','pending')", c.id, c.period, err.Error())
		}
		if e != nil {
			tx.Rollback()
			return e
		}
		if e = tx.Commit(); e != nil {
			return e
		}
	}
	return nil
}
