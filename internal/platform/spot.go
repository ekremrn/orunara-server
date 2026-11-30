package platform

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

type spotClient struct{ transport *Vision }

func (s spotClient) page(ctx context.Context, symbol, interval string, start, end int64, limit int) ([][]json.RawMessage, []byte, error) {
	q := url.Values{"symbol": {symbol}, "interval": {interval}, "startTime": {strconv.FormatInt(start, 10)}, "endTime": {strconv.FormatInt(end, 10)}, "limit": {strconv.Itoa(limit)}}
	raw, err := s.transport.get(ctx, "https://api.binance.com/api/v3/klines?"+q.Encode(), 1<<20)
	if err != nil {
		return nil, nil, err
	}
	var rows [][]json.RawMessage
	err = json.Unmarshal(raw, &rows)
	return rows, raw, err
}
func spotBar(row []json.RawMessage) (Bar, error) {
	var b Bar
	if len(row) != 12 {
		return b, errors.New("unexpected Spot kline columns")
	}
	var ms int64
	if err := json.Unmarshal(row[0], &ms); err != nil || ms%1000 != 0 {
		return b, errors.New("invalid Spot open time")
	}
	b.T = ms / 1000
	for i, dst := range map[int]*int64{1: &b.O, 2: &b.H, 3: &b.L, 4: &b.C, 5: &b.V, 7: &b.Quote} {
		var decimal string
		if err := json.Unmarshal(row[i], &decimal); err != nil {
			return b, err
		}
		n, err := fixed(decimal)
		if err != nil {
			return b, err
		}
		*dst = n
	}
	err := json.Unmarshal(row[8], &b.Trades)
	return b, err
}
func (p *Platform) spotMonth(ctx context.Context, s spotClient, symbol, interval, month string, r *Report) error {
	id := "binance-spot/" + symbol
	step := Intervals[interval]
	var verified bool
	if err := p.DB.QueryRow("SELECT EXISTS(SELECT 1 FROM data_segments WHERE instrument=? AND interval=? AND period=? AND state='verified')", id, step, month).Scan(&verified); err != nil || verified {
		return err
	}
	start, end, err := periodBounds(month)
	if err != nil {
		return err
	}
	if end.After(time.Now().UTC()) {
		return errors.New("requested month is still open")
	}
	rows := make([]Bar, 0, (end.Unix()-start.Unix())/step)
	hash := sha256.New()
	for cursor := start.Unix(); cursor < end.Unix(); {
		page, raw, err := s.page(ctx, symbol, interval, cursor*1000, end.UnixMilli()-1, 1000)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return fmt.Errorf("missing %s %s candles at %d", symbol, interval, cursor)
		}
		hash.Write(raw)
		r.Bytes += int64(len(raw))
		for _, record := range page {
			b, err := spotBar(record)
			if err != nil {
				return err
			}
			if b.T != cursor || b.T >= end.Unix() {
				return fmt.Errorf("incomplete %s %s %s at %d", symbol, interval, month, cursor)
			}
			rows = append(rows, b)
			cursor += step
		}
	}
	if err = p.install(ctx, id, month, fmt.Sprintf("%x", hash.Sum(nil)), step, rows); err != nil {
		return err
	}
	r.Success++
	r.checkpoint(id + " " + interval + " " + month)
	return nil
}

func (p *Platform) spotImport(ctx context.Context, sample bool, r *Report) error {
	client := spotClient{Binance()}
	now := time.Now().UTC()
	end := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	for _, symbol := range policy.Symbols {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := "binance-spot/" + symbol
		page, _, err := client.page(ctx, symbol, "15m", 0, end.UnixMilli()-1, 1)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			r.Excluded++
			continue
		}
		first, err := spotBar(page[0])
		if err != nil {
			return err
		}
		t := time.Unix(first.T, 0).UTC()
		start := time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
		if start.Before(t) {
			start = start.AddDate(0, 1, 0)
		}
		if sample {
			recent := end.AddDate(0, -13, 0)
			if recent.After(start) {
				start = recent
			}
		}
		_, err = p.DB.Exec("INSERT INTO instruments(id,provider,symbol,origin,first_period,last_period) VALUES(?,'binance-spot',?,'real',?,?) ON CONFLICT(id) DO UPDATE SET first_period=MIN(first_period,excluded.first_period),last_period=excluded.last_period", id, symbol, start.Format("2006-01"), end.AddDate(0, -1, 0).Format("2006-01"))
		if err != nil {
			return err
		}
		consecutive := 0
		eligible := false
		for m := start; m.Before(end); m = m.AddDate(0, 1, 0) {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := p.spotMonth(ctx, client, symbol, "15m", m.Format("2006-01"), r); err != nil {
				r.failure(err)
				consecutive = 0
				continue
			}
			consecutive++
			if consecutive >= policy.MinimumCoverageMonths {
				eligible = true
			}
		}
		if !eligible {
			continue
		}
		if _, err = p.DB.Exec("UPDATE instruments SET eligible=1 WHERE id=?", id); err != nil {
			return err
		}
		onlyMonth := ""
		if sample {
			onlyMonth = end.AddDate(0, -2, 0).Format("2006-01")
		}
		if err = p.buildInstrument(ctx, id, onlyMonth, sample, r, func(month string) error { return p.spotMonth(ctx, client, symbol, "1m", month, r) }); err != nil {
			return err
		}
		if sample {
			break
		}
	}
	return nil
}
