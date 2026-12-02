package platform

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/minio/minio-go/v7"
	"google.golang.org/protobuf/proto"

	"orunara.local/server/internal/wire"
)

func jsonOut(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}
func problem(w http.ResponseWriter, status int, code string, e error) {
	if rw, ok := w.(*statusWriter); ok {
		rw.code = code
	}
	message := e.Error()
	if code == "catalog" || code == "encoding" {
		slog.Error("API request failed", "code", code, "error", e)
		message = "The data service is temporarily unavailable."
	}
	jsonOut(w, status, map[string]string{"code": code, "message": message})
}
func wirePage(rows []Bar, next int64, ranges []*wire.Range) ([]byte, error) {
	page := &wire.CandlePage{NextCursor: next, Ranges: ranges}
	for _, b := range rows {
		page.Bars = append(page.Bars, &wire.Candle{OpenUtcSeconds: b.T, OpenE8: b.O, HighE8: b.H, LowE8: b.L, CloseE8: b.C, VolumeE8: b.V})
	}
	raw, e := proto.Marshal(page)
	if e != nil {
		return nil, e
	}
	page.Fingerprint = digest(raw)
	return proto.Marshal(page)
}
func num(r *http.Request, key string, def int64) (int64, error) {
	v := r.URL.Query().Get(key)
	if v == "" {
		return def, nil
	}
	return strconv.ParseInt(v, 10, 64)
}
func filteredScenarios(r *http.Request) (string, []any) {
	q := selection
	var args []any
	for _, k := range []string{"style", "volatility", "regime", "origin"} {
		if v := r.URL.Query().Get(k); v != "" {
			q += " AND " + k + "=?"
			args = append(args, v)
		}
	}
	if v := r.URL.Query().Get("market"); v != "" && v != "crypto-spot" {
		q += " AND 0"
	}
	return q, args
}

func manifest(s Scenario, end int64, final bool) map[string]any {
	return map[string]any{"scenario": s, "verifiedEnd": end, "archiveEnd": final, "market": "crypto-spot", "rule": "ohlc-1"}
}

func protoMessage(s Scenario, end int64, final bool) *wire.Manifest {
	return &wire.Manifest{
		Id: s.ID, Episode: s.Episode, Style: s.Style, Interval: s.Interval,
		Volatility: s.Volatility, Regime: s.Regime, Origin: s.Origin,
		Anchor: s.Anchor, End: s.End, PriceE8: s.Price, HistoryStart: s.History,
		VerifiedEnd: end, ArchiveEnd: final, Market: "crypto-spot", Rule: "ohlc-1",
	}
}
func protoOut(w http.ResponseWriter, r *http.Request, b []byte) {
	tag := fmt.Sprintf("%q", digest(b))
	w.Header().Set("ETag", tag)
	w.Header().Set("Cache-Control", "private, no-cache")
	if r.Header.Get("If-None-Match") == tag {
		w.WriteHeader(304)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.Write(b)
}
func rangeParam(r *http.Request, key string, def, low, high int64) (int64, error) {
	v, e := num(r, key, def)
	if e != nil || v < low || v > high || v%60 != 0 {
		return 0, errors.New("Invalid minute boundary")
	}
	return v, nil
}
func limitParam(r *http.Request, def int64) (int64, error) {
	v, e := num(r, "limit", def)
	if e != nil || v < 1 || v > 2048 {
		return 0, errors.New("Limit must be 1–2048")
	}
	return v, nil
}

// coverage merges verified segment bounds into contiguous ranges inside the window.
func (p *Platform) coverage(id string, steps []int64, from, to int64) ([]*wire.Range, error) {
	type span struct{ a, b int64 }
	var spans []span
	for _, step := range steps {
		ss, e := p.segments(id, step, from, to)
		if e != nil {
			return nil, e
		}
		for _, s := range ss {
			spans = append(spans, span{max(s.start, from), min(s.end, to)})
		}
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].a < spans[j].a })
	var out []*wire.Range
	for _, s := range spans {
		if n := len(out); n > 0 && s.a <= out[n-1].End {
			out[n-1].End = max(out[n-1].End, s.b)
		} else {
			out = append(out, &wire.Range{Start: s.a, End: s.b})
		}
	}
	return out, nil
}

// historyRange plans pages from verified metadata before reading any candle objects.
// A bucket crossing a gap cannot supply an OHLC bar.
func (p *Platform) historyRange(ctx context.Context, s Scenario, d, from, to, limit int64) ([]Bar, int64, []*wire.Range, error) {
	type run struct{ start, end, step int64 }
	var runs []run
	addMinutes := func(start, end int64) error {
		if start >= end {
			return nil
		}
		spans, err := p.coverage(s.Instrument, []int64{60}, start, end)
		for _, span := range spans {
			runs = append(runs, run{span.Start, span.End, 60})
		}
		return err
	}
	cursor := from
	if d >= 900 {
		// Only complete coarse candles may be used before the anchor.
		start := (from + 899) / 900 * 900
		end := min(to, s.Anchor) / 900 * 900
		if start < end {
			spans, err := p.coverage(s.Instrument, []int64{900}, start, end)
			if err != nil {
				return nil, 0, nil, err
			}
			for _, span := range spans {
				if err := addMinutes(cursor, span.Start); err != nil {
					return nil, 0, nil, err
				}
				runs = append(runs, run{span.Start, span.End, 900})
				cursor = span.End
			}
		}
	}
	if err := addMinutes(cursor, to); err != nil {
		return nil, 0, nil, err
	}
	var ranges []*wire.Range
	for _, r := range runs {
		if n := len(ranges); n > 0 && ranges[n-1].End == r.start {
			ranges[n-1].End = r.end
		} else {
			ranges = append(ranges, &wire.Range{Start: r.start, End: r.end})
		}
	}
	var bars []Bar
	runIndex := 0
	for _, span := range ranges {
		start := bucket(span.Start, d)
		if start < span.Start {
			start += d
		}
		end := span.End
		if end < to {
			end = bucket(end, d)
		}
		if start >= end {
			continue
		}
		remaining := limit - int64(len(bars))
		if remaining == 0 {
			return bars, start, ranges, nil
		}
		pageEnd := min(end, start+remaining*d)
		for runIndex < len(runs) && runs[runIndex].start < pageEnd {
			r := runs[runIndex]
			lo, hi := max(start, r.start), min(pageEnd, r.end)
			if lo < hi {
				if err := p.rangeBars(ctx, s.Instrument, r.step, lo, hi, func(b Bar) { merge(&bars, b, d) }); err != nil {
					return nil, 0, nil, err
				}
			}
			if r.end > pageEnd {
				break
			}
			runIndex++
		}
		if pageEnd < end {
			return bars, pageEnd, ranges, nil
		}
	}
	return bars, 0, ranges, nil
}

// minutesRange serves execution minutes from `from` forward, stopping at a gap
// or the page bound. The returned cursor is the resume time, or zero when the
// window is exhausted.
func (p *Platform) minutesRange(ctx context.Context, s Scenario, from, to, n int64) ([]Bar, int64, error) {
	ss, e := p.segments(s.Instrument, 60, from, to)
	if e != nil {
		return nil, 0, e
	}
	hardEnd := min(to, from+n*60)
	var bars []Bar
	cursor := from
	for _, seg := range ss {
		if seg.start > cursor || cursor >= hardEnd {
			break
		}
		rows, e := p.object(ctx, seg.key, seg.hash)
		if e != nil {
			return nil, 0, e
		}
		hi := min(hardEnd, seg.end)
		for t := cursor; t < hi; t += 60 {
			bars = append(bars, rows[(t-seg.start)/60])
		}
		cursor = max(cursor, hi)
	}
	next := cursor
	if next >= to {
		next = 0
	}
	return bars, next, nil
}

func (p *Platform) legacyPage(w http.ResponseWriter, r *http.Request, s Scenario, end int64, final bool) {
	cursor, e := num(r, "cursor", s.Anchor)
	if e != nil || cursor < s.Anchor || cursor > end || cursor%60 != 0 {
		problem(w, 400, "cursor", errors.New("Invalid minute boundary"))
		return
	}
	limit, e := num(r, "limit", 256)
	if e != nil || limit < 1 || limit > 2048 {
		problem(w, 400, "range", errors.New("Limit must be 1–2048"))
		return
	}
	var bars []Bar
	var next int64
	if r.PathValue("part") == "history" {
		d := Intervals[r.URL.Query().Get("interval")]
		before, err := num(r, "before", cursor)
		if d == 0 || err != nil || before%60 != 0 || before > cursor || before < 0 {
			problem(w, 400, "interval", errors.New("Invalid history parameters"))
			return
		}
		bars, e = p.history(r.Context(), s, d, bucket(before-1, d)-(limit-1)*d, before, limit)
		if len(bars) > 0 {
			next = bars[0].T
		}
	} else {
		if cursor == end {
			code := "gap"
			if final {
				code = "archive_end"
			}
			problem(w, 409, code, errors.New("End of continuous verified minutes"))
			return
		}
		next = min(end, cursor+limit*60)
		e = p.rangeBars(r.Context(), s.Instrument, 60, cursor, next, func(b Bar) { bars = append(bars, b) })
	}
	if e != nil {
		if errors.Is(e, errGap) {
			problem(w, 409, "gap", errors.New("A gap interrupts verified chart coverage"))
		} else {
			slog.Error("read candles", "error", e)
			problem(w, 503, "storage_unavailable", errors.New("Candle storage is temporarily unavailable"))
		}
		return
	}
	b, e := wirePage(bars, next, nil)
	if e != nil {
		problem(w, 500, "encoding", e)
		return
	}
	protoOut(w, r, b)
}

func (p *Platform) session(w http.ResponseWriter, r *http.Request, s Scenario, end int64, final bool) {
	d := Intervals[s.Interval]
	if d == 0 {
		d = 900
	}
	bars, nextHistory, ranges, e := p.historyRange(r.Context(), s, d, max(s.History, bucket(s.Anchor-1, d)-255*d), s.Anchor, 256)
	if e != nil {
		problem(w, 503, "storage_unavailable", errors.New("Candle storage is temporarily unavailable"))
		return
	}
	history, e := wirePage(bars, nextHistory, ranges)
	if e != nil {
		problem(w, 500, "encoding", e)
		return
	}
	var historyPage wire.CandlePage
	if e = proto.Unmarshal(history, &historyPage); e != nil {
		problem(w, 500, "encoding", e)
		return
	}
	minutes, next, e := p.minutesRange(r.Context(), s, s.Anchor, end, 1024)
	if e != nil {
		problem(w, 503, "storage_unavailable", errors.New("Candle storage is temporarily unavailable"))
		return
	}
	minutesRanges, e := p.coverage(s.Instrument, []int64{60}, s.Anchor, end)
	if e != nil {
		problem(w, 503, "catalog", e)
		return
	}
	minutesPage, e := wirePage(minutes, next, minutesRanges)
	if e != nil {
		problem(w, 500, "encoding", e)
		return
	}
	var minutesWire wire.CandlePage
	if e = proto.Unmarshal(minutesPage, &minutesWire); e != nil {
		problem(w, 500, "encoding", e)
		return
	}
	b, e := proto.Marshal(&wire.Session{Manifest: protoMessage(s, end, final), History: &historyPage, Minutes: &minutesWire})
	if e != nil {
		problem(w, 500, "encoding", e)
		return
	}
	protoOut(w, r, b)
}

func (p *Platform) aftermath(w http.ResponseWriter, r *http.Request, s Scenario, end int64) {
	cursor, e := rangeParam(r, "cursor", s.End, s.End, end)
	if e != nil {
		problem(w, 400, "cursor", errors.New("Invalid minute boundary"))
		return
	}
	limit, e := limitParam(r, 1024)
	if e != nil {
		problem(w, 400, "range", e)
		return
	}
	bars, next, e := p.minutesRange(r.Context(), s, cursor, end, limit)
	if e != nil {
		slog.Error("read candles", "error", e)
		problem(w, 503, "storage_unavailable", errors.New("Candle storage is temporarily unavailable"))
		return
	}
	ranges, e := p.coverage(s.Instrument, []int64{60}, cursor, end)
	if e != nil {
		problem(w, 503, "catalog", e)
		return
	}
	b, e := wirePage(bars, next, ranges)
	if e != nil {
		problem(w, 500, "encoding", e)
		return
	}
	protoOut(w, r, b)
}

func (p *Platform) selectScenario(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var seen []string
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
	if err := dec.Decode(&seen); err != nil || seen == nil || dec.Decode(new(any)) != io.EOF {
		problem(w, 400, "invalid_seen", errors.New("Expected an array of seen episode IDs"))
		return
	}
	encoded, err := json.Marshal(seen)
	if err != nil {
		problem(w, 500, "catalog", err)
		return
	}
	q, args := filteredScenarios(r)
	sc, err := scanScenario(p.DB.QueryRowContext(r.Context(), q+" AND s.episode NOT IN (SELECT value FROM json_each(?)) ORDER BY random() LIMIT 1", append(args, string(encoded))...))
	if err == nil {
		if r.URL.Query().Get("include") == "manifest" {
			end, final, err := p.extension(sc)
			if err != nil {
				problem(w, 503, "catalog", err)
				return
			}
			jsonOut(w, 200, manifest(sc, end, final))
			return
		}
		jsonOut(w, 200, sc)
		return
	}
	if !errors.Is(err, sql.ErrNoRows) {
		problem(w, 500, "catalog", err)
		return
	}
	var ready, pending, eligible bool
	counts := "SELECT EXISTS(" + q + "), EXISTS(" + strings.Replace(q, "s.state='ready'", "s.state='pending'", 1) + "), EXISTS(SELECT 1 FROM instruments WHERE eligible=1)"
	err = p.DB.QueryRowContext(r.Context(), counts, append(args, args...)...).Scan(&ready, &pending, &eligible)
	if err != nil {
		problem(w, 500, "catalog", err)
		return
	}
	switch {
	case ready:
		problem(w, 404, "exhausted", errors.New("You've completed all currently available scenarios"))
	case pending:
		problem(w, 404, "preparing", errors.New("Scenario data is being prepared."))
	case !eligible:
		problem(w, 404, "coverage", errors.New("Insufficient verified market coverage."))
	default:
		problem(w, 404, "no_match", errors.New("No scenarios match these filters."))
	}
}

func (p *Platform) Handler() http.Handler {
	chartSlots := make(chan struct{}, 4)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/scenarios/select", p.selectScenario)
	mux.HandleFunc("OPTIONS /api/scenarios/select", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Methods", "POST")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/live", func(w http.ResponseWriter, r *http.Request) { jsonOut(w, 200, map[string]bool{"live": true}) })
	mux.HandleFunc("GET /api/ready", func(w http.ResponseWriter, r *http.Request) {
		var n int
		e := p.DB.QueryRow("SELECT count(*) FROM scenarios WHERE state='ready'").Scan(&n)
		if e != nil || n == 0 {
			problem(w, 503, "preparing", errors.New("No ready scenarios"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		var key string
		e = p.DB.QueryRowContext(ctx, "SELECT object_key FROM data_segments WHERE state='verified' LIMIT 1").Scan(&key)
		if e == nil {
			if p.S3 != nil {
				_, e = p.S3.StatObject(ctx, "candles", key, minio.StatObjectOptions{})
			} else {
				_, e = os.Stat(filepath.Join(p.Root, "objects", key))
			}
		}
		if e != nil {
			problem(w, 503, "storage_unavailable", errors.New("Verified candle storage is unavailable"))
			return
		}
		jsonOut(w, 200, map[string]int{"ready": n})
	})
	mux.HandleFunc("GET /api/scenarios", func(w http.ResponseWriter, r *http.Request) {
		q, args := filteredScenarios(r)
		q += " AND s.id>?"
		args = append(args, r.URL.Query().Get("after"))
		sample := r.URL.Query().Get("sample") == "1"
		order := " ORDER BY s.id LIMIT 33"
		if sample {
			order = " ORDER BY random() LIMIT 32"
		}
		rows, e := p.DB.QueryContext(r.Context(), q+order, args...)
		if e != nil {
			problem(w, 500, "catalog", e)
			return
		}
		list := []Scenario{}
		for rows.Next() {
			s, e := scanScenario(rows)
			if e != nil {
				rows.Close()
				problem(w, 500, "catalog", e)
				return
			}
			list = append(list, s)
		}
		rows.Close()
		next := ""
		if len(list) > 32 {
			list = list[:32]
			next = list[31].ID
		}
		var pending, eligible int
		p.DB.QueryRow("SELECT count(*) FROM ("+strings.Replace(q, "s.state='ready'", "s.state='pending'", 1)+")", args...).Scan(&pending)
		p.DB.QueryRow("SELECT count(*) FROM instruments WHERE eligible=1").Scan(&eligible)
		jsonOut(w, 200, map[string]any{"items": list, "sample": sample, "next": next, "pending": pending, "eligible": eligible})
	})
	mux.HandleFunc("GET /api/scenarios/{id}/{part}", func(w http.ResponseWriter, r *http.Request) {
		part := r.PathValue("part")
		switch part {
		case "history", "minutes", "session", "aftermath":
			select {
			case chartSlots <- struct{}{}:
				defer func() { <-chartSlots }()
			default:
				w.Header().Set("Retry-After", "2")
				w.Header().Set("Cache-Control", "no-store")
				problem(w, 503, "chart_busy", errors.New("Chart service is busy."))
				return
			}
		case "manifest", "source":
		default:
			http.NotFound(w, r)
			return
		}
		query := selection
		if part == "source" || part == "aftermath" {
			query = strings.Replace(query, "s.state='ready'", "s.episode IS NOT NULL", 1)
		}
		s, e := scanScenario(p.DB.QueryRow(query+" AND s.id=?", r.PathValue("id")))
		if e != nil {
			problem(w, 404, "not_ready", errors.New("Scenario unavailable or awaiting verification"))
			return
		}
		end, final, e := p.extension(s)
		if e != nil {
			problem(w, 503, "catalog", e)
			return
		}
		switch part {
		case "manifest":
			jsonOut(w, 200, manifest(s, end, final))
			return
		case "source":
			parts := strings.Split(s.Instrument, "/")
			jsonOut(w, 200, map[string]any{"symbol": parts[1], "anchor": s.Anchor, "origin": s.Origin})
			return
		case "session":
			p.session(w, r, s, end, final)
			return
		case "aftermath":
			p.aftermath(w, r, s, end)
			return
		}
		q := r.URL.Query()
		if !q.Has("from") && !q.Has("to") && (q.Has("cursor") || q.Has("before")) {
			p.legacyPage(w, r, s, end, final)
			return
		}
		limit, e := limitParam(r, 256)
		if e != nil {
			problem(w, 400, "range", e)
			return
		}
		var bars []Bar
		var next int64
		var ranges []*wire.Range
		if part == "history" {
			d := Intervals[r.URL.Query().Get("interval")]
			if d == 0 {
				problem(w, 400, "interval", errors.New("Invalid history interval"))
				return
			}
			from, e := rangeParam(r, "from", s.History, 0, end)
			if e != nil {
				problem(w, 400, "cursor", errors.New("Invalid minute boundary"))
				return
			}
			from = max(from, s.History)
			to, e := rangeParam(r, "to", end, s.History, end)
			if e != nil || from >= to {
				problem(w, 400, "cursor", errors.New("Invalid minute boundary"))
				return
			}
			bars, next, ranges, e = p.historyRange(r.Context(), s, d, from, to, limit)
			if e != nil {
				problem(w, 503, "storage_unavailable", errors.New("Candle storage is temporarily unavailable"))
				return
			}
		} else {
			from, e := rangeParam(r, "from", s.Anchor, s.Anchor, end)
			if e != nil {
				problem(w, 400, "cursor", errors.New("Invalid minute boundary"))
				return
			}
			to, e := rangeParam(r, "to", end, s.Anchor, end)
			if e != nil || from >= to {
				problem(w, 400, "cursor", errors.New("Invalid minute boundary"))
				return
			}
			bars, next, e = p.minutesRange(r.Context(), s, from, to, limit)
			if e != nil {
				slog.Error("read candles", "error", e)
				problem(w, 503, "storage_unavailable", errors.New("Candle storage is temporarily unavailable"))
				return
			}
			ranges, e = p.coverage(s.Instrument, []int64{60}, from, to)
			if e != nil {
				problem(w, 503, "catalog", e)
				return
			}
		}
		b, e := wirePage(bars, next, ranges)
		if e != nil {
			problem(w, 500, "encoding", e)
			return
		}
		protoOut(w, r, b)
	})
	var seq atomic.Uint64
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := seq.Add(1)
		w.Header().Set("X-Request-ID", strconv.FormatUint(id, 10))
		if origin := r.Header.Get("Origin"); origin != "" {
			for _, ok := range strings.Split(Env("ALLOWED_ORIGINS", ""), ",") {
				if origin == ok {
					w.Header().Set("Access-Control-Allow-Origin", origin)
					w.Header().Set("Access-Control-Expose-Headers", "Retry-After")
					w.Header().Add("Vary", "Origin")
				}
			}
		}
		rw := &statusWriter{ResponseWriter: w, status: 200}
		mux.ServeHTTP(rw, r)
		slog.Info("request", "id", id, "path", r.URL.Path, "elapsed_ms", time.Since(start).Milliseconds(), "result", rw.status, "error_code", rw.code)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
	code   string
}

func (w *statusWriter) WriteHeader(n int) { w.status = n; w.ResponseWriter.WriteHeader(n) }
