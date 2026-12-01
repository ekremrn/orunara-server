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
func wirePage(rows []Bar, next int64) ([]byte, error) {
	page := &wire.CandlePage{NextCursor: next}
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
		if part == "history" || part == "minutes" {
			select {
			case chartSlots <- struct{}{}:
				defer func() { <-chartSlots }()
			default:
				w.Header().Set("Retry-After", "2")
				w.Header().Set("Cache-Control", "no-store")
				problem(w, 503, "chart_busy", errors.New("Chart service is busy."))
				return
			}
		}
		query := selection
		if r.PathValue("part") == "source" {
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
		switch r.PathValue("part") {
		case "manifest":
			jsonOut(w, 200, manifest(s, end, final))
			return
		case "source":
			parts := strings.Split(s.Instrument, "/")
			jsonOut(w, 200, map[string]any{"symbol": parts[1], "anchor": s.Anchor, "origin": s.Origin})
			return
		case "history", "minutes":
		default:
			http.NotFound(w, r)
			return
		}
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
			bars, e = p.history(r.Context(), s, d, cursor, before, int(limit))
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
		b, e := wirePage(bars, next)
		if e != nil {
			problem(w, 500, "encoding", e)
			return
		}
		tag := fmt.Sprintf("%q", digest(b))
		w.Header().Set("ETag", tag)
		w.Header().Set("Cache-Control", "private, no-cache")
		if r.Header.Get("If-None-Match") == tag {
			w.WriteHeader(304)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.Write(b)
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
