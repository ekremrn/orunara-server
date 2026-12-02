package platform

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"orunara.local/server/config"
	"orunara.local/server/internal/wire"
)

func openTest(t *testing.T) *Platform {
	t.Helper()
	t.Setenv("S3_ENDPOINT", "")
	p, e := Open(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { p.DB.Close() })
	return p
}
func TestUTCAndCoverage(t *testing.T) {
	p := openTest(t)
	ctx := context.Background()
	if e := p.Fixture(ctx); e != nil {
		t.Fatal(e)
	}
	s, e := scanScenario(p.DB.QueryRow(selection + " ORDER BY anchor LIMIT 1"))
	if e != nil {
		t.Fatal(e)
	}
	cursor := s.Anchor + 37*60
	for _, iv := range []int64{3600, 86400, 604800} {
		start := bucket(cursor-1, iv)
		bars, e := p.history(ctx, s, iv, start-3*iv, cursor, 4)
		if e != nil {
			t.Fatal(e)
		}
		var expected []Bar
		if e = p.rangeBars(ctx, s.Instrument, 60, start, cursor, func(b Bar) { merge(&expected, b, iv) }); e != nil {
			t.Fatal(e)
		}
		if got := bars[len(bars)-1]; got != expected[0] {
			t.Fatalf("partial %d differs: %v %v", iv, got, expected[0])
		}
	}
	var cnt int
	p.DB.QueryRow("SELECT count(*) FROM scenarios").Scan(&cnt)
	if e = p.Fixture(ctx); e != nil {
		t.Fatal(e)
	}
	var n int
	p.DB.QueryRow("SELECT count(*) FROM scenarios").Scan(&n)
	if cnt != n {
		t.Fatal("idempotence")
	}
	h := p.Handler()
	pick := httptest.NewRecorder()
	h.ServeHTTP(pick, httptest.NewRequest("POST", "/api/scenarios/select?include=manifest", strings.NewReader("[]")))
	var selected struct{ Scenario Scenario }
	if err := json.Unmarshal(pick.Body.Bytes(), &selected); err != nil || selected.Scenario.ID == "" {
		t.Fatalf("invalid selection manifest: %s", pick.Body)
	}
	standalone := httptest.NewRecorder()
	h.ServeHTTP(standalone, httptest.NewRequest("GET", "/api/scenarios/"+selected.Scenario.ID+"/manifest", nil))
	if !bytes.Equal(pick.Body.Bytes(), standalone.Body.Bytes()) {
		t.Fatal("selection and standalone manifests differ")
	}
	reveal := httptest.NewRecorder()
	h.ServeHTTP(reveal, httptest.NewRequest("GET", "/api/scenarios/"+s.ID+"/source", nil))
	var source map[string]any
	if err := json.Unmarshal(reveal.Body.Bytes(), &source); err != nil || len(source) != 3 || source["symbol"] == nil || source["origin"] == nil || source["anchor"] == nil {
		t.Fatalf("unexpected public source response: %s", reveal.Body)
	}
	req := httptest.NewRequest("GET", "/api/scenarios/"+s.ID+"/minutes?limit=1", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	var page wire.CandlePage
	if e = proto.Unmarshal(w.Body.Bytes(), &page); e != nil || len(page.Bars) != 1 {
		t.Fatal(e)
	}
	req.Header.Set("If-None-Match", w.Header().Get("ETag"))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 304 {
		t.Fatal("cache validator")
	}
	for _, test := range []struct {
		method, path string
		code         int
	}{{"POST", "/api/scenarios", 405}, {"GET", "/api/scenarios/" + s.ID + "/minutes?limit=2049", 400}, {"GET", "/api/scenarios/" + s.ID + "/history?interval=8h", 400}, {"GET", "/api/scenarios/bad/manifest", 404}} {
		w = httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(test.method, test.path, nil))
		if w.Code != test.code {
			t.Fatal(w.Code, test)
		}
	}
	if e = p.rangeBars(ctx, s.Instrument, 60, s.Anchor-400*86400, s.Anchor, func(Bar) {}); e == nil {
		t.Fatal("gap accepted")
	}
	month := time.Unix(s.Anchor, 0).UTC().Format("2006-01")
	ss, _ := p.segments(s.Instrument, 60, s.Anchor, s.Anchor+60)
	rows, _ := p.object(ctx, ss[0].key, ss[0].hash)
	rows = append([]Bar(nil), rows...)
	rows[0].V++
	if e = p.install(ctx, s.Instrument, month, "correction", 60, rows); e != nil {
		t.Fatal(e)
	}
	if _, e = scanScenario(p.DB.QueryRow(selection+" AND s.id=?", s.ID)); e == nil {
		t.Fatal("corrected catalog remained ready")
	}
}

// TestRangeQueriesSessionAndAftermath covers the range-based chart contract:
// ascending bars inside an explicit window, forward cursors, coverage ranges,
// the combined session payload and post-scenario aftermath paging.
func TestRangeQueriesSessionAndAftermath(t *testing.T) {
	p := openTest(t)
	ctx := context.Background()
	if e := p.Fixture(ctx); e != nil {
		t.Fatal(e)
	}
	h := p.Handler()
	s, e := scanScenario(p.DB.QueryRow(selection + " ORDER BY anchor LIMIT 1"))
	if e != nil {
		t.Fatal(e)
	}
	end, _, e := p.extension(s)
	if e != nil {
		t.Fatal(e)
	}
	if end <= s.End {
		t.Skip("fixture scenario has no aftermath coverage")
	}
	for _, part := range []string{"minutes", "history"} {
		cursor := s.Anchor + 1024*60
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", fmt.Sprintf("/api/scenarios/%s/%s?cursor=%d&before=%d&interval=1m&limit=2", s.ID, part, cursor, cursor), nil))
		var legacy wire.CandlePage
		if w.Code != 200 || proto.Unmarshal(w.Body.Bytes(), &legacy) != nil || len(legacy.Bars) != 2 {
			t.Fatalf("%s legacy page: %d", part, w.Code)
		}
		start, next := cursor, cursor+120
		if part == "history" {
			start, next = cursor-120, cursor-120
		}
		if legacy.Bars[0].OpenUtcSeconds != start || legacy.NextCursor != next {
			t.Fatalf("%s legacy cursor: %v", part, &legacy)
		}
	}
	from := s.Anchor - 24*3600
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", fmt.Sprintf("/api/scenarios/%s/history?interval=1h&from=%d&to=%d&limit=10", s.ID, from, s.Anchor), nil))
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	var page wire.CandlePage
	if e = proto.Unmarshal(w.Body.Bytes(), &page); e != nil {
		t.Fatal(e)
	}
	if len(page.Bars) == 0 || len(page.Bars) != 10 {
		t.Fatal("history page did not honor the limit")
	}
	if page.Bars[0].OpenUtcSeconds < from || page.Bars[len(page.Bars)-1].OpenUtcSeconds >= s.Anchor {
		t.Fatal("history bars outside the requested range")
	}
	if page.NextCursor != page.Bars[len(page.Bars)-1].OpenUtcSeconds+3600 {
		t.Fatal("missing forward cursor")
	}
	if len(page.Ranges) == 0 || page.Ranges[0].Start < from || page.Ranges[len(page.Ranges)-1].End < s.Anchor {
		t.Fatal("coverage ranges do not span the request")
	}
	resume := httptest.NewRecorder()
	h.ServeHTTP(resume, httptest.NewRequest("GET", fmt.Sprintf("/api/scenarios/%s/history?interval=1h&from=%d&to=%d", s.ID, page.NextCursor, s.Anchor), nil))
	if resume.Code != 200 {
		t.Fatal(resume.Body.String())
	}
	var continued wire.CandlePage
	if e = proto.Unmarshal(resume.Body.Bytes(), &continued); e != nil {
		t.Fatal(e)
	}
	if continued.Bars[0].OpenUtcSeconds != page.NextCursor || continued.NextCursor != 0 {
		t.Fatal("history paging did not resume and close at the anchor")
	}

	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/scenarios/"+s.ID+"/session", nil))
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	var session wire.Session
	if e = proto.Unmarshal(w.Body.Bytes(), &session); e != nil {
		t.Fatal(e)
	}
	d := Intervals[s.Interval]
	if session.Manifest.Id != s.ID || session.Manifest.Anchor != s.Anchor || session.Manifest.VerifiedEnd != end {
		t.Fatal("session manifest mismatch")
	}
	historyBars := session.History.Bars
	if len(historyBars) == 0 {
		t.Fatal("session history is empty")
	}
	lastHistory := historyBars[len(historyBars)-1]
	if lastHistory.OpenUtcSeconds >= s.Anchor || lastHistory.OpenUtcSeconds+d < s.Anchor {
		t.Fatal("session history does not end at the anchor")
	}
	minutesBars := session.Minutes.Bars
	if len(minutesBars) == 0 || minutesBars[0].OpenUtcSeconds != s.Anchor {
		t.Fatal("session minutes do not start at the anchor")
	}

	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", fmt.Sprintf("/api/scenarios/%s/aftermath?limit=60", s.ID), nil))
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	var am wire.CandlePage
	if e = proto.Unmarshal(w.Body.Bytes(), &am); e != nil {
		t.Fatal(e)
	}
	if len(am.Bars) == 0 || am.Bars[0].OpenUtcSeconds < s.End {
		t.Fatal("aftermath bars do not follow the scenario window")
	}
	resumed := httptest.NewRecorder()
	h.ServeHTTP(resumed, httptest.NewRequest("GET", fmt.Sprintf("/api/scenarios/%s/aftermath?cursor=%d&limit=60", s.ID, am.NextCursor), nil))
	if resumed.Code != 200 {
		t.Fatal(resumed.Body.String())
	}
	var next wire.CandlePage
	if e = proto.Unmarshal(resumed.Body.Bytes(), &next); e != nil {
		t.Fatal(e)
	}
	if next.Bars[0].OpenUtcSeconds != am.NextCursor {
		t.Fatal("aftermath paging did not resume at the cursor")
	}
	final := httptest.NewRecorder()
	h.ServeHTTP(final, httptest.NewRequest("GET", fmt.Sprintf("/api/scenarios/%s/aftermath?cursor=%d&limit=60", s.ID, end), nil))
	if final.Code != 200 {
		t.Fatal(final.Body.String())
	}
	var tail wire.CandlePage
	if e = proto.Unmarshal(final.Body.Bytes(), &tail); e != nil {
		t.Fatal(e)
	}
	if len(tail.Bars) != 0 || tail.NextCursor != 0 {
		t.Fatal("aftermath did not end at the verified boundary")
	}
}
func TestHistoryGapAndPageBound(t *testing.T) {
	p := openTest(t)
	ctx := context.Background()
	const id = "synthetic/ranges"
	if _, err := p.DB.Exec("INSERT INTO instruments(id,provider,symbol,origin) VALUES(?,?,?,?)", id, "test", "ranges", "synthetic"); err != nil {
		t.Fatal(err)
	}
	for i, start := range []int64{0, 600, 900} {
		var rows []Bar
		for ts := start; ts < start+300; ts += 60 {
			rows = append(rows, fixtureMinute(ts))
		}
		if err := p.install(ctx, id, fmt.Sprint(i), "fixture", 60, rows); err != nil {
			t.Fatal(err)
		}
	}
	s := Scenario{Instrument: id}
	bars, next, ranges, err := p.historyRange(ctx, s, 300, 60, 1200, 5)
	if err != nil || len(bars) != 2 || bars[0].T != 600 || bars[1].T != 900 || next != 0 || len(ranges) != 2 || ranges[0].End != 300 || ranges[1].Start != 600 {
		t.Fatalf("unaligned range and gap: bars=%v next=%d ranges=%v err=%v", bars, next, ranges, err)
	}
	// An unreadable later object cannot affect the first page.
	if _, err := p.DB.Exec("UPDATE data_segments SET object_key='missing', stored_sha='missing' WHERE period='1'"); err != nil {
		t.Fatal(err)
	}
	bars, next, _, err = p.historyRange(ctx, s, 300, 0, 1200, 1)
	if err != nil || len(bars) != 1 || bars[0].T != 0 || next != 600 {
		t.Fatalf("bounded first page: %v %d %v", bars, next, err)
	}
}
func makeZip(s string) []byte {
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	f, _ := w.Create("bars.csv")
	f.Write([]byte(s))
	w.Close()
	return b.Bytes()
}
func TestArchiveValidation(t *testing.T) {
	for _, unit := range []int64{1000, 1000000} {
		row := func(ts int64) string { return fmt.Sprintf("%d,100,102,99,101,2,0,201,3,0,0,0\n", ts*unit) }
		b := makeZip(row(1711929600) + row(1711929660))
		r, e := parseArchive(b, digest(b), 60)
		if e != nil || r[0].T != 1711929600 || r[1].C != 101*scale {
			t.Fatal(e, r)
		}
		for _, bad := range [][]byte{makeZip(row(1711929600) + row(1711929600)), makeZip(row(1711929600) + row(1711929720)), makeZip(strings.Replace(row(1711929600), ",99,", ",103,", 1)), b[:12]} {
			if _, e = parseArchive(bad, digest(bad), 60); e == nil {
				t.Fatal("bad archive accepted")
			}
		}
		if _, e = parseArchive(b, "wrong", 60); e == nil {
			t.Fatal("checksum ignored")
		}
	}
}
func TestRetryAndJobLock(t *testing.T) {
	var calls atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(503)
		} else {
			w.Write([]byte("ok"))
		}
	}))
	defer s.Close()
	v := Binance()
	if b, e := v.get(context.Background(), s.URL, 64); e != nil || string(b) != "ok" || calls.Load() != 2 {
		t.Fatal(e)
	}
	p := openTest(t)
	f, _ := os.Create(filepath.Join(p.Root, "job.lock"))
	defer f.Close()
	syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
	if _, e := p.Run(context.Background(), "fixture", false); e == nil {
		t.Fatal("overlapping job")
	}
}
func TestEpisodeAndThresholds(t *testing.T) {
	if !overlap(0, 100, 50, 150) || overlap(0, 100, 51, 151) || overlap(0, 100, 100, 200) {
		t.Fatal("representative overlap")
	}
	p := config.Load()
	p.AtrBars = 2
	p.LiquidityDays = 1
	p.MinDailyQuote = 96
	p.TrendFraction = .01
	p.HighAtrFraction = .02
	bars := make([]Bar, 96)
	for i := range bars {
		bars[i] = Bar{O: 100, C: 100, H: 102, L: 100, Quote: scale}
	}
	bars[95].C = 101
	v, r, ok := labels(bars, p)
	if v != "high" || r != "trend" || !ok {
		t.Fatal(v, r, ok)
	}
	bars[0].Quote--
	_, _, ok = labels(bars, p)
	if ok {
		t.Fatal("liquidity threshold")
	}
}
func TestWireVector(t *testing.T) {
	b, e := wirePage([]Bar{{T: 1711929600, O: 100 * scale, H: 102 * scale, L: 99 * scale, C: 101 * scale, V: 9007199254740993}}, 1711929660, nil)
	if e != nil {
		t.Fatal(e)
	}
	t.Log(base64.StdEncoding.EncodeToString(b))
}
func TestTransportMeasurement(t *testing.T) {
	for _, n := range []int{2880, 156} {
		var b []Bar
		step := int64(60)
		if n == 156 {
			step = 604800
		}
		for ts := int64(1711929600); ts < 1711929600+int64(n)*step; ts += 60 {
			merge(&b, fixtureMinute(ts), step)
		}
		pb, _ := wirePage(b, b[len(b)-1].T+step, nil)
		var msg wire.CandlePage
		proto.Unmarshal(pb, &msg)
		js, _ := json.Marshal(&msg)
		for _, item := range []struct {
			name   string
			b      []byte
			decode func()
		}{{"protobuf", pb, func() { var out wire.CandlePage; proto.Unmarshal(pb, &out) }}, {"json", js, func() { var out wire.CandlePage; json.Unmarshal(js, &out) }}} {
			var compressed bytes.Buffer
			z, _ := gzip.NewWriterLevel(&compressed, 6)
			z.Write(item.b)
			z.Close()
			start := time.Now()
			for i := 0; i < 50; i++ {
				item.decode()
			}
			t.Logf("%d rows %s raw=%d gzip6=%d decode_us=%d", n, item.name, len(item.b), compressed.Len(), time.Since(start).Microseconds()/50)
		}
	}
}

func TestDailyListingsAndConsolidation(t *testing.T) {
	var daily bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prefix := r.URL.Query().Get("prefix")
		period := "2024-01"
		if strings.Contains(prefix, "/daily/") {
			daily = true
			period = "2024-02-01"
			if !strings.Contains(r.URL.Query().Get("start-after"), "2024-01-31") {
				t.Error("missing daily checkpoint")
			}
		}
		fmt.Fprintf(w, "<ListBucketResult><Contents><Key>%sBTCUSDT-15m-%s.zip</Key><Size>123</Size></Contents></ListBucketResult>", prefix, period)
	}))
	defer s.Close()
	v := Binance()
	v.Listing = s.URL
	ls, err := v.Discover(context.Background(), "BTCUSDT")
	if err != nil || !daily || len(ls) != 2 {
		t.Fatal(ls, err)
	}
	if !strings.Contains(v.url("BTCUSDT", "15m", ls[1].Month), "/daily/") {
		t.Fatal("wrong daily source")
	}
	p := openTest(t)
	id := "synthetic/TEST"
	p.DB.Exec("INSERT INTO instruments(id,provider,symbol,origin) VALUES(?,'synthetic','TEST','synthetic')", id)
	ctx := context.Background()
	rows := []Bar{fixtureMinute(1711929600)}
	if err = p.install(ctx, id, "2024-04-01", "daily", 60, rows); err != nil {
		t.Fatal(err)
	}
	if err = p.install(ctx, id, "2024-04", "monthly", 60, rows); err != nil {
		t.Fatal(err)
	}
	segs, err := p.segments(id, 60, 1711929600, 1711929660)
	if err != nil || len(segs) != 1 {
		t.Fatal("overlap after consolidation", err, segs)
	}
	if err = os.WriteFile(filepath.Join(p.Root, "objects", segs[0].key), []byte("incomplete"), 0600); err != nil {
		t.Fatal(err)
	}
	var report Report
	if err = p.Verify(ctx, false, &report); err != nil || report.Failures != 1 {
		t.Fatal(report, err)
	}
	segs, _ = p.segments(id, 60, 1711929600, 1711929660)
	if len(segs) != 0 {
		t.Fatal("invalid segment still verified")
	}
}
func TestStableRankedPool(t *testing.T) {
	list := []candidate{{0, 100, "b", "low", "range", true}, {43200, 100, "a", "low", "range", false}, {86400, 100, "z", "high", "trend", false}}
	pool := rankedPool(list, 2)
	if pool[0].rank != "b" || pool[1].rank != "z" {
		t.Fatal(pool)
	}
}

func TestSpotCandleAndFixtureRemoval(t *testing.T) {
	var row []json.RawMessage
	if err := json.Unmarshal([]byte(`[60000,"2.0","3.0","1.0","2.5","1.25",119999,"3.125",7,"0","0","0"]`), &row); err != nil {
		t.Fatal(err)
	}
	b, err := spotBar(row)
	if err != nil || b.T != 60 || b.C != 250000000 || b.Quote != 312500000 || b.Trades != 7 {
		t.Fatalf("unexpected kline %+v, %v", b, err)
	}
	p := openTest(t)
	if err = p.Fixture(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err = p.DB.Exec("INSERT INTO instruments(id,provider,symbol,origin) VALUES('binance-spot/BTCUSDT','binance-spot','BTCUSDT','real')"); err != nil {
		t.Fatal(err)
	}
	if _, err = p.Run(context.Background(), "fixture remove", false); err != nil {
		t.Fatal(err)
	}
	var left, real int
	if err = p.DB.QueryRow("SELECT count(*),count(CASE WHEN origin='real' THEN 1 END) FROM instruments").Scan(&left, &real); err != nil || left != 1 || real != 1 {
		t.Fatalf("remaining instruments %d real %d: %v", left, real, err)
	}
}

func TestChartConcurrencyLimit(t *testing.T) {
	p := openTest(t)
	conn, err := p.DB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	handler := p.Handler()
	read := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", "/api/scenarios/example/history", nil))
		return w
	}
	done := make(chan int, 4)
	waits := p.DB.Stats().WaitCount
	for i := 0; i < 4; i++ {
		go func() { done <- read().Code }()
	}
	deadline := time.Now().Add(3 * time.Second)
	for p.DB.Stats().WaitCount < waits+4 {
		if time.Now().After(deadline) {
			t.Fatal("four chart reads did not start")
		}
		time.Sleep(time.Millisecond)
	}
	if w := read(); w.Code != 503 || w.Header().Get("Retry-After") != "2" {
		t.Fatalf("expected busy response, got %v", w)
	}
	conn.Close()
	for i := 0; i < 4; i++ {
		<-done
	}
	if w := read(); w.Code != 404 {
		t.Fatalf("chart slot was not released: %d", w.Code)
	}
}

func TestColdObjectDoesNotBlockCachedRead(t *testing.T) {
	p := openTest(t)
	p.cache["warm"] = []Bar{{T: 60}}
	objects := filepath.Join(p.Root, "objects")
	if err := os.MkdirAll(objects, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(objects, "cold")
	if err := syscall.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := p.object(context.Background(), "cold", "invalid")
		done <- err
	}()
	// Opening the writer pairs with the reader. Keep it open to stall disk I/O.
	writer, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	warm := make(chan bool, 1)
	go func() {
		rows, err := p.object(context.Background(), "", "warm")
		warm <- err == nil && len(rows) == 1 && rows[0].T == 60
	}()
	select {
	case ok := <-warm:
		if !ok {
			t.Fatal("cached result changed")
		}
	case <-time.After(time.Second):
		t.Fatal("cached read blocked by unrelated disk read")
	}
	writer.Close()
	if err := <-done; err == nil {
		t.Fatal("invalid object was cached")
	}
}
