package platform

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"
	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

var errGap = errors.New("verified coverage gap")

const scale = 100000000

type Bar struct {
	T      int64 `parquet:"open_utc_seconds,delta"`
	O      int64 `parquet:"open_e8,delta"`
	H      int64 `parquet:"high_e8,delta"`
	L      int64 `parquet:"low_e8,delta"`
	C      int64 `parquet:"close_e8,delta"`
	V      int64 `parquet:"volume_e8,delta"`
	Quote  int64 `parquet:"quote_volume_e8,delta"`
	Trades int64 `parquet:"trade_count,delta"`
}
type objectRead struct {
	done chan struct{}
	rows []Bar
	err  error
}

type Platform struct {
	DB      *sql.DB
	Root    string
	S3      *minio.Client
	mu      sync.Mutex
	loading map[string]*objectRead
	cache   map[string][]Bar
	order   []string
}

func Env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func Open(root string) (*Platform, error) {
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	db, e := sql.Open("sqlite", filepath.Join(root, "catalog.sqlite")+"?_pragma=busy_timeout(10000)&_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)")
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	tx, e := db.Begin()
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	if _, e = tx.Exec(schema); e != nil {
		return nil, e
	}
	if e = tx.Commit(); e != nil {
		return nil, e
	}
	p := &Platform{DB: db, Root: root, cache: map[string][]Bar{}, loading: map[string]*objectRead{}}
	if ep := os.Getenv("S3_ENDPOINT"); ep != "" {
		id, key := os.Getenv("S3_KEY"), os.Getenv("S3_SECRET")
		if file := os.Getenv("S3_CREDENTIALS"); file != "" {
			b, e := os.ReadFile(file)
			if e != nil {
				return nil, e
			}
			parts := strings.Fields(string(b))
			if len(parts) != 2 {
				return nil, errors.New("invalid storage credentials file")
			}
			id, key = parts[0], parts[1]
		}
		p.S3, e = minio.New(ep, &minio.Options{Creds: credentials.NewStaticV4(id, key, ""), Region: "garage", BucketLookup: minio.BucketLookupPath})
		if e != nil {
			return nil, e
		}
	}
	return p, nil
}
func digest(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }
func (p *Platform) put(ctx context.Context, key string, b []byte) error {
	if p.S3 != nil {
		_, e := p.S3.PutObject(ctx, "candles", key, bytes.NewReader(b), int64(len(b)), minio.PutObjectOptions{ContentType: "application/vnd.apache.parquet"})
		return e
	}
	path := filepath.Join(p.Root, "objects", key)
	if e := os.MkdirAll(filepath.Dir(path), 0700); e != nil {
		return e
	}
	if e := os.WriteFile(path+".tmp", b, 0600); e != nil {
		return e
	}
	return os.Rename(path+".tmp", path)
}
func (p *Platform) object(ctx context.Context, key, hash string) ([]Bar, error) {
	p.mu.Lock()
	if rows, ok := p.cache[hash]; ok {
		p.mu.Unlock()
		return rows, nil
	}
	if pending := p.loading[hash]; pending != nil {
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-pending.done:
			if errors.Is(pending.err, context.Canceled) && ctx.Err() == nil {
				return p.object(ctx, key, hash)
			}
			return pending.rows, pending.err
		}
	}
	read := &objectRead{done: make(chan struct{})}
	p.loading[hash] = read
	p.mu.Unlock()

	read.rows, read.err = p.readObject(ctx, key, hash)
	p.mu.Lock()
	if read.err == nil {
		if len(p.order) >= 6 {
			delete(p.cache, p.order[0])
			p.order = p.order[1:]
		}
		p.order = append(p.order, hash)
		p.cache[hash] = read.rows
	}
	delete(p.loading, hash)
	close(read.done)
	p.mu.Unlock()
	return read.rows, read.err
}

func (p *Platform) readObject(ctx context.Context, key, hash string) ([]Bar, error) {
	var b []byte
	var e error
	if p.S3 != nil {
		o, err := p.S3.GetObject(ctx, "candles", key, minio.GetObjectOptions{})
		if err != nil {
			return nil, err
		}
		defer o.Close()
		b, e = io.ReadAll(io.LimitReader(o, 32<<20))
	} else {
		b, e = os.ReadFile(filepath.Join(p.Root, "objects", key))
	}
	if e != nil {
		return nil, e
	}
	if digest(b) != hash {
		return nil, errors.New("stored object checksum mismatch")
	}
	return parquet.Read[Bar](bytes.NewReader(b), int64(len(b)))
}
func validate(rows []Bar, step int64) error {
	if len(rows) == 0 {
		return errors.New("empty segment")
	}
	for i, b := range rows {
		if b.T%step != 0 || i > 0 && b.T != rows[i-1].T+step {
			return fmt.Errorf("gap, duplicate or misalignment at %d", b.T)
		}
		if b.L <= 0 || b.H < max(b.O, b.C) || b.L > min(b.O, b.C) || b.V < 0 || b.Quote < 0 || b.Trades < 0 {
			return fmt.Errorf("invalid OHLCV at %d", b.T)
		}
	}
	return nil
}
func (p *Platform) install(ctx context.Context, id, period, source string, step int64, rows []Bar) error {
	if e := validate(rows, step); e != nil {
		return e
	}
	var buf bytes.Buffer
	if e := parquet.Write(&buf, rows, parquet.Compression(&zstd.Codec{})); e != nil {
		return e
	}
	hash := digest(buf.Bytes())
	key := fmt.Sprintf("%s/%d/%s/%s.parquet", id, step, period, hash)
	if e := p.put(ctx, key, buf.Bytes()); e != nil {
		return e
	}
	tx, e := p.DB.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	var old string
	e = tx.QueryRow("SELECT stored_sha FROM data_segments WHERE instrument=? AND interval=? AND period=?", id, step, period).Scan(&old)
	if e != nil && e != sql.ErrNoRows {
		return e
	}
	start, end := rows[0].T, rows[len(rows)-1].T+step
	if old != "" && old != hash {
		if _, e = tx.Exec("UPDATE scenarios SET state='pending',reason='source corrected' WHERE instrument=? AND history_start<? AND end>?", id, end, start); e != nil {
			return e
		}
	}
	_, e = tx.Exec(`INSERT INTO data_segments(instrument,interval,period,start,end,object_key,source_sha,stored_sha,rows,state,bytes,attempts) VALUES(?,?,?,?,?,?,?,?,?,'verified',?,1)
 ON CONFLICT(instrument,interval,period) DO UPDATE SET start=excluded.start,end=excluded.end,object_key=excluded.object_key,source_sha=excluded.source_sha,stored_sha=excluded.stored_sha,rows=excluded.rows,state='verified',bytes=excluded.bytes,attempts=attempts+1,last_error=''`, id, step, period, start, end, key, source, hash, len(rows), buf.Len())
	if e != nil {
		return e
	}
	if len(period) == 7 {
		if _, e = tx.Exec("DELETE FROM data_segments WHERE instrument=? AND interval=? AND period LIKE ?", id, step, period+"-%"); e != nil {
			return e
		}
	}
	return tx.Commit()
}

type segment struct {
	key, hash  string
	start, end int64
}

func (p *Platform) segments(id string, step, start, end int64) ([]segment, error) {
	r, e := p.DB.Query("SELECT object_key,stored_sha,start,end FROM data_segments WHERE instrument=? AND interval=? AND state='verified' AND start<? AND end>? ORDER BY start", id, step, end, start)
	if e != nil {
		return nil, e
	}
	defer r.Close()
	var list []segment
	for r.Next() {
		var s segment
		if e = r.Scan(&s.key, &s.hash, &s.start, &s.end); e != nil {
			return nil, e
		}
		list = append(list, s)
	}
	return list, r.Err()
}
func (p *Platform) rangeBars(ctx context.Context, id string, step, start, end int64, visit func(Bar)) error {
	ss, e := p.segments(id, step, start, end)
	if e != nil {
		return e
	}
	cursor := start
	for _, s := range ss {
		if s.start > cursor {
			return fmt.Errorf("%w at %d", errGap, cursor)
		}
		rows, e := p.object(ctx, s.key, s.hash)
		if e != nil {
			return e
		}
		lo := max(cursor, s.start)
		hi := min(end, s.end)
		for t := lo; t < hi; t += step {
			visit(rows[(t-s.start)/step])
		}
		cursor = max(cursor, hi)
	}
	if cursor < end {
		return fmt.Errorf("%w at %d", errGap, cursor)
	}
	return nil
}
