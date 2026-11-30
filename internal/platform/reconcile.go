package platform

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/minio/minio-go/v7"
)

var ownedKey = regexp.MustCompile("^(synthetic|binance-vision|binance-spot)/[A-Z0-9]+/(60|900)/[0-9]{4}-[0-9]{2}(-[0-9]{2})?/[0-9a-f]{64}\\.parquet$")

// Called under the writer job lock. The grace period allows in-flight HTTP reads to finish.
func (p *Platform) reconcile(ctx context.Context, r *Report) error {
	rows, e := p.DB.Query("SELECT object_key FROM data_segments WHERE object_key<>''")
	if e != nil {
		return e
	}
	referenced := map[string]bool{}
	for rows.Next() {
		var k string
		if e = rows.Scan(&k); e != nil {
			rows.Close()
			return e
		}
		referenced[k] = true
	}
	rows.Close()
	orphan := func(k string, t time.Time) bool {
		return !referenced[k] && ownedKey.MatchString(k) && time.Since(t) > 24*time.Hour
	}
	if p.S3 != nil {
		for o := range p.S3.ListObjects(ctx, "candles", minio.ListObjectsOptions{Recursive: true}) {
			if o.Err != nil {
				return o.Err
			}
			if orphan(o.Key, o.LastModified) {
				if e = p.S3.RemoveObject(ctx, "candles", o.Key, minio.RemoveObjectOptions{}); e != nil {
					return e
				}
				r.Details = append(r.Details, "Removed unreferenced object "+o.Key)
			}
		}
		return nil
	}
	root := filepath.Join(p.Root, "objects")
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, e error) error {
		if errors.Is(e, fs.ErrNotExist) {
			return nil
		}
		if e != nil {
			return e
		}
		if d.IsDir() {
			return nil
		}
		key, _ := filepath.Rel(root, path)
		stat, e := d.Info()
		if e != nil {
			return e
		}
		if orphan(key, stat.ModTime()) {
			return os.Remove(path)
		}
		return nil
	})
}
