package meta

import (
	"fmt"
	"path"
	"testing"
	"time"
)

// Benchmark WriteBatch vs serial Write for a 30-slice pack across 30
// inodes (the npm-install shape) on sqlite3 and memkv.
func benchWriteBatchVsSerial(b *testing.B, driver, addr string) {
	var m Meta
	var err error
	switch driver {
	case "memkv":
		m, err = newKVMeta(driver, addr, testConfig())
	case "sqlite3":
		m, err = newSQLMeta(driver, addr, testConfig())
	}
	if err != nil {
		b.Fatal(err)
	}
	format := &Format{Name: "bench", UUID: "cccccccc-cccc-cccc-cccc-cccccccccccc",
		Storage: "file", BlockSize: 4096, Capacity: 1 << 30, Inodes: 1 << 24}
	_ = m.Init(format, true)
	_ = m.NewSession(true)
	defer m.CloseSession()
	ctx := Background()

	const N = 30
	b.Run("Serial", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			inos := make([]Ino, N)
			ids := make([]uint64, N)
			for j := 0; j < N; j++ {
				var attr Attr
				_ = m.Mknod(ctx, RootInode, fmt.Sprintf("s-%d-%d", i, j), TypeFile, 0644, 022, 0, "", &inos[j], &attr)
				_ = m.NewSlice(ctx, &ids[j])
			}
			b.StartTimer()
			for j := 0; j < N; j++ {
				_ = m.Write(ctx, inos[j], 0, 0, Slice{Id: ids[j], Size: 4096, Len: 4096}, time.Now())
			}
		}
	})
	b.Run("Batch", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			entries := make([]WriteBatchEntry, N)
			for j := 0; j < N; j++ {
				var ino Ino
				var id uint64
				var attr Attr
				_ = m.Mknod(ctx, RootInode, fmt.Sprintf("b-%d-%d", i, j), TypeFile, 0644, 022, 0, "", &ino, &attr)
				_ = m.NewSlice(ctx, &id)
				entries[j] = WriteBatchEntry{Inode: ino, Indx: 0, Off: 0,
					Slice: Slice{Id: id, Size: 4096, Len: 4096}, MtimeUnix: time.Now().Unix()}
			}
			b.StartTimer()
			_ = m.WriteBatch(ctx, entries)
		}
	})
}

func BenchmarkWriteBatch_SQL(b *testing.B) {
	benchWriteBatchVsSerial(b, "sqlite3", path.Join(b.TempDir(), "wb-bench.db"))
}
func BenchmarkWriteBatch_KV(b *testing.B) {
	benchWriteBatchVsSerial(b, "memkv", "jfs-wb-bench")
}
