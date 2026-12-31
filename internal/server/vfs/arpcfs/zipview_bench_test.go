//go:build linux

package arpcfs

import (
	"errors"
	"io"
	"testing"
)

// Lookup hits zipAttr for every path in the mount, archives present or not.
func BenchmarkZipAttrNoArchives(b *testing.B) {
	fs := testFS()
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = fs.zipAttr("/data/a/b/c/d/e/f/g/file.txt")
	}
}

// Baseline: the pre-flag path, an RLock plus a per-component anchor probe.
func BenchmarkZipAttrNoArchivesLocked(b *testing.B) {
	fs := testFS()
	fs.zipActive.Store(true)
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = fs.zipAttr("/data/a/b/c/d/e/f/g/file.txt")
	}
}

func BenchmarkZipAttrNoArchivesParallel(b *testing.B) {
	fs := testFS()
	b.RunParallel(func(p *testing.PB) {
		for p.Next() {
			_, _, _ = fs.zipAttr("/data/a/b/c/d/e/f/g/file.txt")
		}
	})
}

func BenchmarkZipAttrNoArchivesLockedParallel(b *testing.B) {
	fs := testFS()
	fs.zipActive.Store(true)
	b.RunParallel(func(p *testing.PB) {
		for p.Next() {
			_, _, _ = fs.zipAttr("/data/a/b/c/d/e/f/g/file.txt")
		}
	})
}

func BenchmarkZipAttrMiss(b *testing.B) {
	fs := testFS(testOverlay(b, buildZipFiles(b, map[string][]byte{"x.txt": []byte("x")})))
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = fs.zipAttr("/data/a/b/c/d/e/f/g/file.txt")
	}
}

func BenchmarkZipAttrHit(b *testing.B) {
	fs := testFS(testOverlay(b, buildZipFiles(b, map[string][]byte{"dir/x.txt": []byte("x")})))
	b.ReportAllocs()
	for b.Loop() {
		if _, ok, _ := fs.zipAttr("/data/dir/x.txt"); !ok {
			b.Fatal("miss")
		}
	}
}

func BenchmarkZipDeflateRead(b *testing.B) {
	data := make([]byte, 64<<10)
	for i := range data {
		data[i] = byte(i*31 + i/256)
	}
	ov := testOverlay(b, buildZipFiles(b, map[string][]byte{"f.bin": data}))
	ent := &ov.entries[ov.byName["f.bin"]]
	buf := make([]byte, 64<<10)
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		zs := &zipFileState{ov: ov, ent: ent, uncomp: ent.uncompSize}
		for off := int64(0); off < ent.uncompSize; {
			n, err := zs.ReadAt(ctx, buf, off)
			off += int64(n)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				zs.close()
				b.Fatal(err)
			}
		}
		zs.close()
	}
}
