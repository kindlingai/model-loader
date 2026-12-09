// Command storefix writes a store with the Go package internal/store, and
// checks that the Go package reads a store the Rust port wrote and writes
// it back byte for byte.
//
// It is run from a module that holds a copy of internal/store (as package
// fixmod/store, with internal/xxh64 as fixmod/xxh64), since an internal
// package cannot be imported from outside its module:
//
//	go run ./cmd gen <dir>              # the fixture store
//	go run ./cmd check <rust-store> <scratch>
//
// The Rust test src/store/interop_test.rs builds the same store with the
// same operations and compares it to the fixture.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"fixmod/store"
)

const emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func sum(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func rep(c string) string { return strings.Repeat(c, 64) }

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// fixUsed sets every file's use times to fixed values, so the files do not
// depend on the clock.
func fixUsed(rs *store.RevisionState, m *store.Manifest) {
	for k, fm := range m.Files {
		fs := rs.FileState(fm)
		if fs.Used != nil {
			for c := range fs.Used {
				if fs.Used[c] != 0 {
					fs.Used[c] = int64(1700000000 + 100*k + c)
				}
			}
			rs.SetFileState(fs)
		}
	}
}

func gen(dir string) {
	s, err := store.Open(dir)
	must(err)
	cfg := []byte("{\"a\": 1}\n\n")
	big := store.FileManifest{Path: "config.json", Size: int64(len(cfg)), SHA256: sum(cfg), SegmentSize: store.DefaultSegmentSize, SegmentSHA256: []string{sum(cfg)}}
	hashless := store.FileManifest{Path: "model-00001.safetensors", Size: 3*store.DefaultSegmentSize + 5, SHA256: rep("f"), SegmentSize: store.DefaultSegmentSize}
	empty := store.FileManifest{Path: "a&b/<x>.txt", Size: 0, SHA256: emptySHA256}
	m1 := &store.Manifest{Model: "glm", Revision: "main", Commit: "0123456789abcdef0123456789abcdef01234567", Files: []store.FileManifest{big, hashless, empty}}
	must(m1.Validate())
	must(s.SaveManifest(m1))
	rs := store.NewRevisionState(m1)
	rs.LastSource = "peer:10.0.0.2:7762"
	rs.MarkSegment(big, 0, "", store.TrustManifest)
	rs.SetComplete(big)
	rs.MarkSegment(hashless, 0, rep("a"), store.TrustOrigin)
	rs.MarkSegment(hashless, 1, rep("b"), store.TrustManifest)
	rs.MarkSegment(hashless, 3, rep("d"), store.TrustOrigin)
	rs.SetTrust(hashless, 3, store.TrustRequester)
	rs.AddChecked(hashless, store.RangeCheck{Offset: 5, Length: 10, XXH64: 0xdeadbeef})
	rs.AddChecked(hashless, store.RangeCheck{Offset: 3 * store.DefaultSegmentSize, Length: 5, XXH64: 1})
	rs.SetComplete(empty)
	fixUsed(rs, m1)
	must(s.SaveState(rs))

	small := store.FileManifest{Path: "experts/w.k4", Size: 100 << 10, SHA256: rep("e"), SegmentSize: 4 << 10}
	m2 := &store.Manifest{Model: "glm", Revision: "refs/pr/1", Files: []store.FileManifest{small, big}}
	must(m2.Validate())
	must(s.SaveManifest(m2))
	rs2 := store.NewRevisionState(m2)
	for _, i := range []int{0, 1, 2, 7, 8, 24} {
		rs2.MarkSegment(small, i, "", store.TrustOrigin)
	}
	rs2.SetTrust(small, 8, store.TrustRequester)
	rs2.MarkSegment(small, 3, "", store.TrustManifest)
	rs2.DropSegment(small, 1)
	rs2.AddChecked(small, store.RangeCheck{Offset: 7 << 12, Length: 8 << 10, XXH64: 0x0123456789abcdef})
	rs2.MarkSegment(big, 0, "", store.TrustManifest)
	rs2.SetWholeFailed(big)
	fixUsed(rs2, m2)
	must(s.WriteSegmentHashes("glm", "refs/pr/1", small, 2, [][sha256.Size]byte{sha256.Sum256([]byte("2")), sha256.Sum256([]byte("3"))}))
	must(s.SaveState(rs2))

	m3 := &store.Manifest{Model: "empty", Revision: "v1"}
	must(s.SaveManifest(m3))
	must(s.SaveState(store.NewRevisionState(m3)))
}

var updatedAt = regexp.MustCompile(`"updated_at": ?"[^"]*"`)

func normal(b []byte) []byte {
	return updatedAt.ReplaceAll(b, []byte(`"updated_at":"-"`))
}

// check loads every revision of the Rust-written store at dir with the Go
// package, saves it again into scratch, and compares the files.
func check(dir, scratch string) {
	rust, err := store.Open(dir)
	must(err)
	out, err := store.Open(scratch)
	must(err)
	refs, err := rust.Revisions()
	must(err)
	if len(refs) == 0 {
		panic("no revisions")
	}
	bad := 0
	for _, ref := range refs {
		m, err := rust.LoadManifest(ref.Model, ref.Revision)
		must(err)
		must(m.Validate())
		rs, err := rust.LoadState(m)
		must(err)
		must(out.SaveManifest(m))
		must(out.SaveState(rs))
		for _, rel := range []string{
			filepath.Join("manifests", ref.Model, ref.Revision+".json"),
			filepath.Join("state", ref.Model, ref.Revision+".json"),
		} {
			a, err := os.ReadFile(filepath.Join(dir, rel))
			must(err)
			b, err := os.ReadFile(filepath.Join(scratch, rel))
			must(err)
			if !bytes.Equal(normal(a), normal(b)) {
				bad++
				fmt.Printf("DIFF %s\nrust: %s\ngo:   %s\n", rel, a, b)
			} else {
				fmt.Printf("ok   %s (%d bytes)\n", rel, len(a))
			}
		}
		for _, fm := range m.Files {
			fs := rs.FileState(fm)
			fmt.Printf("     %s@%s %s: complete=%v whole_failed=%v held=%v trust=%v sums=%v\n", ref.Model, ref.Revision, fm.Path,
				fs.Complete, fs.WholeFailed, store.Runs(fs.SegmentsDone), trusts(fs), rust.SegmentSums(ref.Model, ref.Revision, fm, 0, min(fm.NumSegments(), 4)))
		}
	}
	if bad > 0 {
		fmt.Printf("FAIL: %d files differ\n", bad)
		os.Exit(1)
	}
	fmt.Println("PASS")
}

func trusts(fs store.FileState) []string {
	var out []string
	for i := range fs.SegmentsDone {
		out = append(out, fs.TrustOf(i))
	}
	return out
}

func main() {
	switch {
	case len(os.Args) == 3 && os.Args[1] == "gen":
		gen(os.Args[2])
	case len(os.Args) == 4 && os.Args[1] == "check":
		check(os.Args[2], os.Args[3])
	default:
		fmt.Fprintln(os.Stderr, "usage: storefix gen <dir> | check <rust-store> <scratch>")
		os.Exit(2)
	}
}
