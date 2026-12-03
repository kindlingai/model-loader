package daemon

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/kindlingai/model-loader/internal/catalog"
	"github.com/kindlingai/model-loader/internal/store"
)

func TestChunkWorkers(t *testing.T) {
	for _, c := range []struct{ slots, files, want int }{
		{16, 652, 1}, // more files than slots: one chunk of each, in order
		{16, 16, 1},
		{16, 4, 4}, // few files share the slots
		{16, 5, 3},
		{16, 1, 16},
		{4, 0, 4},
		{1, 8, 1},
	} {
		if got := chunkWorkers(c.slots, c.files); got != c.want {
			t.Errorf("chunkWorkers(%d slots, %d files) = %d, want %d", c.slots, c.files, got, c.want)
		}
	}
}

// wholePass downloads files of chunks chunks each whole through a root
// with slots pull workers, and returns the most origin requests in flight
// for one file, and for all files.
func wholePass(t *testing.T, files, chunks, slots int) (perFile, all int) {
	t.Helper()
	const seg = 10
	withChunk(t, seg)
	content := map[string][]byte{}
	for i := range files {
		content[string(rune('a'+i))+".bin"] = pattern(chunks*seg, byte(i))
	}
	f := newPullFleet(t, content, &catalog.Selection{Wanted: []string{"glm"}})
	f.root.cfg.PullWorkers = slots
	var mu sync.Mutex
	in := map[string]int{}
	total := 0
	f.origin.onRange = func(path, _ string) {
		mu.Lock()
		in[path]++
		total++
		perFile, all = max(perFile, in[path]), max(all, total)
		mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		in[path]--
		total--
		mu.Unlock()
	}
	if err := f.root.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	for path, c := range content {
		held := make([]bool, chunks)
		for i := range held {
			held[i] = true
		}
		checkHeld(t, f.rootSt, path, c, held, store.TrustManifest)
	}
	return perFile, all
}

// A model of as many files as pull slots is fetched a chunk of each file
// at a time, so each file's segments arrive in order and its whole-file
// hash needs no reorder buffer.
func TestWholePassFetchesAFileInOrderWhenFilesFillTheSlots(t *testing.T) {
	perFile, all := wholePass(t, 4, 6, 2)
	if perFile != 1 {
		t.Errorf("%d requests for one file at once, want 1", perFile)
	}
	if all != 2 {
		t.Errorf("%d requests at once over all files, want 2 (the slots)", all)
	}
}

// A model of fewer files than slots fetches several chunks of a file at
// once, or the slots would sit idle.
func TestWholePassKeepsChunkWorkersWhenFilesAreFew(t *testing.T) {
	perFile, all := wholePass(t, 1, 6, 4)
	if perFile < 2 || all != perFile {
		t.Errorf("%d requests for the one file at once (%d over all), want several", perFile, all)
	}
}
