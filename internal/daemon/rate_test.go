package daemon

import (
	"context"
	"testing"
	"time"

	"github.com/kindlingai/model-loader/internal/catalog"
	"github.com/kindlingai/model-loader/internal/store"
	"github.com/kindlingai/model-loader/internal/transfer"
)

// A root with an origin cap downloads no faster than it, across the files
// it fetches at once, and gets every byte.
func TestOriginRateCapsAWholePass(t *testing.T) {
	const mib = 1 << 20
	const rate = 4 * mib
	withChunk(t, mib)
	content := map[string][]byte{"a.bin": pattern(3*mib, 'a'), "b.bin": pattern(3*mib, 'b')}
	f := newPullFleet(t, content, &catalog.Selection{Wanted: []string{"glm"}})
	f.root.cfg.SegmentSize = mib
	f.root.originRate = transfer.NewRate(rate)
	start := time.Now()
	if err := f.root.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	took := time.Since(start)
	// 6 MiB, the first of it a burst: no sooner than (6-1)/4 s.
	if min := time.Duration(float64(5*mib) / rate * float64(time.Second)); took < min*9/10 {
		t.Fatalf("6 MiB came in %v at a %d MiB/s cap, want at least %v", took, rate/mib, min)
	}
	if took > 10*time.Second {
		t.Fatalf("6 MiB took %v at a %d MiB/s cap", took, rate/mib)
	}
	for path, c := range content {
		checkHeld(t, f.rootSt, path, c, []bool{true, true, true}, store.TrustManifest)
	}
}

// A peer with a peer cap copies no faster than it, from a root that holds
// the model, and the root's own pace is not the cap's.
func TestPeerRateCapsACopy(t *testing.T) {
	const mib = 1 << 20
	const rate = 4 * mib
	withChunk(t, mib)
	content := map[string][]byte{"a.bin": pattern(6*mib, 'a')}
	f := newPullFleet(t, content, &catalog.Selection{Wanted: []string{"glm"}})
	f.root.cfg.SegmentSize = mib
	if err := f.root.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	peer, st := f.peer(&catalog.Selection{Wanted: []string{"glm"}})
	peer.peerRate = transfer.NewRate(rate)
	start := time.Now()
	if err := peer.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	took := time.Since(start)
	if min := time.Duration(float64(5*mib) / rate * float64(time.Second)); took < min*9/10 {
		t.Fatalf("6 MiB copied in %v at a %d MiB/s cap, want at least %v", took, rate/mib, min)
	}
	checkHeld(t, st, "a.bin", content["a.bin"], []bool{true, true, true, true, true, true}, store.TrustManifest)
}
