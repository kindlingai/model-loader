package transfer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a Rate's clock: sleeping advances it, so a single reader's
// timing is exact and needs no real waiting.
func fakeClock(r *Rate) *time.Time {
	t := time.Unix(1000, 0)
	r.now = func() time.Time { return t }
	r.sleep = func(ctx context.Context, d time.Duration) error { t = t.Add(d); return ctx.Err() }
	return &t
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) { clear(p); return len(p), nil }
func (zeros) Close() error               { return nil }

func TestRatePacesAReader(t *testing.T) {
	const rate = 10 << 20
	r := NewRate(rate)
	now := fakeClock(r)
	start := *now
	rd := r.Reader(context.Background(), zeros{})
	buf := make([]byte, 1<<20)
	total := 0
	for total < 100<<20 {
		n, err := rd.Read(buf)
		if err != nil {
			t.Fatal(err)
		}
		total += n
	}
	// The first mebibyte is the burst; the rest is paced.
	want := time.Duration(float64(total-rateBurst) / rate * float64(time.Second))
	if got := now.Sub(start); got < want*99/100 || got > want*101/100 {
		t.Fatalf("%d bytes took %v at %d B/s, want about %v", total, got, rate, want)
	}
}

func TestRateIdleCreditIsOneBurst(t *testing.T) {
	r := NewRate(1 << 20)
	now := fakeClock(r)
	*now = now.Add(time.Hour) // a long idle spell saves up no more than a burst
	if d := r.reserve(rateBurst); d != 0 {
		t.Fatalf("a burst after idling waits %v, want none", d)
	}
	if d := r.reserve(rateBurst); d != time.Second {
		t.Fatalf("the next burst waits %v, want 1s", d)
	}
}

func TestRateOffIsNoLimit(t *testing.T) {
	if r := NewRate(0); r != nil {
		t.Fatal("NewRate(0) is a limit")
	}
	var r *Rate
	src := io.NopCloser(bytes.NewReader(make([]byte, 100)))
	if got := r.Reader(context.Background(), src); got != src {
		t.Fatal("a nil Rate wrapped the reader")
	}
	if r.BytesPerSecond() != 0 {
		t.Fatal("nil Rate has a cap")
	}
}

// Several readers at once share the pace, and each gets about its share.
func TestRateSharedAcrossReaders(t *testing.T) {
	const rate, readers = 20 << 20, 8
	const window = 600 * time.Millisecond
	r := NewRate(rate)
	ctx, cancel := context.WithTimeout(context.Background(), window)
	defer cancel()
	var total atomic.Int64
	got := make([]int64, readers)
	var wg sync.WaitGroup
	start := time.Now()
	for i := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rd := r.Reader(ctx, zeros{})
			buf := make([]byte, 256<<10)
			for {
				n, err := rd.Read(buf)
				if err != nil {
					return // the read the window cut off is not counted
				}
				total.Add(int64(n))
				got[i] += int64(n)
			}
		}()
	}
	wg.Wait()
	el := time.Since(start).Seconds()
	want := rate*el + rateBurst
	if f := float64(total.Load()); f > want*1.1 || f < rate*el*0.85 {
		t.Fatalf("%d readers read %.1f MiB in %.2fs, want about %.1f MiB (cap %d MiB/s)", readers, f/(1<<20), el, want/(1<<20), rate>>20)
	}
	for i, g := range got {
		if f := float64(g) / float64(total.Load()); f < 0.5/readers || f > 2.0/readers {
			t.Errorf("reader %d got %.0f%% of the bytes, want about %d%%", i, f*100, 100/readers)
		}
	}
}

// A reader waiting for the pace goes when its context ends, and gives
// back what it had taken.
func TestRateCancelUnblocksAWaitingReader(t *testing.T) {
	r := NewRate(1 << 10) // a mebibyte read at 1 KiB/s waits ~17 minutes
	ctx, cancel := context.WithCancel(context.Background())
	rd := r.Reader(ctx, zeros{})
	buf := make([]byte, 2*rateBurst)
	if _, err := rd.Read(buf); err != nil { // the burst
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := rd.Read(buf)
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Read = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a canceled reader is still waiting for the pace")
	}
	r.mu.Lock()
	tokens := r.tokens
	r.mu.Unlock()
	if tokens < -1 { // its debt was given back
		t.Fatalf("bucket at %.0f bytes after the cancel, want the canceled read's debt returned", tokens)
	}
}

// A limited reader keeps the claims of the reader under it, which FetchFile
// reads to decide how far to trust the bytes.
func TestRateReaderKeepsClaims(t *testing.T) {
	src := claimed{ReadCloser: io.NopCloser(bytes.NewReader(nil)), sums: []string{"s"}, trusts: []string{"t"}, origin: true}
	c, ok := NewRate(1<<20).Reader(context.Background(), src).(Claimer)
	if !ok {
		t.Fatal("not a Claimer")
	}
	if s, tr, o := c.Claims(); len(s) != 1 || len(tr) != 1 || !o {
		t.Fatalf("claims %v %v %v", s, tr, o)
	}
}
