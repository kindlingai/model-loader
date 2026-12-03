package transfer

import (
	"context"
	"io"
	"sync"
	"time"
)

// rateBurst is the most bytes a Rate lets through ahead of its pace, and
// the most one read of a limited reader returns: one copy buffer.
const rateBurst = 1 << 20

// Rate caps the bytes per second a node reads from a kind of source, across
// every transfer that shares it: a token bucket that holds up to rateBurst
// bytes of unused allowance. A reader takes what it read from the bucket
// and, when that overdraws it, sleeps until the debt is paid; readers
// overdraw in turn, so each sleeps for the bytes ahead of its own and the
// shares come out about equal. A nil *Rate is no limit.
type Rate struct {
	mu     sync.Mutex
	rate   float64 // bytes per second
	tokens float64 // may go negative: bytes read ahead of the pace
	last   time.Time
	now    func() time.Time
	sleep  func(ctx context.Context, d time.Duration) error
}

// NewRate returns a Rate of bytesPerSecond, or nil, no limit, if that is
// not above zero.
func NewRate(bytesPerSecond int64) *Rate {
	if bytesPerSecond <= 0 {
		return nil
	}
	return &Rate{
		rate: float64(bytesPerSecond), tokens: rateBurst,
		now: time.Now, sleep: sleepCtx,
	}
}

// BytesPerSecond returns the cap, 0 for no limit.
func (r *Rate) BytesPerSecond() int64 {
	if r == nil {
		return 0
	}
	return int64(r.rate)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// reserve takes n bytes from the bucket and returns how long to wait
// before they are paid for.
func (r *Rate) reserve(n int) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	if !r.last.IsZero() {
		r.tokens = min(rateBurst, r.tokens+now.Sub(r.last).Seconds()*r.rate)
	}
	r.last = now
	r.tokens -= float64(n)
	if r.tokens >= 0 {
		return 0
	}
	return time.Duration(-r.tokens / r.rate * float64(time.Second))
}

// refund gives back n bytes a reader did not wait for.
func (r *Rate) refund(n int) {
	r.mu.Lock()
	r.tokens = min(rateBurst, r.tokens+float64(n))
	r.mu.Unlock()
}

// wait takes n bytes and sleeps until they are paid for, or ctx ends, in
// which case it gives them back.
func (r *Rate) wait(ctx context.Context, n int) error {
	d := r.reserve(n)
	if d <= 0 {
		return nil
	}
	if err := r.sleep(ctx, d); err != nil {
		r.refund(n)
		return err
	}
	return nil
}

// Reader returns rc with its reads held to r's pace until ctx ends. It
// adds no allocation per read. A nil r returns rc.
func (r *Rate) Reader(ctx context.Context, rc io.ReadCloser) io.ReadCloser {
	if r == nil {
		return rc
	}
	return &limited{ReadCloser: rc, r: r, ctx: ctx}
}

// limited is a reader that reads, then waits for what it read. Reading
// first and waiting after leaves the rest of the source's bytes in the
// network's buffers, so the sender slows to the pace too.
type limited struct {
	io.ReadCloser
	r   *Rate
	ctx context.Context
}

// Claims passes on the claims of the reader it wraps (see Claimer).
func (l *limited) Claims() ([]string, []string, bool) {
	if c, ok := l.ReadCloser.(Claimer); ok {
		return c.Claims()
	}
	return nil, nil, false
}

func (l *limited) Read(p []byte) (int, error) {
	if err := l.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := l.ReadCloser.Read(p[:min(len(p), rateBurst)])
	if n > 0 {
		if werr := l.r.wait(l.ctx, n); werr != nil && err == nil {
			err = werr
		}
	}
	return n, err
}
