//go:build !js || !wasm

package tunnel

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
)

var (
	errCallTimeout = grpcws.NewStatus(grpcws.DeadlineExceeded, "call deadline exceeded")
	errStreamIdle  = grpcws.NewStatus(grpcws.DeadlineExceeded, "stream idle timeout")
)

// callLimits ends one upstream call at its total or idle limit.
type callLimits struct {
	cancel context.CancelCauseFunc
	idle   time.Duration
	total  *time.Timer
	quiet  *time.Timer
}

func newCallLimits(parent context.Context, total, idle time.Duration) (context.Context, *callLimits) {
	ctx, cancel := context.WithCancelCause(parent)
	l := &callLimits{cancel: cancel, idle: idle}
	if total > 0 {
		l.total = time.AfterFunc(total, func() { cancel(errCallTimeout) })
	}
	if idle > 0 {
		l.quiet = time.AfterFunc(idle, func() { cancel(errStreamIdle) })
	}
	return ctx, l
}

// touch records message bytes in either direction.
func (l *callLimits) touch() {
	if l.quiet != nil {
		l.quiet.Reset(l.idle)
	}
}

func (l *callLimits) stop() {
	for _, timer := range []*time.Timer{l.total, l.quiet} {
		if timer != nil {
			timer.Stop()
		}
	}
	l.cancel(nil)
}

// limitError returns the limit that ended ctx, or err if none did.
func limitError(ctx context.Context, err error) error {
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, errCallTimeout):
		return errCallTimeout
	case errors.Is(cause, errStreamIdle):
		return errStreamIdle
	}
	return err
}

type activeBody struct {
	io.ReadCloser
	limits *callLimits
}

func (b activeBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.limits.touch()
	}
	return n, err
}

// limitedBody applies the limits to a response until it is closed.
type limitedBody struct {
	activeBody
	ctx       context.Context
	stopClose func() bool
}

func limitResponse(ctx context.Context, resp *http.Response, l *callLimits) {
	inner := resp.Body
	resp.Body = &limitedBody{
		activeBody: activeBody{ReadCloser: inner, limits: l},
		ctx:        ctx,
		// Canceling the context does not wake a read while the request body is
		// blocked on flow control. Closing the response body does.
		stopClose: context.AfterFunc(ctx, func() { _ = inner.Close() }),
	}
}

func (b *limitedBody) Read(p []byte) (int, error) {
	n, err := b.activeBody.Read(p)
	if err != nil && err != io.EOF {
		err = limitError(b.ctx, err)
	}
	return n, err
}

func (b *limitedBody) Close() error {
	b.stopClose()
	b.limits.stop()
	return b.ReadCloser.Close()
}

type socketIdleKey struct{}

// socketIdle closes a socket that has had no open call for d. It counts calls
// rather than traffic, so keepalive pings do not hold a socket open.
type socketIdle struct {
	d         time.Duration
	mu        sync.Mutex
	active    int
	closed    bool
	timer     *time.Timer
	terminate func()
}

func newSocketIdle(d time.Duration, terminate func()) *socketIdle {
	s := &socketIdle{d: d, terminate: terminate}
	s.timer = time.AfterFunc(d, s.expire)
	return s
}

func (s *socketIdle) begin() bool {
	if s == nil {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.active++
	s.timer.Stop()
	return true
}

func (s *socketIdle) end() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active--; s.active == 0 && !s.closed {
		s.timer.Reset(s.d)
	}
}

func (s *socketIdle) expire() {
	s.mu.Lock()
	if s.active > 0 || s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	s.terminate()
}

func (s *socketIdle) stop() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	s.timer.Stop()
}
