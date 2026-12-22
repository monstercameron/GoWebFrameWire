//go:build !js || !wasm

package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/monstercameron/GoWebFrameWerks/rpc/grpcws"
	"github.com/monstercameron/GoWebFrameWire/internal/loadref"
)

const (
	// blockMethod is a routed read that never answers.
	blockMethod = "/loadref.Service/Block"
	// The configured limits sit just inside the budgets, which bound when the
	// client sees the call or socket end.
	callTimeout       = 1900 * time.Millisecond
	streamIdleTimeout = 55 * time.Second
	socketIdleTimeout = 115 * time.Second
	// idleProbeTime is how long an instance must stay up for the idle probe.
	idleProbeTime = 130 * time.Second
)

func openEcho(ctx context.Context, cl *grpcws.Client) (*grpcws.BidiStream[[]byte, []byte], error) {
	m, err := grpcws.NewMethod(method, grpcws.BidiStreamMode, rawCodec{}, rawCodec{})
	if err != nil {
		return nil, err
	}
	return grpcws.OpenBidiStreamMethod(ctx, cl, m)
}

func echoOnce(s *grpcws.BidiStream[[]byte, []byte]) error {
	if err := s.Send([]byte("probe")); err != nil {
		return err
	}
	_, err := s.Recv()
	return err
}

// deadlineProbe calls blockMethod without a client deadline.
func deadlineProbe(ctx context.Context, name, wsURL, origin string) loadref.DeadlineProbe {
	out := loadref.DeadlineProbe{Instance: name}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cl, err := grpcws.Dial(ctx, wsURL, grpcws.WithOrigin(origin))
	if err != nil {
		out.Detail = "dial: " + err.Error()
		return out
	}
	defer cl.Close()
	m, err := grpcws.NewMethod(blockMethod, grpcws.UnaryMode, rawCodec{}, rawCodec{})
	if err != nil {
		out.Detail = err.Error()
		return out
	}
	// Werks forwards a context deadline to the tunnel, so call without one.
	result := make(chan error, 1)
	started := time.Now()
	go func() {
		_, err := grpcws.UnaryMethod(context.WithoutCancel(ctx), cl, m, []byte("probe"))
		result <- err
	}()
	select {
	case err = <-result:
	case <-ctx.Done():
		err = ctx.Err()
	}
	out.EndedMS = ms(time.Since(started))
	st, ok := grpcws.FromError(err)
	out.DeadlineExceeded = ctx.Err() == nil && err != nil && ok && st.Code == grpcws.DeadlineExceeded
	out.Detail = fmt.Sprint(err)
	return out
}

// socketRelay forwards one TCP connection and reports when the far side closes
// it. The Werks client does not expose that moment.
type socketRelay struct {
	ln     net.Listener
	closed chan time.Time
}

func newSocketRelay(target string) (*socketRelay, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	r := &socketRelay{ln: ln, closed: make(chan time.Time, 1)}
	go func() {
		client, err := ln.Accept()
		if err != nil {
			return
		}
		defer client.Close()
		server, err := net.Dial("tcp", target)
		if err != nil {
			return
		}
		defer server.Close()
		go func() {
			_, _ = io.Copy(server, client)
			_ = server.Close()
		}()
		_, _ = io.Copy(client, server)
		r.closed <- time.Now()
	}()
	return r, nil
}

// idleProbe observes one quiet stream, one stream in use, and one socket whose
// only call has finished. It runs beside the workload on its own connections.
func idleProbe(ctx context.Context, name, wsURL, origin string) loadref.IdleProbe {
	out := loadref.IdleProbe{Instance: name}
	ctx, cancel := context.WithTimeout(ctx, idleProbeTime)
	defer cancel()
	var mu sync.Mutex
	note := func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		out.Detail += fmt.Sprintf(format, args...) + "; "
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		cl, err := grpcws.Dial(ctx, wsURL, grpcws.WithOrigin(origin))
		if err != nil {
			note("dial streams: %v", err)
			return
		}
		defer cl.Close()
		quiet, err := openEcho(ctx, cl)
		if err != nil {
			note("open quiet stream: %v", err)
			return
		}
		active, err := openEcho(ctx, cl)
		if err != nil {
			note("open active stream: %v", err)
			return
		}
		if err := echoOnce(quiet); err != nil {
			note("quiet stream: %v", err)
			return
		}
		started := time.Now()
		var streams sync.WaitGroup
		streams.Go(func() {
			_, err := quiet.Recv()
			st, ok := grpcws.FromError(err)
			out.StreamClosedMS = ms(time.Since(started))
			out.StreamClosed = ctx.Err() == nil && ok && st.Code == grpcws.DeadlineExceeded
			note("quiet stream ended: %v", err)
		})
		streams.Go(func() {
			for time.Since(started) < time.Duration(loadref.StreamIdleLimitMS)*time.Millisecond+15*time.Second {
				if err := echoOnce(active); err != nil {
					note("active stream: %v", err)
					return
				}
				if !sleepCtx(ctx, 5*time.Second) {
					return
				}
			}
			out.ActiveKept = true
		})
		streams.Wait()
	})
	wg.Go(func() {
		target, rest, _ := strings.Cut(strings.TrimPrefix(wsURL, "ws://"), "/")
		relay, err := newSocketRelay(target)
		if err != nil {
			note("relay: %v", err)
			return
		}
		defer relay.ln.Close()
		host := relay.ln.Addr().String()
		// Frequent pings show that they do not count as use.
		cl, err := grpcws.Dial(ctx, "ws://"+host+"/"+rest, grpcws.WithOrigin("http://"+host), grpcws.WithPingInterval(5*time.Second))
		if err != nil {
			note("dial idle socket: %v", err)
			return
		}
		defer cl.Close()
		s, err := openEcho(ctx, cl)
		if err == nil {
			err = echoOnce(s)
			_ = s.Close()
		}
		if err != nil {
			note("idle socket: %v", err)
			return
		}
		started := time.Now()
		select {
		case at := <-relay.closed:
			out.SocketClosedMS, out.SocketClosed = ms(at.Sub(started)), true
		case <-ctx.Done():
			out.SocketClosedMS = ms(time.Since(started))
			note("idle socket stayed open")
		}
	})
	wg.Wait()
	return out
}
