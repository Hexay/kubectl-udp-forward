// Package relay runs inside the target pod's network namespace and dials each
// flow's UDP or TCP target from there.
package relay

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"time"
)

type Relay struct {
	Listener net.Listener
	// IdleExit stops the relay after this long with no flows, so the ephemeral
	// container terminates instead of lingering. Zero means never.
	IdleExit time.Duration
	// Drain keeps the relay serving after ctx ends (SIGTERM in a terminating
	// pod) until it has had no flows for this long, so a forwarder still on the
	// old pod can keep opening flows while it moves to a replacement. Zero
	// stops at once.
	Drain time.Duration
	Log   *slog.Logger
}

func (r *Relay) Serve(ctx context.Context) error {
	var (
		mu     sync.Mutex
		active int
		wait   = r.IdleExit
		idle   *time.Timer
		flows  sync.WaitGroup
	)
	stop := func() { r.Listener.Close() }
	// armIdle needs mu held and no active flows.
	armIdle := func() {
		switch {
		case wait <= 0:
		case idle == nil:
			idle = time.AfterFunc(wait, stop)
		default:
			idle.Reset(wait)
		}
	}
	armIdle()
	ctxStop := context.AfterFunc(ctx, func() {
		if r.Drain <= 0 {
			stop()
			return
		}
		mu.Lock()
		defer mu.Unlock()
		wait = r.Drain
		if active == 0 {
			armIdle()
		}
	})
	defer ctxStop()
	defer flows.Wait()

	for {
		conn, err := r.Listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		mu.Lock()
		active++
		if idle != nil {
			idle.Stop()
		}
		mu.Unlock()
		flows.Go(func() {
			if err := Handle(conn); err != nil {
				r.Log.Warn("flow ended", "remote", conn.RemoteAddr(), "err", err)
			}
			mu.Lock()
			active--
			if active == 0 {
				armIdle()
			}
			mu.Unlock()
		})
	}
}
