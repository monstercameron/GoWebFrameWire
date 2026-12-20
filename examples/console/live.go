package console

import (
	"context"

	"github.com/monstercameron/GoWebFrameWerks/rpc"
	"github.com/monstercameron/GoWebFrameWerks/rx"
	"github.com/monstercameron/GoWebFrameWire/operator"
)

// LiveSnapshot subscribes to one application's operator status stream. The
// returned signal is cleared when the subscription ends, fails, is revoked, or
// receives a snapshot for another application. If ctx belongs to a Werks owner,
// disposing that owner cancels the subscription.
func LiveSnapshot(ctx context.Context, applicationID string) *rx.Signal[*operator.Snapshot] {
	snapshot := rx.New[*operator.Snapshot](nil)
	if ctx == nil || ctx.Err() != nil || applicationID == "" {
		return snapshot
	}

	streamCtx, cancel := context.WithCancel(ctx)
	// Context cancellation alone schedules OnDone asynchronously. Clear the
	// private view before returning control to a new owner or identity.
	clearView := func() {
		cancel()
		snapshot.Set(nil)
	}
	if owner, ok := rx.OwnerFromContext(ctx); ok {
		owner.OnCleanup(clearView)
	}

	stream := operator.Stream(rpc.NewRegistry())
	stream.SubscribeWith(
		streamCtx,
		struct{}{},
		func(next operator.Snapshot) {
			if streamCtx.Err() != nil {
				return
			}
			if next.ApplicationID != applicationID {
				clearView()
				return
			}
			snapshot.Set(&next)
			// Disposal can race the callback after the first context check.
			if streamCtx.Err() != nil {
				snapshot.Set(nil)
			}
		},
		func(error) { clearView() },
		rpc.SingleAttempt(),
		rpc.OnDone(func(rpc.StreamResult) { clearView() }),
	)
	return snapshot
}
