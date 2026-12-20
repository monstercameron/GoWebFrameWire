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
	if ctx == nil || applicationID == "" {
		return snapshot
	}

	streamCtx, cancel := context.WithCancel(ctx)
	if owner, ok := rx.OwnerFromContext(ctx); ok {
		owner.OnCleanup(cancel)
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
				snapshot.Set(nil)
				cancel()
				return
			}
			copy := next
			snapshot.Set(&copy)
		},
		func(error) {
			snapshot.Set(nil)
			cancel()
		},
		rpc.SingleAttempt(),
		rpc.OnDone(func(rpc.StreamResult) {
			snapshot.Set(nil)
		}),
	)
	return snapshot
}
