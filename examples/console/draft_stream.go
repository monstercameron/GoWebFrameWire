package console

import "github.com/monstercameron/GoWebFrameWerks/rpc"

// DraftEvent is one deterministic preview from the browser stream fixture.
type DraftEvent struct {
	Preview string `json:"preview"`
}

// DraftStream is the typed contract used by the browser interruption fixture.
var DraftStream = rpc.Stream[struct{}, DraftEvent](rpc.NewRegistry(), "draft.preview")
