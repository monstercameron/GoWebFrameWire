package loadref

import "testing"

func TestTimeLimitChecks(t *testing.T) {
	deadline := func(p DeadlineProbe) map[string]Status {
		c := deadlineCheck([]DeadlineProbe{{Instance: "a", EndedMS: 1905, DeadlineExceeded: true}, p})
		return map[string]Status{c.ID: c.Status}
	}
	idle := func(p IdleProbe) map[string]Status {
		good := IdleProbe{Instance: "a", StreamClosed: true, StreamClosedMS: 55010, SocketClosed: true, SocketClosedMS: 115010, ActiveKept: true}
		out := map[string]Status{}
		for _, c := range idleChecks([]IdleProbe{good, p}) {
			out[c.ID] = c.Status
		}
		return out
	}
	for _, tc := range []struct {
		name string
		got  map[string]Status
		want map[string]Status
	}{
		{"deadline at the limit", deadline(DeadlineProbe{EndedMS: 2000, DeadlineExceeded: true}), map[string]Status{"rpc_deadline": StatusPass}},
		{"deadline over the limit", deadline(DeadlineProbe{EndedMS: 2001, DeadlineExceeded: true}), map[string]Status{"rpc_deadline": StatusFail}},
		{"ended for another reason", deadline(DeadlineProbe{EndedMS: 10}), map[string]Status{"rpc_deadline": StatusFail}},
		{"idle at the limits", idle(IdleProbe{StreamClosed: true, StreamClosedMS: 60000, SocketClosed: true, SocketClosedMS: 120000, ActiveKept: true}), map[string]Status{"stream_idle": StatusPass, "socket_idle": StatusPass}},
		{"idle over the limits", idle(IdleProbe{StreamClosed: true, StreamClosedMS: 60001, SocketClosed: true, SocketClosedMS: 120001, ActiveKept: true}), map[string]Status{"stream_idle": StatusFail, "socket_idle": StatusFail}},
		{"never closed", idle(IdleProbe{ActiveKept: true}), map[string]Status{"stream_idle": StatusFail, "socket_idle": StatusFail}},
		{"closed too early", idle(IdleProbe{StreamClosed: true, StreamClosedMS: 100, SocketClosed: true, SocketClosedMS: 100, ActiveKept: true}), map[string]Status{"stream_idle": StatusFail, "socket_idle": StatusFail}},
		{"active stream closed", idle(IdleProbe{StreamClosed: true, StreamClosedMS: 55000, SocketClosed: true, SocketClosedMS: 115000}), map[string]Status{"stream_idle": StatusFail, "socket_idle": StatusPass}},
	} {
		for id, want := range tc.want {
			if tc.got[id] != want {
				t.Errorf("%s: %s = %s, want %s", tc.name, id, tc.got[id], want)
			}
		}
	}
	for _, c := range append(idleChecks(nil), deadlineCheck(nil)) {
		if c.Status != StatusMissing {
			t.Errorf("%s without a probe = %s, want missing", c.ID, c.Status)
		}
	}
}
