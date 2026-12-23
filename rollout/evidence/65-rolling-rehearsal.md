# Issue 65 rolling update and rollback rehearsal

[`65-rolling-rehearsal.json`](65-rolling-rehearsal.json) is the record that
`TestRollingRehearsal` wrote in
[run 51235819611](https://github.com/monstercameron/GoWebFrameWire/actions/runs/51235819611/job/158260019738)
at Wire commit `40fcf901c2067a75dfe3f5016ac6a5c8b27fe114`. Only a final newline
was added. The [rehearsal guide](../../interop/feed/rehearsal/README.md) explains
how to run it again.

## Tested versions

| Part | New deployment | Old deployment |
| --- | --- | --- |
| Wire | `v0.4.1-0.20261223031502-40fcf901c206` | v0.4.0 |
| Werks | v1.21.0 | v1.19.0 |
| Client build | `5f1f75aaadf2` | `3f1c0393d070` |

Both used Widgets v0.15.3, Go 1.28rc1, PostgreSQL 17.12 and Chrome
159.0.8154.58. The servers ran with the race detector on.

## Results

| Step | Observed |
| --- | --- |
| Roll A, then B | An approval prepared on old A was approved on old B. New A committed it and its reply was dropped. The retry on new B returned the stored result: 1 post, 1 event and 1 job. |
| Roll back | No schema change and no tab reloaded. The approval replayed its stored result. |
| End both notification listeners | No event was missed. The 2 s poll delivered them. |
| Kill one replica with SIGKILL | The ingress moved away because the instance was unreachable. One write was retried and created no duplicate. Another worker recovered the held job after 60 s, on lease generation 2, and wrote 1 summary. |
| Retire the old build | The tab showed the prompt, kept its draft and opened no more tunnels. The old build got HTTP 426 and none of its drafts were posted. |
| Account for everything | 734 writes were published with no duplicates. No data race was reported, no working database session remained and each instance exited with at most 2 goroutines. |

In all six drains the ingress moved away within 48 ms of the drain starting. The
instance exited 1.0 to 2.0 s after the drain started.

## Limits

- The app is the Werks feed proof with [Wire's patch](../../interop/feed/rehearsal/feedproof.patch),
  not an unmodified generated template.
- The ingress is a reference proxy inside the test. A managed ingress, more than
  two replicas and a schema change were not tested.
- The run shows behavior, not capacity. Load targets belong to
  [#63](https://github.com/monstercameron/GoWebFrameWire/issues/63).
- The full request and server trace is the run artifact
  `feed-proof-TestRollingRehearsal`, which GitHub deletes on 2027-03-23. The
  SHA-256 of its `rehearsal-trace.json` is
  `382e68544cef7c22c7ada723d89a160475e67c5d2adc03faac814c84d7b072ec`.
