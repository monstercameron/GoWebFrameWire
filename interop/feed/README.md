# Feed qualification

These checks run the released Werks feed against one published Wire commit. The
[compatibility workflow](../../.github/workflows/compatibility.yml) runs all of
them on every pull request, with `GOWORK=off` and no local replacement.

| Check | What it runs |
| --- | --- |
| [`generated.sh`](generated.sh) | Generates the template with the released `fw`, passes `fw check` on the template's own pins, moves both Wire modules to the version under test and runs two race-built instances on PostgreSQL. The template's native client and Chromium post through them. It adds nothing to the generated source. |
| [`mismatch.sh`](mismatch.sh) | Changes one exported signature in Werks and one in Wire. The changed module must still compile and its consumer must fail. |
| [`rehearsal`](rehearsal/README.md) | The Werks feed proof with Wire's rolling update and rollback rehearsal added. |

`generated.sh` also breaks copies of the app and requires a refusal that names
the problem: a local replacement, a mismatched Wire or provider version, a
checked-in secret, an edited generated file and missing boot assets. No check
uses a model or a paid service.

`fw check` refuses a version that names no release, so it runs on the released
pins only. The commit under test is covered by `go vet`, `go test`, `fw build`
and the run itself.

The template has no MCP endpoint and no worker. The feed proof adds both by
hand, so only the proof covers them. See
[#60](https://github.com/monstercameron/GoWebFrameWire/issues/60).
