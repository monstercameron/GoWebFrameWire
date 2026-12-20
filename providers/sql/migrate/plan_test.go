package migrate

import (
	"errors"
	"testing"
)

func TestPlan(t *testing.T) {
	steps := []Step{
		{Version: 1, Name: "create_posts", SQL: "CREATE TABLE posts (id INTEGER)"},
		{Version: 2, Name: "add_title", SQL: "ALTER TABLE posts ADD title TEXT"},
	}
	ledger := []Entry{{Version: 1, Name: steps[0].Name, Checksum: steps[0].Checksum()}}

	tests := []struct {
		name    string
		steps   []Step
		applied []Entry
		want    []Step
		wantErr error
	}{
		{name: "pending suffix", steps: steps, applied: ledger, want: []Step{steps[1]}},
		{name: "repeat", steps: steps, applied: []Entry{
			{Version: 1, Name: steps[0].Name, Checksum: steps[0].Checksum()},
			{Version: 2, Name: steps[1].Name, Checksum: steps[1].Checksum()},
		}},
		{name: "changed checksum", steps: steps, applied: []Entry{{Version: 1, Name: steps[0].Name, Checksum: "changed"}}, wantErr: errChecksumChanged},
		{name: "missing version", steps: []Step{{Version: 1, Name: "first", SQL: "SELECT 1"}, {Version: 3, Name: "third", SQL: "SELECT 3"}}, wantErr: errInvalidVersion},
		{name: "duplicate name", steps: []Step{{Version: 1, Name: "same", SQL: "SELECT 1"}, {Version: 2, Name: "same", SQL: "SELECT 2"}}, wantErr: errInvalidName},
		{name: "dirty entry", steps: steps, applied: []Entry{{Version: 1, Name: steps[0].Name, Checksum: steps[0].Checksum(), Dirty: true}}, wantErr: errDirty},
		{name: "unordered ledger", steps: steps, applied: []Entry{{Version: 2, Name: steps[1].Name, Checksum: steps[1].Checksum()}}, wantErr: errLedgerOrder},
		{name: "changed name", steps: steps, applied: []Entry{{Version: 1, Name: "renamed", Checksum: steps[0].Checksum()}}, wantErr: errNameChanged},
		{name: "empty SQL", steps: []Step{{Version: 1, Name: "empty", SQL: " \n\t"}}, wantErr: errEmptySQL},
		{name: "invalid name", steps: []Step{{Version: 1, Name: "1st_step", SQL: "SELECT 1"}}, wantErr: errInvalidName},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Plan(tt.steps, tt.applied)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("got error %v, want %v", err, tt.wantErr)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("got %d pending steps, want %d", len(got), len(tt.want))
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("got step %+v, want %+v", got[i], tt.want[i])
				}
			}
		})
	}
}

func TestPlanReturnsIndependentPendingSlice(t *testing.T) {
	steps := []Step{{Version: 1, Name: "create_posts", SQL: "CREATE TABLE posts (id INTEGER)"}}
	got, err := Plan(steps, nil)
	if err != nil {
		t.Fatal(err)
	}
	got[0].Name = "changed"
	if steps[0].Name != "create_posts" {
		t.Fatalf("got source name %q, want %q", steps[0].Name, "create_posts")
	}
}

func TestStepChecksum(t *testing.T) {
	step := Step{SQL: "SELECT 1"}
	const want = "e004ebd5b5532a4b85984a62f8ad48a81aa3460c1ca07701f386135d72cdecf5"
	if got := step.Checksum(); got != want {
		t.Fatalf("got checksum %q, want %q", got, want)
	}
}
