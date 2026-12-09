package main

import (
	"flag"
	"io"
	"testing"
	"time"
)

// TestSnapshotCycleFlag pins the forms --expect-snapshot-cycle accepts. A plain
// duration must keep setting every channel: recorders pass one value today.
func TestSnapshotCycleFlag(t *testing.T) {
	for _, tc := range []struct {
		in        string
		all       time.Duration
		byChannel map[uint8]time.Duration
	}{
		{in: "11000ms", all: 11 * time.Second},
		{in: "1=15s,2=60s", byChannel: map[uint8]time.Duration{1: 15 * time.Second, 2: time.Minute}},
		{in: "11000ms, 2=60s", all: 11 * time.Second, byChannel: map[uint8]time.Duration{2: time.Minute}},
		{in: "0=1s,255=2s", byChannel: map[uint8]time.Duration{0: time.Second, 255: 2 * time.Second}},
	} {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		var f snapshotCycleFlag
		fs.Var(&f, "expect-snapshot-cycle", "")
		if err := fs.Parse([]string{"--expect-snapshot-cycle=" + tc.in}); err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if f.all != tc.all || len(f.byChannel) != len(tc.byChannel) {
			t.Errorf("%q: all %v by channel %v, want %v and %v", tc.in, f.all, f.byChannel, tc.all, tc.byChannel)
			continue
		}
		for ch, d := range tc.byChannel {
			if f.byChannel[ch] != d {
				t.Errorf("%q: channel %d %v, want %v", tc.in, ch, f.byChannel[ch], d)
			}
		}
	}
	for _, bad := range []string{"", "fast", "1=", "256=10s", "x=10s", "-1s", "1=-1s", "10s,11s", "1=10s,1=20s"} {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		var f snapshotCycleFlag
		fs.Var(&f, "expect-snapshot-cycle", "")
		if err := fs.Parse([]string{"--expect-snapshot-cycle=" + bad}); err == nil {
			t.Errorf("%q: accepted, want an error", bad)
		}
	}
}
