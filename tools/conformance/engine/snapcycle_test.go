package engine

// snapcycle_test.go — SNAP.CYCLE_PERIOD and MBP.SNAP.CYCLE_PERIOD.
//
// Time is the Send Timestamp that each datagram carries. The tests set it
// explicitly, in seconds. No test reads the wall clock.

import (
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
	wb "github.com/malbeclabs/edge-feed-spec/tools/conformance/wire/wirebuild"
)

const (
	cycleCh   = uint8(1)
	cycleTest = 10 * time.Second
)

// cycleTape sends datagrams through one engine with a Sequence Number series per
// (source IP address, port) and a Flush after each one, so each datagram is
// classified in the order the test sends it.
type cycleTape struct {
	t     testing.TB
	e     *Engine
	ac    *allCapture
	feed  core.Feed
	magic uint16
	reset uint8
	seq   map[netip.Addr]map[core.Port]uint64
	snap  uint32 // the next Snapshot ID
	// hold keeps each datagram in its reorder buffer: sendFrom does not Flush.
	hold bool
	// base is the first Sequence Number of each series in the current era. The
	// first era starts at 1000: the capture joins a publisher that is already
	// running. newEra starts the next at 0, as a publisher restart does.
	base uint64
}

func newCycleTape(t testing.TB, feed core.Feed, cycle time.Duration) *cycleTape {
	ac := &allCapture{}
	e := New(Config{Feed: feed, ReorderWindow: 1, ExpectSnapshotCycle: cycle, SourceRegistry: stubRegistry{}}, ac)
	magic := wire.MagicMBP
	if feed == core.FeedMBO {
		magic = wire.MagicMBO
	}
	return &cycleTape{t: t, e: e, ac: ac, feed: feed, magic: magic, reset: 1,
		seq: map[netip.Addr]map[core.Port]uint64{}, snap: 1, base: 1000}
}

func secs(s float64) uint64 { return uint64(s * float64(time.Second)) }

func (c *cycleTape) sendFrom(src netip.Addr, port core.Port, raw func(seq uint64) []byte) {
	s := c.next(src, port)
	c.seq[src][port] = s + 1
	f, sf := wire.Decode(raw(s), c.magic)
	c.e.Process(src, f, port, sf)
	if !c.hold {
		c.e.Flush()
	}
}

// mktdata sends a market-data datagram with no messages at ts. It moves the
// mktdata series on.
func (c *cycleTape) mktdata(ts float64) {
	c.sendFrom(srcA, core.PortMktData, func(seq uint64) []byte {
		return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).Bytes()
	})
}

// mbpBegin and mbpEnd send the SnapshotBegin and the SnapshotEnd of one
// market-by-price group in two datagrams, so the groups of two publishers can
// interleave.
func (c *cycleTape) mbpBegin(src netip.Addr, ts float64, instrID, snapID uint32) {
	c.sendFrom(src, core.PortSnapshot, func(seq uint64) []byte {
		return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).
			MsgFlags(wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(instrID, 0, 0, snapID, 0, 0)).Bytes()
	})
}

func (c *cycleTape) mbpEnd(src netip.Addr, ts float64, instrID, snapID uint32) {
	c.sendFrom(src, core.PortSnapshot, func(seq uint64) []byte {
		return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).
			MsgFlags(wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(instrID, 0, snapID)).Bytes()
	})
}

// next returns the Sequence Number of the next datagram of the port.
func (c *cycleTape) next(src netip.Addr, port core.Port) uint64 {
	if c.seq[src] == nil {
		c.seq[src] = map[core.Port]uint64{}
	}
	if _, ok := c.seq[src][port]; !ok {
		c.seq[src][port] = c.base
	}
	return c.seq[src][port]
}

// skip loses the next datagram of the port: its Sequence Number is never sent.
func (c *cycleTape) skip(src netip.Addr, port core.Port) {
	c.seq[src][port] = c.next(src, port) + 1
}

// snapFrom sends one complete snapshot group of instrID, with no levels, at ts.
func (c *cycleTape) snapFrom(src netip.Addr, ts float64, instrID uint32, anchor uint64) {
	id := c.snap
	c.snap++
	c.sendFrom(src, core.PortSnapshot, func(seq uint64) []byte {
		f := wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq)
		if c.feed == core.FeedMBO {
			return f.Msg(wire.TypeSnapshotBegin, 36, func(b *wb.Body) {
				b.U32(instrID).U64(anchor).U32(0).U32(id).U32(0).Pad(8)
			}).Msg(wire.TypeSnapshotEnd, 20, func(b *wb.Body) {
				b.U32(instrID).U64(anchor).U32(id)
			}).Bytes()
		}
		return f.MsgFlags(wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(instrID, anchor, 0, id, 0, 0)).
			MsgFlags(wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(instrID, anchor, id)).Bytes()
	})
}

func (c *cycleTape) snapAt(ts float64, instrID uint32, anchor uint64) {
	c.snapFrom(srcA, ts, instrID, anchor)
}

// publish sends a ManifestSummary and one InstrumentDefinition for each id at
// ts, all tagged with manifestSeq. The channel freezes the set on the last one.
func (c *cycleTape) publish(ts float64, manifestSeq uint16, ids ...uint32) {
	c.publishFrom(srcA, ts, manifestSeq, ids...)
}

// publishFrom is publish from the publisher at src.
func (c *cycleTape) publishFrom(src netip.Addr, ts float64, manifestSeq uint16, ids ...uint32) {
	c.sendFrom(src, core.PortRefData, func(seq uint64) []byte {
		return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).
			Msg(wire.TypeManifest, 24, manifestBody(1, manifestSeq, uint32(len(ids)))).Bytes()
	})
	for _, id := range ids {
		c.sendFrom(src, core.PortRefData, func(seq uint64) []byte {
			return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).
				Msg(wire.TypeInstrumentDef, 130, instrDefTOBBody(id, manifestSeq)).Bytes()
		})
	}
	if !c.e.snapCycleOn() {
		return
	}
	s := c.e.snapCycleSets[refdataKey{src: src, ch: cycleCh}]
	if s == nil || s.cur == nil || s.cur.ids == nil {
		c.t.Fatalf("fixture: no published set after the refdata at %vs", ts)
	}
	for _, id := range ids {
		if _, ok := s.cur.ids[id]; !ok {
			c.t.Fatalf("fixture: instrument %d is not in the published set after the refdata at %vs", id, ts)
		}
	}
}

// instrReset sends an InstrumentReset of instrID on mktdata at ts, with the
// datagram's own Sequence Number as the new anchor. It returns that anchor.
func (c *cycleTape) instrReset(ts float64, instrID uint32) uint64 {
	anchor := c.next(srcA, core.PortMktData)
	c.sendFrom(srcA, core.PortMktData, func(seq uint64) []byte {
		return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).
			Msg(wire.TypeInstrReset, 28, func(b *wb.Body) {
				b.U32(instrID).U16(1).Pad(2).U64(seq).U64(0)
			}).Bytes()
	})
	return anchor
}

// newEra moves the tape to the next Reset Count. Each Sequence Number series
// restarts at 0.
func (c *cycleTape) newEra() {
	c.reset++
	c.base = 0
	c.seq = map[netip.Addr]map[core.Port]uint64{}
}

// end runs the end-of-run checks and returns the rule's findings.
func (c *cycleTape) end() []core.Finding {
	c.e.Flush()
	c.e.EndRun()
	rule := c.e.snapCycleRule()
	var out []core.Finding
	for _, f := range c.ac.findings {
		if f.RuleID == rule {
			out = append(out, f)
		}
	}
	return out
}

type cycleCounts struct {
	pass, viol, na int
	unver          map[string]int
}

func countCycle(t *testing.T, fs []core.Finding) cycleCounts {
	t.Helper()
	c := cycleCounts{unver: map[string]int{}}
	for _, f := range fs {
		switch f.Status {
		case core.Pass:
			c.pass++
		case core.Violation:
			c.viol++
			t.Logf("  violation: instrument %d: %s", f.InstrumentID, f.Detail)
		case core.Unverifiable:
			c.unver[f.Reason]++
			t.Logf("  unverifiable (%s): instrument %d: %s", f.Reason, f.InstrumentID, f.Detail)
		case core.NA:
			c.na++
		}
	}
	return c
}

// A publisher that snapshots each of three instruments every 9 s, against a 10 s
// cycle, passes every interval and leaves nothing unjudged.
func TestSnapCycleCompliantRoundRobinPasses(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2, 3)
	for i := 0; i < 10; i++ {
		base := float64(i) * 9
		c.snapAt(base+1, 1, uint64(i))
		c.snapAt(base+4, 2, uint64(i))
		c.snapAt(base+7, 3, uint64(i))
	}
	got := countCycle(t, c.end())
	if got.viol != 0 || len(got.unver) != 0 {
		t.Errorf("compliant round robin: %d violation(s), unverifiable %v; want none", got.viol, got.unver)
	}
	if got.pass != 27 { // 9 intervals for each of 3 instruments
		t.Errorf("compliant round robin: %d pass(es), want 27", got.pass)
	}
}

// A pass of 30 s against a 10 s cycle violates on every interval. The window
// opens with the refdata at 0 s, so the first snapshots of instruments 2 and 3,
// at 11 s and 21 s, are heads of 11 s and 21 s. The capture did not see the
// publisher start the era, so a head of the first set is judged against two
// cycles: 21 s violates, and 11 s is unverifiable, reason cold_start.
// Instrument 1's last snapshot at 91 s leaves a 20 s tail to the end at 111 s.
func TestSnapCycleSlowPassViolates(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2, 3)
	for i := 0; i < 4; i++ {
		base := float64(i) * 30
		c.snapAt(base+1, 1, uint64(i))
		c.snapAt(base+11, 2, uint64(i))
		c.snapAt(base+21, 3, uint64(i))
	}
	got := countCycle(t, c.end())
	if got.viol != 11 || got.pass != 0 {
		t.Errorf("30 s pass on a 10 s cycle: %d violation(s), %d pass(es); want 11 (9 intervals, 1 head, 1 tail) and 0",
			got.viol, got.pass)
	}
	if got.unver[core.ReasonColdStart] != 1 || len(got.unver) != 1 {
		t.Errorf("30 s pass on a 10 s cycle: unverifiable %v, want cold_start 1 (the 11 s head)", got.unver)
	}
}

// The case in edge-feed-spec#147: a pass longer than the whole capture. No
// instrument gets a second snapshot, so no interval ever closes. The open tails
// and the instruments never snapshotted carry the verdict.
func TestSnapCyclePassLongerThanCaptureViolatesOnTheTail(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2, 3, 4, 5, 6)
	// One instrument every 8 s: a full pass takes 48 s, the capture 40 s.
	for i := uint32(0); i < 5; i++ {
		c.snapAt(float64(i)*8+1, i+1, 1)
	}
	fs := c.end()
	got := countCycle(t, fs)
	if got.pass != 0 {
		t.Errorf("pass longer than the capture: %d pass(es), want 0", got.pass)
	}
	// The window is 0 s (the refdata) to 33 s. Heads, judged against two cycles
	// because the capture did not see the era start: 2 at 9 s, 3 at 17 s, 4 at
	// 25 s, 5 at 33 s; two violate, and 3 is unverifiable, reason cold_start.
	// Tails to 33 s: 1 at 32 s, 2 at 24 s, 3 at 16 s, 4 at 8 s; three violate.
	// Instrument 6 was never snapshotted in 33 s.
	want := map[uint32]int{1: 1, 2: 1, 3: 1, 4: 1, 5: 1, 6: 1}
	viol := map[uint32]int{}
	for _, f := range fs {
		if f.Status == core.Violation {
			viol[f.InstrumentID]++
		}
	}
	for id := uint32(1); id <= 6; id++ {
		if viol[id] != want[id] {
			t.Errorf("instrument %d: %d violation(s), want %d", id, viol[id], want[id])
		}
	}
	if got.unver[core.ReasonColdStart] != 1 || len(got.unver) != 1 {
		t.Errorf("pass longer than the capture: unverifiable %v, want cold_start 1 (instrument 3's head)", got.unver)
	}
}

// A window shorter than the cycle cannot show a pass: every instrument is
// unverifiable/insufficient_window, and nothing passes.
func TestSnapCycleShortWindowIsUnverifiable(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2, 3, 4)
	c.snapAt(1, 1, 1)
	c.snapAt(3, 2, 1)
	c.snapAt(5, 3, 1)
	got := countCycle(t, c.end())
	if got.pass != 0 || got.viol != 0 {
		t.Errorf("5 s window on a 10 s cycle: %d pass(es), %d violation(s); want 0 and 0", got.pass, got.viol)
	}
	if got.unver[core.ReasonInsufficientWindow] != 4 {
		t.Errorf("5 s window on a 10 s cycle: unverifiable %v, want insufficient_window for each of 4 instruments", got.unver)
	}
}

// The out-of-cycle recovery snapshot after InstrumentReset is not periodic. The
// interval from 0 s to 15 s violates; counting the recovery at 9 s would split it
// into two passes.
func TestSnapCycleRecoverySnapshotDoesNotCount(t *testing.T) {
	for _, feed := range []core.Feed{core.FeedMBP, core.FeedMBO} {
		t.Run(string(feed), func(t *testing.T) {
			c := newCycleTape(t, feed, cycleTest)
			c.publish(0, 1, 1)
			c.snapAt(0, 1, 0)
			anchor := c.instrReset(8, 1)
			c.snapAt(9, 1, anchor)
			c.snapAt(15, 1, anchor+5)
			got := countCycle(t, c.end())
			if got.viol != 1 || got.pass != 0 {
				t.Errorf("recovery snapshot inside a 15 s interval: %d violation(s), %d pass(es); want 1 and 0",
					got.viol, got.pass)
			}
		})
	}
}

// A Reset Count change starts a new window. The 15 s across the reset is not an
// interval: the new era's clock starts at its first datagram.
func TestSnapCycleEraChangeRestartsTheClock(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2)
	c.snapAt(0, 1, 1)
	c.snapAt(1, 2, 1)
	c.snapAt(5, 1, 2)
	c.snapAt(6, 2, 2)
	c.newEra()
	c.snapAt(19, 2, 1)
	c.snapAt(20, 1, 1)
	c.snapAt(25, 2, 2)
	c.snapAt(26, 1, 2)
	got := countCycle(t, c.end())
	if got.viol != 0 {
		t.Errorf("reset between two eras: %d violation(s), want 0", got.viol)
	}
	if got.pass != 4 {
		t.Errorf("reset between two eras: %d pass(es), want 4 (one for each instrument in each era)", got.pass)
	}
}

// An instrument that enters the published set mid-run starts its clock at its
// entry, not at the start of the window. Its limit is two cycles: the publisher
// "ensures the next snapshot cycle includes the new set" (Session Lifecycle, item
// 6), so a compliant publisher can finish the current cycle first.
func TestSnapCycleMidRunAdmission(t *testing.T) {
	run := func(t *testing.T, firstSnap float64) cycleCounts {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1)
		for ts := 1.0; ts <= 61; ts += 5 {
			c.snapAt(ts, 1, uint64(ts))
		}
		c.publish(20, 2, 1, 2)
		if firstSnap > 0 {
			for ts := firstSnap; ts <= 61; ts += 8 {
				c.snapAt(ts, 2, uint64(ts))
			}
		}
		return countCycle(t, c.end())
	}
	t.Run("snapshotted within a cycle of entry", func(t *testing.T) {
		if got := run(t, 27); got.viol != 0 {
			t.Errorf("first snapshot 7 s after entry: %d violation(s), want 0", got.viol)
		}
	})
	t.Run("snapshotted in the next cycle", func(t *testing.T) {
		if got := run(t, 35); got.viol != 0 {
			t.Errorf("first snapshot 15 s after entry, inside two cycles: %d violation(s), want 0", got.viol)
		}
	})
	t.Run("first snapshot late", func(t *testing.T) {
		if got := run(t, 45); got.viol != 1 {
			t.Errorf("first snapshot 25 s after entry, past two cycles: %d violation(s), want 1", got.viol)
		}
	})
	t.Run("never snapshotted", func(t *testing.T) {
		if got := run(t, 0); got.viol != 1 {
			t.Errorf("never snapshotted in the 41 s after entry: %d violation(s), want 1", got.viol)
		}
	})
}

// The publisher adds instrument 2 at 20 s, and the set freezes only at 42 s,
// when every definition of the new Manifest Seq is in. The publisher can
// snapshot 2 before the freeze. Those groups count: the head of 2 ends at its
// first group after the change, not at its first group after the freeze, and
// its intervals run from it: a 16 s interval between two groups before the
// freeze is a violation. A first group just inside two cycles of the change
// passes too. A first group past two cycles is still a violation. Instrument 9,
// snapshotted while the change waits and not in the new set, owes nothing.
func TestSnapCycleAdditionSnapshottedBeforeItsSetFreezes(t *testing.T) {
	for _, tc := range []struct {
		name        string
		first, step float64
		viol        int
	}{
		{"seconds after the change", 23, 8, 0},
		{"a long interval before the freeze", 23, 16, 1},
		{"just inside two cycles of the change", 39, 8, 0},
		{"after the freeze, past two cycles of the change", 47, 8, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCycleTape(t, core.FeedMBP, cycleTest)
			c.publish(0, 1, 1)
			for ts := 1.0; ts <= 71; ts += 5 {
				c.snapAt(ts, 1, uint64(ts))
			}
			c.publishPartial(20, 2, 2, 1)
			c.snapAt(25, 9, 25)
			for ts := tc.first; ts < 42; ts += tc.step {
				c.snapAt(ts, 2, uint64(ts))
			}
			c.publish(42, 2, 1, 2)
			for ts := 47.0; ts <= 71; ts += 8 {
				c.snapAt(ts, 2, uint64(ts))
			}
			fs := c.end()
			got := countCycle(t, fs)
			if got.viol != tc.viol {
				t.Errorf("instrument 2 first snapshotted %v s after the change: %d violation(s), want %d",
					tc.first-20, got.viol, tc.viol)
			}
			for _, f := range fs {
				if f.InstrumentID == 9 {
					t.Errorf("instrument 9, not in the new set: %v %s", f.Status, f.Detail)
				}
			}
		})
	}
}

// A second Manifest Seq at 30 s supersedes the change at 20 s before the set
// freezes at 52 s. Instrument 2 starts its clock at 30 s, the change that the
// freeze ends. Its group at 23 s came before that change and is discarded: the
// head runs from 30 s to its group at 45 s, within two cycles, and no interval
// runs from 23 s.
func TestSnapCycleSupersededChangeDiscardsItsGroups(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1)
	for ts := 1.0; ts <= 81; ts += 5 {
		c.snapAt(ts, 1, uint64(ts))
	}
	c.publishPartial(20, 2, 2, 1)
	c.snapAt(23, 2, 23)
	c.publishPartial(30, 3, 2, 1)
	c.snapAt(45, 2, 45)
	c.publish(52, 3, 1, 2)
	for ts := 53.0; ts <= 81; ts += 8 {
		c.snapAt(ts, 2, uint64(ts))
	}
	if got := countCycle(t, c.end()); got.viol != 0 {
		t.Errorf("instrument 2 first snapshotted 15 s after the change that froze: %d violation(s), want 0", got.viol)
	}
}

// The groups of an instrument outside the set are kept only while a set change
// waits for its freeze, and the freeze takes them all. With no change waiting,
// 100 groups of instrument 3 keep nothing. After the freeze that ends a change,
// nothing is kept either.
func TestSnapCycleKeepsGroupsOnlyWhileAChangeWaits(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	// early judges the waiting groups, as a freeze does, and counts the kept ones.
	early := func() int {
		pt := c.e.ports[instanceKey{src: srcA, port: core.PortSnapshot, ch: cycleCh}]
		if pt == nil || pt.snapCycle == nil {
			t.Fatal("fixture: no snapshot cycle state")
		}
		c.e.snapCycleDrain(pt, pt.snapCycle, cycleCh, true)
		return len(pt.snapCycle.early)
	}
	c.publish(0, 1, 1)
	for i := range 100 {
		c.snapAt(1+0.1*float64(i), 3, uint64(i))
	}
	if n := early(); n != 0 {
		t.Errorf("no change waits: %d group(s) kept, want 0", n)
	}
	c.publishPartial(20, 2, 2, 1)
	c.snapAt(21, 2, 21)
	c.snapAt(22, 3, 22)
	if n := early(); n != 2 {
		t.Errorf("a change waits: %d group(s) kept, want 2", n)
	}
	c.publish(30, 2, 1, 2)
	c.snapAt(31, 3, 31)
	if n := early(); n != 0 {
		t.Errorf("after the freeze: %d group(s) kept, want 0", n)
	}
}

// withSnapEarlyLimit sets maxSnapEarly for one test.
func withSnapEarlyLimit(t *testing.T, n int) {
	t.Helper()
	old := maxSnapEarly
	maxSnapEarly = n
	t.Cleanup(func() { maxSnapEarly = old })
}

// A change adds instruments 2, 3 and 4 at 20 s, and the set freezes at 42 s.
// Each is snapshotted at 21, 29 and 37 s, and the engine keeps only 4 groups:
// 2, 3 and 4 at 21 s, and 2 at 29 s. Past that it keeps the latest group of
// each instrument, at 37 s. The span to it can hold a group that the engine
// did not keep: for 3 and 4, 16 s from 21 s to 37 s is unverifiable, reason
// truncated, not a violation. For 2, 8 s from 29 s to 37 s is within the
// cycle. The spans after 37 s are judged in full: 2 is not snapshotted from
// 45 s to 61 s, which is a violation.
func TestSnapCycleGroupsPastTheKeepLimitAreTruncated(t *testing.T) {
	withSnapEarlyLimit(t, 4)
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1)
	for ts := 1.0; ts <= 71; ts += 5 {
		c.snapAt(ts, 1, uint64(ts))
	}
	c.publishPartial(20, 2, 4, 1)
	for _, ts := range []float64{21, 29, 37} {
		for id := uint32(2); id <= 4; id++ {
			c.snapAt(ts, id, uint64(ts))
		}
	}
	c.publish(42, 2, 1, 2, 3, 4)
	c.snapAt(45, 2, 45)
	c.snapAt(61, 2, 61)
	for _, ts := range []float64{45, 53, 61, 69} {
		c.snapAt(ts, 3, uint64(ts))
		c.snapAt(ts, 4, uint64(ts))
	}
	got := countCycle(t, c.end())
	if got.viol != 1 {
		t.Errorf("%d violation(s), want 1: instrument 2 from 45 s to 61 s", got.viol)
	}
	if n := got.unver[core.ReasonTruncated]; n != 2 {
		t.Errorf("%d truncated, want 2: instruments 3 and 4 from 21 s to 37 s", n)
	}
}

// The engine keeps 1 group, of instrument 3 at 21 s. Instrument 2 has one
// group, at 22 s, past the bound, and none after it. The group at 22 s is the
// latest of 2, and every group after it is seen, so the 68 s from it to the end
// of the window is a violation, not truncated.
func TestSnapCycleGroupPastTheKeepLimitStartsAJudgedSpan(t *testing.T) {
	withSnapEarlyLimit(t, 1)
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1)
	for ts := 1.0; ts <= 90; ts += 5 {
		c.snapAt(ts, 1, uint64(ts))
	}
	c.publishPartial(20, 2, 3, 1)
	c.snapAt(21, 3, 21)
	c.snapAt(22, 2, 22)
	c.publish(30, 2, 1, 2, 3)
	for ts := 29.0; ts <= 90; ts += 8 {
		c.snapAt(ts, 3, uint64(ts))
	}
	c.snapAt(90, 1, 90)
	var viol []string
	got := countCycle(t, c.end())
	for _, f := range c.ac.findings {
		if f.RuleID == c.e.snapCycleRule() && f.Status == core.Violation {
			viol = append(viol, fmt.Sprint(f.InstrumentID))
		}
	}
	if got.viol != 1 || len(viol) != 1 || viol[0] != "2" {
		t.Errorf("violations on %v, want one on instrument 2", viol)
	}
	if n := got.unver[core.ReasonTruncated]; n != 0 {
		t.Errorf("%d truncated, want 0", n)
	}
}

// Loss on the snapshot port between the two ends of a long interval, or after
// the last snapshot of a long tail, makes the verdict unverifiable/loss: the lost
// datagram can have carried the snapshot that was due.
func TestSnapCycleLossIsUnverifiable(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2)
	c.snapAt(0, 1, 1)
	c.snapAt(1, 2, 1)
	c.skip(srcA, core.PortSnapshot)
	c.snapAt(20, 1, 2) // 20 s interval across the gap
	c.snapAt(30, 1, 3) // instrument 2's tail is 29 s, across the gap
	got := countCycle(t, c.end())
	if got.viol != 0 {
		t.Errorf("long interval and tail across a lost datagram: %d violation(s), want 0", got.viol)
	}
	if got.unver[core.ReasonLoss] != 2 {
		t.Errorf("long interval and tail across a lost datagram: unverifiable %v, want 2 loss", got.unver)
	}
	if got.pass != 1 { // 20 s -> 30 s, after the gap
		t.Errorf("interval after the gap: %d pass(es), want 1", got.pass)
	}
}

// Without --expect-snapshot-cycle the rule is not evaluated.
func TestSnapCycleOffWithoutTheFlag(t *testing.T) {
	for _, feed := range []core.Feed{core.FeedMBP, core.FeedMBO} {
		t.Run(string(feed), func(t *testing.T) {
			c := newCycleTape(t, feed, 0)
			c.publish(0, 1, 1, 2)
			c.snapAt(0, 1, 1)
			c.snapAt(30, 1, 2)
			c.snapAt(60, 1, 3)
			c.e.Flush()
			c.e.EndRun()
			for _, f := range c.ac.findings {
				if f.RuleID == "SNAP.CYCLE_PERIOD" || f.RuleID == "MBP.SNAP.CYCLE_PERIOD" {
					t.Errorf("rule ran without the flag: %s %v %s", f.RuleID, f.Status, f.Detail)
				}
			}
			if n := len(c.e.SnapshotPasses()); n != 0 {
				t.Errorf("SnapshotPasses without the flag: %d instance(s), want 0", n)
			}
		})
	}
}

// With no published set, an interval between two periodic snapshots is still
// judged, but a long tail is unverifiable/cold_start: the instrument may have
// left the set.
func TestSnapCycleWithoutAPublishedSet(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.snapAt(0, 1, 1)
	c.snapAt(0.5, 2, 1)
	c.snapAt(20, 1, 2)
	c.snapAt(25, 1, 3)
	got := countCycle(t, c.end())
	if got.viol != 1 || got.pass != 1 {
		t.Errorf("no published set: %d violation(s), %d pass(es); want 1 (0 s -> 20 s) and 1 (20 s -> 25 s)", got.viol, got.pass)
	}
	// One for the instance (the set is unknown) and one for instrument 2's tail.
	if got.unver[core.ReasonColdStart] != 2 {
		t.Errorf("no published set: unverifiable %v, want 2 cold_start", got.unver)
	}
}

// Each channel instance runs its own round robin. Two publishers that each
// snapshot an instrument every 20 s, offset by 10 s, look like a 10 s cycle when
// merged. Each one violates.
func TestSnapCycleIsJudgedPerChannelInstance(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1)
	for i := 0; i < 3; i++ {
		base := float64(i) * 20
		c.snapFrom(srcA, base, 1, uint64(i))
		c.snapFrom(srcB, base+10, 1, uint64(i))
	}
	fs := c.end()
	byAddr := map[netip.Addr]int{}
	for _, f := range fs {
		if f.Status == core.Violation {
			byAddr[f.SourceAddr]++
		}
		if f.Status == core.Pass {
			t.Errorf("pass on %v: %s", f.SourceAddr, f.Detail)
		}
	}
	if byAddr[srcA] != 2 || byAddr[srcB] != 2 {
		t.Errorf("violations by address: %v, want 2 on each of %v and %v", byAddr, srcA, srcB)
	}
}

// SnapshotPasses reports the intervals without loss of each instance.
func TestSnapshotPassesObservesEachInstance(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1)
	for _, ts := range []float64{0, 4, 10, 30} { // 4 s, 6 s, 20 s
		c.snapAt(ts, 1, uint64(ts))
	}
	c.end()
	got := c.e.SnapshotPasses()
	if len(got) != 1 {
		t.Fatalf("SnapshotPasses: %d instance(s), want 1", len(got))
	}
	p := got[0]
	if p.SourceAddr != srcA || p.ChannelID != cycleCh || p.Intervals != 3 ||
		p.P50 != 6*time.Second || p.Max != 20*time.Second {
		t.Errorf("SnapshotPasses: %+v, want %v channel %d, 3 intervals, p50 6s, max 20s", p, srcA, cycleCh)
	}
}

// The sampler keeps its bound and an exact max past it.
func TestPassSamplerIsBounded(t *testing.T) {
	var p passSampler
	for i := 1; i <= 3*maxPassSamples; i++ {
		p.add(time.Duration(i) * time.Millisecond)
	}
	if len(p.samples) > maxPassSamples {
		t.Errorf("samples: %d, want at most %d", len(p.samples), maxPassSamples)
	}
	if p.n != 3*maxPassSamples || p.max != time.Duration(3*maxPassSamples)*time.Millisecond {
		t.Errorf("n %d max %v, want %d and %v", p.n, p.max, 3*maxPassSamples, time.Duration(3*maxPassSamples)*time.Millisecond)
	}
	mid := time.Duration(3*maxPassSamples/2) * time.Millisecond
	if d := p.p50() - mid; d < -300*time.Millisecond || d > 300*time.Millisecond {
		t.Errorf("p50 %v, want about %v", p.p50(), mid)
	}
}

// A round robin whose intervals repeat in a fixed pattern: the median of every
// interval is 20 s. A sampler that keeps every k-th interval reads one phase of
// the pattern, here the 1 s one.
func TestPassSamplerRepeatingPattern(t *testing.T) {
	pattern := []time.Duration{time.Second, 20 * time.Second, 20 * time.Second, 20 * time.Second}
	run := func() *passSampler {
		var p passSampler
		for range maxPassSamples {
			for _, d := range pattern {
				p.add(d)
			}
		}
		return &p
	}
	p := run()
	if got := p.p50(); got != 20*time.Second {
		t.Errorf("p50 %v, want 20s", got)
	}
	if p.max != 20*time.Second || p.n != uint64(len(pattern)*maxPassSamples) {
		t.Errorf("max %v n %d, want 20s and %d", p.max, p.n, len(pattern)*maxPassSamples)
	}
	// One input gives one report.
	if q := run(); !slices.Equal(p.samples, q.samples) {
		t.Errorf("two runs on one input kept different samples")
	}
}

// The market-by-order rule reads the same clock from that feed's snapshot
// groups: a 5 s interval passes, a 20 s interval violates.
func TestSnapCycleMarketByOrder(t *testing.T) {
	c := newCycleTape(t, core.FeedMBO, cycleTest)
	c.publish(0, 1, 1)
	c.snapAt(0, 1, 1)
	c.snapAt(5, 1, 2)
	c.snapAt(25, 1, 3)
	fs := c.end()
	got := countCycle(t, fs)
	if got.pass != 1 || got.viol != 1 || len(got.unver) != 0 {
		t.Errorf("mbo: %d pass(es), %d violation(s), unverifiable %v; want 1, 1, none", got.pass, got.viol, got.unver)
	}
	for _, f := range fs {
		if f.RuleID != "SNAP.CYCLE_PERIOD" || f.Severity != core.Must || f.SourceAddr != srcA {
			t.Errorf("mbo finding: rule %s severity %v address %v, want SNAP.CYCLE_PERIOD must %v",
				f.RuleID, f.Severity, f.SourceAddr, srcA)
		}
	}
}

// The snapshot port sends one pass at 0-2 s and then stops. The publisher's
// refdata keeps running to 900 s. The window is the publisher's, so each tail is
// about 900 s.
func TestSnapCycleStalledSnapshotPortViolates(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2, 3)
	c.snapAt(0, 1, 1)
	c.snapAt(1, 2, 1)
	c.snapAt(2, 3, 1)
	for ts := 10.0; ts <= 900; ts += 10 {
		c.publish(ts, 1, 1, 2, 3)
	}
	got := countCycle(t, c.end())
	if got.viol != 3 || got.pass != 0 || len(got.unver) != 0 {
		t.Errorf("stalled snapshot port: %d violation(s), %d pass(es), unverifiable %v; want 3 tails, 0, none",
			got.viol, got.pass, got.unver)
	}
}

// Compliant to 300 s, then the snapshot port stops while the refdata runs to
// 900 s. The passes before the stop stay; each tail after it violates.
func TestSnapCycleSnapshotPortStopsMidRun(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2, 3)
	for i := 0; i < 33; i++ {
		b := float64(i) * 9
		c.snapAt(b+1, 1, uint64(i))
		c.snapAt(b+4, 2, uint64(i))
		c.snapAt(b+7, 3, uint64(i))
	}
	for ts := 300.0; ts <= 900; ts += 10 {
		c.publish(ts, 1, 1, 2, 3)
	}
	got := countCycle(t, c.end())
	if got.viol != 3 || got.pass != 96 {
		t.Errorf("snapshot port silent for 600 s: %d violation(s), %d pass(es); want 3 tails and 96", got.viol, got.pass)
	}
}

// Instrument 2 is not snapshotted from 5 s until it leaves the published set at
// 80 s. Its tail is judged to the set change: 75 s on a 10 s cycle.
func TestSnapCycleRemovedInstrumentIsJudgedToTheChange(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2)
	c.snapAt(5, 2, 1)
	for ts := 1.0; ts < 100; ts += 5 {
		c.snapAt(ts, 1, uint64(ts))
		if ts == 76 {
			c.publish(80, 2, 1)
		}
	}
	var viol []core.Finding
	for _, f := range c.end() {
		if f.InstrumentID == 2 {
			if f.Status != core.Violation {
				t.Errorf("instrument 2: %v %s, want only a violation", f.Status, f.Detail)
				continue
			}
			viol = append(viol, f)
		}
	}
	if len(viol) != 1 {
		t.Fatalf("instrument 2: %d violation(s), want 1 for the 75 s before it left the set", len(viol))
	}
	if !strings.Contains(viol[0].Detail, "1m15s") || !strings.Contains(viol[0].Detail, "left the published set") {
		t.Errorf("instrument 2: detail %q, want the 75 s tail to the set change", viol[0].Detail)
	}
}

// An instrument that leaves the set within a cycle of its last snapshot owes
// nothing more, and gets no violation.
func TestSnapCycleRemovedInstrumentWithinTheCycle(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2)
	for ts := 1.0; ts < 100; ts += 5 {
		c.snapAt(ts, 1, uint64(ts))
		if ts < 40 {
			c.snapAt(ts+1, 2, uint64(ts))
		}
		if ts == 41 {
			c.publish(42, 2, 1)
		}
	}
	got := countCycle(t, c.end())
	if got.viol != 0 {
		t.Errorf("removal 6 s after the last snapshot: %d violation(s), want 0", got.viol)
	}
}

// Each channel gets its own period. A 30 s pass passes on channel 1, which is
// given 60 s, and violates on channel 2, which takes the 10 s default.
func TestSnapCyclePeriodPerChannel(t *testing.T) {
	ac := &allCapture{}
	e := New(Config{Feed: core.FeedMBP, ReorderWindow: 1, SourceRegistry: stubRegistry{},
		ExpectSnapshotCycle:          cycleTest,
		ExpectSnapshotCycleByChannel: map[uint8]time.Duration{1: 60 * time.Second}}, ac)
	seq := map[uint8]uint64{}
	for i := 0; i < 4; i++ {
		ts := uint64(i) * 30 * uint64(time.Second)
		for _, ch := range []uint8{1, 2} {
			raw := wb.Frame(wire.MagicMBP).Channel(ch).ResetCount(1).SendTS(ts).Seq(seq[ch]).
				MsgFlags(wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(7, uint64(i), 0, uint32(i+1), 0, 0)).
				MsgFlags(wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(7, uint64(i), uint32(i+1))).Bytes()
			seq[ch]++
			f, sf := wire.Decode(raw, wire.MagicMBP)
			e.Process(srcA, f, core.PortSnapshot, sf)
			e.Flush()
		}
	}
	e.EndRun()
	viol := map[uint8]int{}
	pass := map[uint8]int{}
	for _, f := range ac.findings {
		if f.RuleID != "MBP.SNAP.CYCLE_PERIOD" {
			continue
		}
		switch f.Status {
		case core.Violation:
			viol[f.ChannelID]++
		case core.Pass:
			pass[f.ChannelID]++
		}
	}
	if viol[1] != 0 || pass[1] != 3 {
		t.Errorf("channel 1 (60 s): %d violation(s), %d pass(es); want 0 and 3", viol[1], pass[1])
	}
	if viol[2] != 3 || pass[2] != 0 {
		t.Errorf("channel 2 (10 s default): %d violation(s), %d pass(es); want 3 and 0", viol[2], pass[2])
	}
}

// A channel that the flag gives no period, with no default, is not judged.
func TestSnapCycleChannelWithoutAPeriodIsNotJudged(t *testing.T) {
	cfg := Config{Feed: core.FeedMBP, ExpectSnapshotCycleByChannel: map[uint8]time.Duration{2: cycleTest}}
	if !cfg.Configured("MBP.SNAP.CYCLE_PERIOD") {
		t.Fatal("a period for one channel must configure the rule")
	}
	if got := cfg.SnapshotCycle(1); got != 0 {
		t.Errorf("channel 1: period %v, want 0 (not judged)", got)
	}
	c := newCycleTape(t, core.FeedMBP, 0)
	c.e.cfg = cfg
	c.e.cfg.ReorderWindow = 1
	c.snapAt(0, 1, 1)
	c.snapAt(30, 1, 2)
	if fs := c.end(); len(fs) != 0 {
		t.Errorf("channel 1 with no period: %d finding(s), want 0", len(fs))
	}
}

// Two publishers on one channel each freeze their own set. The set of one does
// not replace the set the other's snapshot port is judged against.
func TestSnapCycleSetIsKeyedByPublisher(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2)
	// srcB publishes a set without instrument 2, after srcA froze its own.
	c.sendFrom(srcB, core.PortRefData, func(seq uint64) []byte {
		return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(1)).Seq(seq).
			Msg(wire.TypeManifest, 24, manifestBody(1, 1, 1)).Bytes()
	})
	c.sendFrom(srcB, core.PortRefData, func(seq uint64) []byte {
		return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(1)).Seq(seq).
			Msg(wire.TypeInstrumentDef, 130, instrDefTOBBody(1, 1)).Bytes()
	})
	if s := c.e.snapCycleSets[refdataKey{src: srcB, ch: cycleCh}]; s == nil || s.cur == nil || len(s.cur.ids) != 1 {
		t.Fatalf("fixture: srcB has no one-instrument set")
	}
	// srcA snapshots only instrument 1, for 40 s: instrument 2 is in srcA's set.
	for ts := 2.0; ts <= 40; ts += 5 {
		c.snapAt(ts, 1, uint64(ts))
	}
	var viol2 int
	for _, f := range c.end() {
		if f.InstrumentID == 2 && f.Status == core.Violation && f.SourceAddr == srcA {
			viol2++
		}
	}
	if viol2 != 1 {
		t.Errorf("srcA's instrument 2, never snapshotted: %d violation(s), want 1", viol2)
	}
}

// A violation says what to do next.
func TestSnapCycleViolationNamesTheNextStep(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1)
	c.snapAt(0, 1, 1)
	c.snapAt(30, 1, 2)
	for _, f := range c.end() {
		if f.Status == core.Violation && !strings.Contains(f.Detail, "raise the snapshot rate of channel 1") {
			t.Errorf("violation detail %q does not name the next step", f.Detail)
		}
	}
}

// Two publishers on one channel interleave multi-datagram groups: A's Begin, B's
// Begin, A's End, B's End. Each publisher's group is its own, so every group
// completes and every interval passes.
func TestSnapCycleInterleavedGroupsFromTwoPublishers(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2)
	id := uint32(1)
	for i := 0; i < 8; i++ {
		ts := float64(i) * 4
		a, b := uint32(1+i%2), uint32(2-i%2)
		c.mbpBegin(srcA, ts, a, id)
		c.mbpBegin(srcB, ts, b, id+1)
		c.mbpEnd(srcA, ts+0.5, a, id)
		c.mbpEnd(srcB, ts+0.5, b, id+1)
		id += 2
	}
	got := countCycle(t, c.end())
	if got.viol != 0 || len(got.unver) != 0 {
		t.Errorf("interleaved groups: %d violation(s), unverifiable %v; want none", got.viol, got.unver)
	}
	if got.pass != 12 { // 3 intervals of 8 s for each of 2 instruments, on each publisher
		t.Errorf("interleaved groups: %d pass(es), want 12", got.pass)
	}
}

// The mktdata and snapshot ports have their own reorder buffers, so a recovery
// snapshot can complete before its InstrumentReset is classified. The verdict
// waits until mktdata reaches the snapshot's Anchor Seq: the 0 s to 15 s interval
// violates, and the recovery at 9 s does not split it into two passes.
func TestSnapCycleRecoveryBeforeItsReset(t *testing.T) {
	for _, feed := range []core.Feed{core.FeedMBP, core.FeedMBO} {
		t.Run(string(feed), func(t *testing.T) {
			c := newCycleTape(t, feed, cycleTest)
			c.publish(0, 1, 1)
			c.mktdata(0)
			b := c.base
			c.snapAt(0, 1, b)
			// The recovery snapshot, anchored at the next mktdata Sequence
			// Number, is classified before the reset that names it.
			c.snapAt(9, 1, b+1)
			if a := c.instrReset(8.5, 1); a != b+1 {
				t.Fatalf("fixture: reset anchor %d, want %d", a, b+1)
			}
			c.mktdata(15)
			c.snapAt(15, 1, b+2)
			got := countCycle(t, c.end())
			if got.viol != 1 || got.pass != 0 {
				t.Errorf("recovery before its reset: %d violation(s), %d pass(es); want 1 and 0", got.viol, got.pass)
			}
		})
	}
}

// An InstrumentReset before the snapshot port's first datagram still marks its
// recovery snapshot. The recovery at 1 s and the first periodic snapshot at 6 s
// are not an interval.
func TestSnapCycleResetBeforeTheFirstSnapshot(t *testing.T) {
	for _, feed := range []core.Feed{core.FeedMBP, core.FeedMBO} {
		t.Run(string(feed), func(t *testing.T) {
			c := newCycleTape(t, feed, cycleTest)
			c.publish(0, 1, 1)
			anchor := c.instrReset(1, 1)
			c.snapAt(1, 1, anchor)
			c.mktdata(6)
			c.snapAt(6, 1, anchor+1)
			got := countCycle(t, c.end())
			if got.pass != 0 || got.viol != 0 {
				t.Errorf("recovery then one periodic snapshot: %d pass(es), %d violation(s); want 0 and 0", got.pass, got.viol)
			}
			if got.unver[core.ReasonInsufficientWindow] != 1 {
				t.Errorf("one periodic snapshot in a 6 s window: unverifiable %v, want 1 insufficient_window", got.unver)
			}
			if ps := c.e.SnapshotPasses(); len(ps) != 0 {
				t.Errorf("pass time: %+v, want none (no periodic interval)", ps)
			}
		})
	}
}

// Both ends of a 15 s interval arrive before the capture admits a drop, and the
// second is still in its reorder buffer then. The drop is after the interval, so
// the interval is a violation, not unverifiable/capture_loss.
func TestSnapCycleCaptureLossAfterTheInterval(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1)
	c.e.cfg.ReorderWindow = 8
	c.hold = true
	c.snapAt(0, 1, 0)
	c.snapAt(15, 1, 1)
	c.e.ObserveCaptureLoss(1)
	c.hold = false
	got := countCycle(t, c.end())
	if got.viol != 1 || len(got.unver) != 0 {
		t.Errorf("drop after both ends: %d violation(s), unverifiable %v; want 1 and none", got.viol, got.unver)
	}
}

// An instrument that a set change adds at 20 s starts its clock there. Loss on
// the snapshot port at 10 s is before that, so it does not stop the verdict on
// its late head or on an instrument never snapshotted.
func TestSnapCycleLossBeforeAdmission(t *testing.T) {
	run := func(t *testing.T, firstSnap float64) cycleCounts {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1)
		for ts := 1.0; ts <= 61; ts += 5 {
			if ts == 11 {
				c.skip(srcA, core.PortSnapshot)
			}
			c.snapAt(ts, 1, uint64(ts))
		}
		c.publish(20, 2, 1, 2)
		if firstSnap > 0 {
			for ts := firstSnap; ts <= 61; ts += 8 {
				c.snapAt(ts, 2, uint64(ts))
			}
		}
		return countCycle(t, c.end())
	}
	t.Run("first snapshot late", func(t *testing.T) {
		if got := run(t, 45); got.viol != 1 || len(got.unver) != 0 {
			t.Errorf("first snapshot 25 s after entry: %d violation(s), unverifiable %v; want 1 and none", got.viol, got.unver)
		}
	})
	t.Run("never snapshotted", func(t *testing.T) {
		if got := run(t, 0); got.viol != 1 || len(got.unver) != 0 {
			t.Errorf("never snapshotted after entry: %d violation(s), unverifiable %v; want 1 and none", got.viol, got.unver)
		}
	})
}

// An instrument outside the known published set owes no periodic snapshot, so
// its snapshots start no clock: a 30 s gap between them is not a violation.
func TestSnapCycleInstrumentOutsideTheSet(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1)
	for ts := 0.0; ts <= 40; ts += 5 {
		c.snapAt(ts, 1, uint64(ts))
	}
	c.snapAt(1, 3, 1)
	c.snapAt(31, 3, 2)
	for _, f := range c.end() {
		if f.InstrumentID == 3 {
			t.Errorf("instrument 3, outside the set: %v %s", f.Status, f.Detail)
		}
	}
}

// The published set belongs to its era. A new era with no captured reference
// data does not read the old era's set: instrument 2, never snapshotted in the
// new era, is not known to be in its set.
func TestSnapCycleSetDoesNotOutliveItsEra(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2)
	c.snapAt(1, 1, 1)
	c.snapAt(2, 2, 1)
	c.newEra()
	for ts := 10.0; ts <= 40; ts += 5 {
		c.snapAt(ts, 1, uint64(ts))
	}
	fs := c.end()
	var cold int
	for _, f := range fs {
		if f.InstrumentID == 2 && f.Status == core.Violation {
			t.Errorf("instrument 2 in the new era: violation %s", f.Detail)
		}
		if f.Status == core.Unverifiable && f.Reason == core.ReasonColdStart && f.InstrumentID == 0 {
			cold++
		}
	}
	if cold != 1 {
		t.Errorf("new era with no reference data: %d cold_start finding(s), want 1", cold)
	}
}

// A set whose reference-data state the engine dropped no longer applies.
func TestSnapCycleSetIsDroppedWithItsState(t *testing.T) {
	c := newCycleTape(t, core.FeedMBP, cycleTest)
	c.publish(0, 1, 1, 2)
	c.snapAt(1, 1, 1)
	k := refdataKey{src: srcA, ch: cycleCh}
	c.e.refdata.drop(k)
	if _, ok := c.e.snapCycleSets[k]; ok {
		t.Errorf("set kept after its reference-data state was dropped")
	}
	if _, ok := c.e.snapCycleLatest[cycleCh]; ok {
		t.Errorf("channel still names the dropped set as its latest")
	}
}

// A snapshot port that sends no datagram in an era has no snapshot-port state,
// but the publisher's other ports show the era. Each instrument of its published
// set was never snapshotted in the publisher's window.
func TestSnapCycleSilentSnapshotPort(t *testing.T) {
	t.Run("silent after a restart", func(t *testing.T) {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1, 2, 3)
		for ts := 0.0; ts <= 100; ts += 3 {
			c.mktdata(ts)
			c.snapAt(ts, uint32(int(ts/3)%3)+1, c.seq[srcA][core.PortMktData]-1)
		}
		c.newEra()
		c.publish(101, 1, 1, 2, 3)
		for ts := 101.0; ts <= 900; ts += 10 {
			c.mktdata(ts)
		}
		got := countCycle(t, c.end())
		if got.viol != 3 {
			t.Errorf("snapshot port silent for 800 s: %d violation(s), want 3 (one per instrument)", got.viol)
		}
		if got.pass == 0 {
			t.Errorf("compliant first era: no pass")
		}
	})
	t.Run("silent for the whole run", func(t *testing.T) {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1, 2, 3)
		for ts := 0.0; ts <= 100; ts += 10 {
			c.mktdata(ts)
		}
		if got := countCycle(t, c.end()); got.viol != 3 {
			t.Errorf("no snapshot datagram in the run: %d violation(s), want 3", got.viol)
		}
	})
	t.Run("window within the cycle", func(t *testing.T) {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1, 2)
		c.mktdata(5)
		got := countCycle(t, c.end())
		if got.viol != 0 || got.unver[core.ReasonInsufficientWindow] != 2 {
			t.Errorf("5 s window: %d violation(s), unverifiable %v; want 0 and 2 insufficient_window", got.viol, got.unver)
		}
	})
	t.Run("no published set", func(t *testing.T) {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		for ts := 0.0; ts <= 100; ts += 10 {
			c.mktdata(ts)
		}
		got := countCycle(t, c.end())
		if got.viol != 0 || got.unver[core.ReasonColdStart] != 1 {
			t.Errorf("no refdata: %d violation(s), unverifiable %v; want 0 and 1 cold_start", got.viol, got.unver)
		}
	})
	t.Run("no snapshot port bound", func(t *testing.T) {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.e.cfg.NoSnapshotPort = true
		c.publish(0, 1, 1, 2, 3)
		for ts := 0.0; ts <= 100; ts += 10 {
			c.mktdata(ts)
		}
		if fs := c.end(); len(fs) != 0 {
			t.Errorf("no snapshot port bound: %d finding(s), want 0", len(fs))
		}
	})
}

// A loss-free stretch longer than the cycle shows the violation by itself. One
// admitted capture drop at 600 s cannot explain a 600 s tail: 300 s to 600 s has
// no loss. A sequence gap inside a 60 s interval leaves 29 s with no loss.
func TestSnapCycleLossFreeStretchViolates(t *testing.T) {
	t.Run("capture drop in a long tail", func(t *testing.T) {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1)
		for ts := 0.0; ts <= 300; ts += 5 {
			c.mktdata(ts)
			c.snapAt(ts, 1, c.seq[srcA][core.PortMktData]-1)
		}
		for ts := 305.0; ts <= 900; ts += 5 {
			if ts == 600 {
				c.e.ObserveCaptureLoss(1)
			}
			c.mktdata(ts)
		}
		got := countCycle(t, c.end())
		if got.viol != 1 || len(got.unver) != 0 {
			t.Errorf("600 s tail with one drop at 600 s: %d violation(s), unverifiable %v; want 1 and none", got.viol, got.unver)
		}
	})
	t.Run("sequence gap in a long interval", func(t *testing.T) {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1, 2)
		c.snapAt(0, 1, 1)
		for ts := 0.5; ts < 60; ts += 4 {
			if ts == 32.5 {
				c.skip(srcA, core.PortSnapshot)
			}
			c.snapAt(ts, 2, 1)
		}
		c.snapAt(60, 1, 2)
		var viol, unver int
		for _, f := range c.end() {
			if f.InstrumentID != 1 {
				continue
			}
			switch f.Status {
			case core.Violation:
				viol++
			case core.Unverifiable:
				unver++
			}
		}
		if viol != 1 || unver != 0 {
			t.Errorf("60 s interval with a gap at about 30 s: %d violation(s), %d unverifiable; want 1 and 0", viol, unver)
		}
	})
	t.Run("short stretches stay unverifiable", func(t *testing.T) {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1)
		c.snapAt(0, 1, 1)
		c.skip(srcA, core.PortSnapshot)
		c.snapAt(15, 1, 2)
		got := countCycle(t, c.end())
		if got.viol != 0 || got.unver[core.ReasonLoss] != 1 {
			t.Errorf("15 s interval with a gap across it: %d violation(s), unverifiable %v; want 0 and 1 loss", got.viol, got.unver)
		}
	})
}

// A publisher restarts at 100 s. Its reference data comes first, and its
// snapshot loop starts at 105 s, finishes the first cycle in 6 s, then runs a
// compliant 9 s cycle. No cycle is longer than 10 s. An era that starts in the
// capture gives its first set two cycles, so the 11 s head of instrument 3 is
// not a violation. A first snapshot past two cycles still is.
func TestSnapCycleRestartFirstCycleAfterRefdata(t *testing.T) {
	run := func(t *testing.T, loopStart float64) cycleCounts {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1, 2, 3)
		for i := 0; i < 11; i++ {
			b := float64(i) * 9
			c.snapAt(b+1, 1, uint64(i))
			c.snapAt(b+4, 2, uint64(i))
			c.snapAt(b+7, 3, uint64(i))
		}
		c.newEra()
		c.publish(100, 1, 1, 2, 3)
		for i := 0; i < 10; i++ {
			b := loopStart + float64(i)*9
			c.snapAt(b, 1, uint64(i))
			c.snapAt(b+3, 2, uint64(i))
			c.snapAt(b+6, 3, uint64(i))
		}
		return countCycle(t, c.end())
	}
	t.Run("loop starts 5 s after the restart", func(t *testing.T) {
		if got := run(t, 105); got.viol != 0 {
			t.Errorf("compliant restart: %d violation(s), want 0", got.viol)
		}
	})
	t.Run("loop starts 25 s after the restart", func(t *testing.T) {
		// Heads of 25 s, 28 s and 31 s, each past two cycles.
		if got := run(t, 125); got.viol != 3 {
			t.Errorf("late first cycle after a restart: %d violation(s), want 3", got.viol)
		}
	})
}

// The cost of one snapshot group must not grow with the capture drops of the
// era. Each drop gives the era one more capture gap.
func BenchmarkSnapCycleSnapshotAfterDrops(b *testing.B) {
	for _, drops := range []int{0, 1100} {
		b.Run(fmt.Sprintf("drops=%d", drops), func(b *testing.B) {
			c := newCycleTape(b, core.FeedMBP, cycleTest)
			c.publish(0, 1, 1, 2, 3, 4)
			ts := 1.0
			for range drops {
				c.e.ObserveCaptureLoss(1)
				c.mktdata(ts)
				ts += 0.01
			}
			// mktdata goes on, so each group is judged when it completes.
			c.mktdata(ts)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				c.snapAt(ts, uint32(i%4)+1, 0)
				ts += 0.5
			}
		})
	}
}

// More than maxSnapStamps capture drops in one era must not hide a later
// violation. 1,100 drops come before 1,100 s, the snapshot port stops at
// 1,200 s, and mktdata goes on to 2,000 s: the 800 s tail is a violation.
func TestSnapCycleManyCaptureDrops(t *testing.T) {
	for _, drops := range []int{1000, 1100} {
		t.Run(fmt.Sprintf("drops=%d", drops), func(t *testing.T) {
			c := newCycleTape(t, core.FeedMBP, cycleTest)
			c.publish(0, 1, 1)
			for i := 0; i < 1200; i++ {
				if i < drops {
					c.e.ObserveCaptureLoss(1)
				}
				c.mktdata(float64(i))
				if i%5 == 0 {
					c.snapAt(float64(i), 1, c.next(srcA, core.PortMktData)-1)
				}
			}
			for ts := 1200.0; ts <= 2000; ts += 5 {
				c.mktdata(ts)
			}
			got := countCycle(t, c.end())
			if got.viol != 1 || len(got.unver) != 0 {
				t.Errorf("%d drops, then an 800 s tail: %d violation(s), unverifiable %v; want 1 and none", drops, got.viol, got.unver)
			}
		})
	}
}

// The work for one snapshot group does not grow with the capture drops of the
// era: after 1,100 drops a group allocates about what it does with none.
func TestSnapCycleCostDoesNotGrowWithDrops(t *testing.T) {
	allocs := func(drops int) float64 {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1, 2, 3, 4)
		ts := 1.0
		for range drops {
			c.e.ObserveCaptureLoss(1)
			c.mktdata(ts)
			ts += 0.01
		}
		c.mktdata(ts)
		i := 0
		return testing.AllocsPerRun(200, func() {
			c.snapAt(ts, uint32(i%4)+1, 0)
			ts += 0.5
			i++
		})
	}
	clean, lossy := allocs(0), allocs(1100)
	if lossy > clean+2 {
		t.Errorf("allocations per snapshot group: %v with no drop, %v after 1,100 drops", clean, lossy)
	}
}

// The capture can see an era start that is the first era it sees for the
// publisher: a new publisher, or one that took over on a new address. Its
// Sequence Numbers start at 0, and its first set gets two cycles, as after a
// restart. A loop that starts too late still violates.
func TestSnapCycleFirstStartInTheCapture(t *testing.T) {
	loop := func(c *cycleTape, src netip.Addr, start float64) {
		for i := 0; i < 10; i++ {
			b := start + float64(i)*9
			c.snapFrom(src, b, 1, uint64(i))
			c.snapFrom(src, b+3, 2, uint64(i))
			c.snapFrom(src, b+6, 3, uint64(i))
		}
	}
	violations := func(fs []core.Finding, src netip.Addr) int {
		n := 0
		for _, f := range fs {
			if f.Status == core.Violation && f.SourceAddr == src {
				n++
			}
		}
		return n
	}
	for _, tc := range []struct {
		start float64
		want  int
	}{{105, 0}, {125, 3}} {
		t.Run(fmt.Sprintf("new publisher, loop at %vs", tc.start), func(t *testing.T) {
			c := newCycleTape(t, core.FeedMBP, cycleTest)
			c.base = 0
			c.publish(100, 1, 1, 2, 3)
			loop(c, srcA, tc.start)
			if got := violations(c.end(), srcA); got != tc.want {
				t.Errorf("first start: %d violation(s), want %d", got, tc.want)
			}
		})
		t.Run(fmt.Sprintf("failover to a new address, loop at %vs", tc.start), func(t *testing.T) {
			c := newCycleTape(t, core.FeedMBP, cycleTest)
			c.publish(0, 1, 1, 2, 3)
			loop(c, srcA, 1)
			c.base = 0
			c.publishFrom(srcB, 100, 1, 1, 2, 3)
			loop(c, srcB, tc.start)
			if got := violations(c.end(), srcB); got != tc.want {
				t.Errorf("failover: %d violation(s), want %d", got, tc.want)
			}
		})
	}
}

// A silent era is judged on its own set, also after later restarts replaced
// that set: 3 violations, never cold_start.
func TestSnapCycleSilentEraBeforeRestarts(t *testing.T) {
	for _, restarts := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("restarts=%d", restarts), func(t *testing.T) {
			c := newCycleTape(t, core.FeedMBP, cycleTest)
			c.publish(0, 1, 1, 2, 3)
			for ts := 0.0; ts <= 300; ts += 10 {
				c.mktdata(ts)
			}
			at := 400.0
			for range restarts {
				c.newEra()
				c.publish(at, 1, 1, 2, 3)
				for i := 0; i < 4; i++ {
					b := at + 1 + float64(i)*9
					c.mktdata(b)
					c.snapAt(b, 1, uint64(i))
					c.snapAt(b+3, 2, uint64(i))
					c.snapAt(b+6, 3, uint64(i))
				}
				at += 100
			}
			got := countCycle(t, c.end())
			if got.viol != 3 || got.unver[core.ReasonColdStart] != 0 {
				t.Errorf("dead snapshot port, then %d restart(s): %d violation(s), unverifiable %v; want 3 and no cold_start",
					restarts, got.viol, got.unver)
			}
		})
	}
}

// A long silence early in the era stays a violation however many gaps come
// later. Instrument 1 gets snapshots at 1 s and 5 s, then no more. There is one
// gap at 8 s, no loss to 500 s, then a gap every 2 s. Past maxSnapGaps a merge of
// the two oldest gaps covered the loss-free stretch from 8 s to 500 s, and the
// violation became unverifiable. A merge of the shortest stretch keeps it.
func TestSnapCycleEarlySilenceSurvivesManyLaterGaps(t *testing.T) {
	for _, kind := range []string{"sequence", "capture"} {
		for _, later := range []int{1000, 1100} {
			t.Run(fmt.Sprintf("%s/later=%d", kind, later), func(t *testing.T) {
				c := newCycleTape(t, core.FeedMBP, cycleTest)
				c.publish(0, 1, 1, 2)
				lose := func() {
					if kind == "sequence" {
						c.skip(srcA, core.PortSnapshot)
					} else {
						c.e.ObserveCaptureLoss(1)
					}
				}
				c.snapAt(1, 1, 1)
				c.snapAt(5, 1, 1)
				// Instrument 2 carries the snapshot port, every 1 s. A loss every
				// 2 s leaves a 1 s loss-free stretch between two gaps, so the gaps
				// stay apart and count toward maxSnapGaps.
				end := 500 + 2*later
				for ts := 0; ts <= end+2; ts++ {
					if ts == 8 || (ts >= 500 && ts < end && ts%2 == 0) {
						lose()
					}
					c.mktdata(float64(ts))
					c.snapAt(float64(ts), 2, 1)
				}
				var viol, unver int
				for _, f := range c.end() {
					if f.InstrumentID != 1 {
						continue
					}
					switch f.Status {
					case core.Violation:
						viol++
					case core.Unverifiable:
						unver++
						t.Logf("  unverifiable (%s): %s", f.Reason, f.Detail)
					}
				}
				if viol != 1 || unver != 0 {
					t.Errorf("a 492 s loss-free silence before %d later gaps: %d violation(s), %d unverifiable; want 1 and 0", later, viol, unver)
				}
			})
		}
	}
}

// Past maxSnapGaps, the two neighboring gaps with the shortest loss-free stretch
// between them merge, not the two oldest.
func TestGapSetMergesTheShortestStretch(t *testing.T) {
	var s gapSet
	// Gap 0 is far from gap 1. Every other stretch is 10, except one of 5.
	s.add(snapGap{from: 0, to: 1})
	at := uint64(1000)
	for i := 0; i < maxSnapGaps-1; i++ {
		s.add(snapGap{from: at, to: at + 1})
		if i == 500 {
			at += 6
		} else {
			at += 11
		}
	}
	if len(s.g) != maxSnapGaps {
		t.Fatalf("got %d gaps before the cap, want %d", len(s.g), maxSnapGaps)
	}
	s.add(snapGap{from: at, to: at + 1})
	if len(s.g) != maxSnapGaps {
		t.Fatalf("got %d gaps past the cap, want %d", len(s.g), maxSnapGaps)
	}
	if s.g[0] != (snapGap{from: 0, to: 1}) {
		t.Errorf("the oldest gap merged: %+v; the stretch after it is the longest", s.g[0])
	}
	if g := s.g[501]; g.to-g.from != 7 {
		t.Errorf("gap 501 is %+v; want the pair with the 5-long stretch merged into one 7-long span", g)
	}
}

// publishPartial sends one Valid=1 ManifestSummary for manifestSeq with count
// instruments, and the definitions of ids only, so the set does not freeze.
func (c *cycleTape) publishPartial(ts float64, manifestSeq uint16, count uint32, ids ...uint32) {
	c.sendFrom(srcA, core.PortRefData, func(seq uint64) []byte {
		return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).
			Msg(wire.TypeManifest, 24, manifestBody(1, manifestSeq, count)).Bytes()
	})
	for _, id := range ids {
		c.sendFrom(srcA, core.PortRefData, func(seq uint64) []byte {
			return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).
				Msg(wire.TypeInstrumentDef, 130, instrDefTOBBody(id, manifestSeq)).Bytes()
		})
	}
}

// The capture joins a running publisher. Its set {1, 2} does not freeze before
// the publisher adds instrument 3 at 20 s, so the first freeze is {1, 2, 3}, and
// the engine cannot tell that 3 is new. Each instrument of that set starts at
// the change, with two cycles (Session Lifecycle, item 6). A first snapshot of
// 3 at 35 s, 15 s after the change, is within them. One at 45 s, 25 s after
// it, is not.
func TestSnapCycleSetChangeBeforeFirstFreeze(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first float64
		viol  int
	}{
		{"within two cycles of the change", 35, 0},
		{"past two cycles of the change", 45, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCycleTape(t, core.FeedMBP, cycleTest)
			c.publishPartial(0, 1, 2, 1)
			for ts := 1.0; ts <= 61; ts += 5 {
				c.snapAt(ts, 1, uint64(ts))
				c.snapAt(ts+1, 2, uint64(ts))
			}
			c.publish(20, 2, 1, 2, 3)
			for ts := tc.first; ts <= 61; ts += 8 {
				c.snapAt(ts, 3, uint64(ts))
			}
			if got := countCycle(t, c.end()); got.viol != tc.viol {
				t.Errorf("instrument 3 first snapshotted %v s after the change: %d violation(s), want %d",
					tc.first-20, got.viol, tc.viol)
			}
		})
	}
}

// The publisher adds instrument 3 just before 1 s and snapshots it first at
// first, within two cycles of the change. Only the start of the capture
// differs: one sees the set before the change, the other starts after it and
// sees only the new Manifest Seq, so it cannot tell that 3 is new. A head of
// that first set longer than one cycle and not longer than two is then
// unverifiable, reason cold_start. A longer head is still a violation.
func TestSnapCycleChangeJustBeforeCapture(t *testing.T) {
	run := func(t *testing.T, sawChange bool, first float64) cycleCounts {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		if sawChange {
			c.publish(0, 1, 1, 2)
		}
		c.publish(1, 2, 1, 2, 3)
		for ts := 1.0; ts <= 61; ts += 5 {
			c.snapAt(ts, 1, uint64(ts*10))
			c.snapAt(ts+1, 2, uint64(ts*10+1))
		}
		for ts := first; ts <= 61; ts += 8 {
			c.snapAt(ts, 3, uint64(ts*10+2))
		}
		return countCycle(t, c.end())
	}
	for _, saw := range []bool{true, false} {
		if got := run(t, saw, 15.5); got.viol != 0 {
			t.Errorf("first snapshot 14.5 s after the change, capture saw the change %v: %d violation(s), want 0", saw, got.viol)
		}
	}
	if got := run(t, false, 15.5); got.unver[core.ReasonColdStart] != 1 {
		t.Errorf("capture after the change: unverifiable %v, want cold_start 1 (the head of instrument 3)", got.unver)
	}
	if got := run(t, false, 22.5); got.viol != 1 {
		t.Errorf("first snapshot 21.5 s after the start of the window: %d violation(s), want 1", got.viol)
	}
}

// An instrument of the first set that the window never snapshotted, in a
// capture that did not see the publisher start the era: a window longer than
// one cycle and not longer than two is unverifiable, reason cold_start, as a
// head would be. A longer window is a violation.
func TestSnapCycleColdFirstSetNeverSnapshotted(t *testing.T) {
	for _, tc := range []struct {
		end  float64
		viol int
		cold int
	}{
		{16, 0, 1},
		{31, 1, 0},
	} {
		c := newCycleTape(t, core.FeedMBP, cycleTest)
		c.publish(0, 1, 1, 2, 3)
		for ts := 1.0; ts <= tc.end; ts += 5 {
			c.snapAt(ts, 1, uint64(ts*10))
			c.snapAt(ts+1, 2, uint64(ts*10+1))
		}
		got := countCycle(t, c.end())
		if got.viol != tc.viol || got.unver[core.ReasonColdStart] != tc.cold {
			t.Errorf("instrument 3 never snapshotted to %v s: %d violation(s), cold_start %d; want %d and %d",
				tc.end, got.viol, got.unver[core.ReasonColdStart], tc.viol, tc.cold)
		}
	}
}
