package engine

// snapcycle_test.go — SNAP.CYCLE_PERIOD and MBP.SNAP.CYCLE_PERIOD.
//
// Time is the Send Timestamp that each datagram carries. The tests set it
// explicitly, in seconds. No test reads the wall clock.

import (
	"net/netip"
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
	t     *testing.T
	e     *Engine
	ac    *allCapture
	feed  core.Feed
	magic uint16
	reset uint8
	seq   map[netip.Addr]map[core.Port]uint64
	snap  uint32 // the next Snapshot ID
}

func newCycleTape(t *testing.T, feed core.Feed, cycle time.Duration) *cycleTape {
	ac := &allCapture{}
	e := New(Config{Feed: feed, ReorderWindow: 1, ExpectSnapshotCycle: cycle, SourceRegistry: stubRegistry{}}, ac)
	magic := wire.MagicMBP
	if feed == core.FeedMBO {
		magic = wire.MagicMBO
	}
	return &cycleTape{t: t, e: e, ac: ac, feed: feed, magic: magic, reset: 1,
		seq: map[netip.Addr]map[core.Port]uint64{}, snap: 1}
}

func secs(s float64) uint64 { return uint64(s * float64(time.Second)) }

func (c *cycleTape) sendFrom(src netip.Addr, port core.Port, raw func(seq uint64) []byte) {
	if c.seq[src] == nil {
		c.seq[src] = map[core.Port]uint64{}
	}
	s := c.seq[src][port]
	c.seq[src][port] = s + 1
	f, sf := wire.Decode(raw(s), c.magic)
	c.e.Process(src, f, port, sf)
	c.e.Flush()
}

// skip loses the next datagram of the port: its Sequence Number is never sent.
func (c *cycleTape) skip(src netip.Addr, port core.Port) {
	if c.seq[src] == nil {
		c.seq[src] = map[core.Port]uint64{}
	}
	c.seq[src][port]++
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
	c.sendFrom(srcA, core.PortRefData, func(seq uint64) []byte {
		return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).
			Msg(wire.TypeManifest, 24, manifestBody(1, manifestSeq, uint32(len(ids)))).Bytes()
	})
	for _, id := range ids {
		c.sendFrom(srcA, core.PortRefData, func(seq uint64) []byte {
			return wb.Frame(c.magic).Channel(cycleCh).ResetCount(c.reset).SendTS(secs(ts)).Seq(seq).
				Msg(wire.TypeInstrumentDef, 130, instrDefTOBBody(id, manifestSeq)).Bytes()
		})
	}
	if !c.e.snapCycleOn() {
		return
	}
	set := c.e.snapCycleSet[cycleCh]
	for _, id := range ids {
		if _, ok := set[id]; !ok {
			c.t.Fatalf("fixture: instrument %d is not in the published set after the refdata at %vs", id, ts)
		}
	}
}

// instrReset sends an InstrumentReset of instrID on mktdata at ts, with the
// datagram's own Sequence Number as the new anchor. It returns that anchor.
func (c *cycleTape) instrReset(ts float64, instrID uint32) uint64 {
	anchor := c.seq[srcA][core.PortMktData]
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
// opens at 1 s, so instrument 3's first snapshot at 21 s is a 20 s head, and
// instrument 1's last snapshot at 91 s leaves a 20 s tail to the end at 111 s.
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
	// The window is 1 s to 33 s. Heads (first snapshot after the window opened):
	// 2 at 8 s, 3 at 16 s, 4 at 24 s, 5 at 32 s; three violate. Tails to 33 s: 1 at
	// 32 s, 2 at 24 s, 3 at 16 s, 4 at 8 s; three violate. Instrument 6 was never
	// snapshotted in 32 s of window.
	want := map[uint32]int{1: 1, 2: 1, 3: 2, 4: 1, 5: 1, 6: 1}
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
	if len(got.unver) != 0 {
		t.Errorf("pass longer than the capture: unverifiable %v, want none", got.unver)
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
// entry, not at the start of the window.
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
	t.Run("first snapshot late", func(t *testing.T) {
		if got := run(t, 35); got.viol != 1 {
			t.Errorf("first snapshot 15 s after entry: %d violation(s), want 1", got.viol)
		}
	})
	t.Run("never snapshotted", func(t *testing.T) {
		if got := run(t, 0); got.viol != 1 {
			t.Errorf("never snapshotted in the 41 s after entry: %d violation(s), want 1", got.viol)
		}
	})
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
	if len(p.samples) >= maxPassSamples {
		t.Errorf("samples: %d, want fewer than %d", len(p.samples), maxPassSamples)
	}
	if p.n != 3*maxPassSamples || p.max != time.Duration(3*maxPassSamples)*time.Millisecond {
		t.Errorf("n %d max %v, want %d and %v", p.n, p.max, 3*maxPassSamples, time.Duration(3*maxPassSamples)*time.Millisecond)
	}
	mid := time.Duration(3*maxPassSamples/2) * time.Millisecond
	if d := p.p50() - mid; d < -50*time.Millisecond || d > 50*time.Millisecond {
		t.Errorf("p50 %v, want about %v", p.p50(), mid)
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
