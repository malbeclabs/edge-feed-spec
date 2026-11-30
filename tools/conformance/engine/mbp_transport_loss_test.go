package engine

// mbp_transport_loss_test.go — a per-instrument gap behind a lost datagram.
//
// A publisher that skips a Per-Instrument Seq still sends its datagrams densely; a
// lost datagram also leaves a gap in its channel instance's Sequence Number
// series. So MBP.DELTA.PERINSTR_DENSITY is a Violation only when no market-data
// datagram of the channel was lost since the instrument's last dense step. Before
// this, every lost datagram on the path to a recorder became a MUST finding for
// each instrument it carried.

import (
	"net/netip"
	"testing"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
	wb "github.com/malbeclabs/edge-feed-spec/tools/conformance/wire/wirebuild"
)

// A gap in the datagram series in front of the per-instrument gap: loss, not a
// skip.
func TestMBPGapBehindALostDatagramIsUnverifiable(t *testing.T) {
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	feed(mbpFrame(core.PortMktData, 1, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(2, 6)))
	// Datagram 2, carrying Per-Instrument Seq 3, never arrives.
	feed(mbpFrame(core.PortMktData, 3, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(4, 7)))
	e.Flush()

	if got := findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Violation); len(got) != 0 {
		t.Errorf("a gap a lost datagram accounts for was graded a Violation: %s", got[0].Detail)
	}
	unver := findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Unverifiable)
	if len(unver) != 1 {
		t.Fatalf("got %d unverifiable finding(s), want 1", len(unver))
	}
	if unver[0].Reason != core.ReasonLoss {
		t.Errorf("reason %q, want %q", unver[0].Reason, core.ReasonLoss)
	}
}

// One lost datagram accounts for one gap of the instrument. The gap itself spends
// it, so a second gap right after it, on a dense datagram series, is the
// publisher's.
func TestMBPOneLostDatagramExcusesOneGap(t *testing.T) {
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	// Datagram 1 is lost: the gap 1 -> 3 is loss.
	feed(mbpFrame(core.PortMktData, 2, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(3, 6)))
	// A skip on a dense datagram series, with no dense step in between.
	feed(mbpFrame(core.PortMktData, 3, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(9, 6)))
	e.Flush()

	if n := len(findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Unverifiable)); n != 1 {
		t.Errorf("got %d unverifiable finding(s), want 1", n)
	}
	if n := len(findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Violation)); n != 1 {
		t.Errorf("got %d violation(s), want 1: one lost datagram excused two gaps", n)
	}
}

// The excuse waits for the instrument the lost datagram broke, however many
// datagrams later it next changes, and it is spent on each instrument separately.
func TestMBPLostDatagramExcusesEachInstrumentItCouldHaveCarried(t *testing.T) {
	const other = uint32(2)
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	feed(mbpFrame(core.PortMktData, 1, 0, 0, wire.TypeLevelUpdate, 48, 0,
		mbpLevelUpdate(other, mbpClearSideBid, mbpActionNew, 1, 1000, 5)))
	// Datagram 2, carrying the next delta of both instruments, is lost.
	feed(mbpFrame(core.PortMktData, 3, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(3, 6)))
	// Instrument 2 changes again only many datagrams later.
	seq := uint64(4)
	for i := uint32(4); i < 40; i++ {
		feed(mbpFrame(core.PortMktData, seq, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(i, 6)))
		seq++
	}
	feed(mbpFrame(core.PortMktData, seq, 0, 0, wire.TypeLevelUpdate, 48, 0,
		mbpLevelUpdate(other, mbpClearSideBid, mbpActionNew, 3, 1000, 6)))
	e.Flush()

	if got := findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Violation); len(got) != 0 {
		t.Errorf("a gap the lost datagram accounts for was graded a Violation: %s", got[0].Detail)
	}
	if n := len(findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Unverifiable)); n != 2 {
		t.Errorf("got %d unverifiable finding(s), want 2, one per instrument", n)
	}
}

// Loss on another channel accounts for nothing on this one.
func TestMBPLossOnAnotherChannelIsNotThisChannelsExcuse(t *testing.T) {
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	feed(mbpFrame(core.PortMktData, 0, 1, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	// Channel 1 loses datagram 1.
	feed(mbpFrame(core.PortMktData, 2, 1, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(2, 5)))
	// Drained here so that channel 1's gap is classified before channel 0's skip,
	// whatever the reorder window holds back.
	e.Flush()
	// Channel 0 skips on a dense series.
	feed(mbpFrame(core.PortMktData, 1, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(5, 6)))
	e.Flush()

	var onZero int
	for _, f := range findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Violation) {
		if f.ChannelID == 0 {
			onZero++
		}
	}
	if onZero != 1 {
		t.Errorf("got %d violation(s) on channel 0, want 1: loss on channel 1 excused it", onZero)
	}
}

// A late datagram of an era the channel instance has left is quarantined and
// never judged. Its deltas belong to the era whose per-instrument state was wiped,
// so it accounts for no gap in the new era.
func TestMBPQuarantinedOldEraDatagramIsNotANewEraExcuse(t *testing.T) {
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	e.Flush()
	// Era 1.
	feed(mbpFrame(core.PortMktData, 0, 0, 1, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	feed(mbpFrame(core.PortMktData, 1, 0, 1, wire.TypeLevelUpdate, 48, 0, mbpDelta(2, 6)))
	e.Flush()
	// A late datagram of era 0.
	feed(mbpFrame(core.PortMktData, 1, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(2, 6)))
	// A skip in era 1 on a dense datagram series.
	feed(mbpFrame(core.PortMktData, 2, 0, 1, wire.TypeLevelUpdate, 48, 0, mbpDelta(4, 7)))
	e.Flush()

	if n := len(findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Violation)); n != 1 {
		t.Errorf("got %d violation(s), want 1: a late old-era datagram excused a new-era skip", n)
	}
}

// An eviction is charged to the datagrams that arrive after it, not to one that
// was already buffered when it happened.
//
// Instance B has applied Per-Instrument Seq 1 and buffered 2. Instance A of the
// same channel has 3 buffered when it is evicted, so 3 is lost. B's 2 is
// classified after the eviction, but arrived before it: its dense step must not
// spend the loss, or B's 4, which arrives after the eviction, is graded a skip.
func TestMBPEvictionIsChargedInArrivalOrder(t *testing.T) {
	ac := &allCapture{}
	e := New(Config{Feed: core.FeedMBP, SourceRegistry: stubRegistry{}, ReorderWindow: 4}, ac)
	send := func(src netip.Addr, s mbpStep) {
		f, sf := wire.Decode(s.raw, wire.MagicMBP)
		e.Process(src, f, s.port, sf)
	}
	send(srcB, mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	e.Flush()
	send(srcA, mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0,
		mbpLevelUpdate(2, mbpClearSideBid, mbpActionNew, 1, 1000, 5)))
	e.Flush()
	// A buffers 3 of instrument 1, B buffers 2 of it, and B is now the most recent.
	send(srcA, mbpFrame(core.PortMktData, 2, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(3, 7)))
	send(srcB, mbpFrame(core.PortMktData, 1, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(2, 6)))
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	// Fill the instance map with other channels until A, the least recently seen,
	// is evicted with 3 still buffered.
	for i := 0; i < maxChannelInstances; i++ {
		if _, ok := e.ports[instanceKey{src: srcA, port: core.PortMktData, ch: 0}]; !ok {
			break
		}
		src := netip.AddrFrom4([4]byte{10, 9, byte(i >> 8), byte(i)})
		send(src, mbpFrame(core.PortRefData, 0, 9, 0, wire.TypeHeartbeat, 16, 0, hb))
	}
	if _, ok := e.ports[instanceKey{src: srcA, port: core.PortMktData, ch: 0}]; ok {
		t.Fatal("instance A was not evicted")
	}
	if _, ok := e.ports[instanceKey{src: srcB, port: core.PortMktData, ch: 0}]; !ok {
		t.Fatal("instance B was evicted too")
	}
	// B's 2 is classified now, after the eviction it arrived before. Then B's 4.
	e.Flush()
	send(srcB, mbpFrame(core.PortMktData, 2, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(4, 8)))
	e.Flush()

	if got := findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Violation); len(got) != 0 {
		t.Errorf("a gap the eviction accounts for was graded a Violation: %s", got[0].Detail)
	}
	if n := len(findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Unverifiable)); n != 1 {
		t.Errorf("got %d unverifiable finding(s), want 1", n)
	}
}

// The density rule's reason is its own. An idle instance of the channel that
// still holds captureDirty after an admitted drop must not rename a later network
// loss to capture_loss once the instrument has spent the capture excuse.
func TestMBPDensityLossIsNotRenamedByAnIdleInstance(t *testing.T) {
	ac := &allCapture{}
	e := New(Config{Feed: core.FeedMBP, SourceRegistry: stubRegistry{}}, ac)
	send := func(src netip.Addr, s mbpStep) {
		f, sf := wire.Decode(s.raw, wire.MagicMBP)
		e.Process(src, f, s.port, sf)
	}
	send(srcA, mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	e.Flush()
	send(srcB, mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0,
		mbpLevelUpdate(2, mbpClearSideBid, mbpActionNew, 1, 1000, 5)))
	e.Flush()
	e.ObserveCaptureLoss(1)
	// A's dense step spends the capture excuse. B stays idle and keeps captureDirty.
	send(srcA, mbpFrame(core.PortMktData, 1, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(2, 6)))
	// Then the network loses A's datagram 2.
	send(srcA, mbpFrame(core.PortMktData, 3, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(4, 7)))
	e.Flush()

	unver := findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Unverifiable)
	if len(unver) != 1 {
		t.Fatalf("got %d unverifiable finding(s), want 1", len(unver))
	}
	if unver[0].Reason != core.ReasonLoss {
		t.Errorf("reason %q, want %q: an idle instance pointed the operator at the recorder",
			unver[0].Reason, core.ReasonLoss)
	}
}

// A datagram truncated in transit keeps its Sequence Number, so it leaves no gap,
// but the delta it lost breaks the instrument's chain as a lost datagram does.
func TestMBPGapBehindATruncatedDatagramIsUnverifiable(t *testing.T) {
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	cut := mbpFrame(core.PortMktData, 1, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(2, 6))
	cut.raw = cut.raw[:len(cut.raw)-4]
	feed(cut)
	feed(mbpFrame(core.PortMktData, 2, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(3, 7)))
	e.Flush()

	if got := findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Violation); len(got) != 0 {
		t.Errorf("a gap a truncated datagram accounts for was graded a Violation: %s", got[0].Detail)
	}
	unver := findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Unverifiable)
	if len(unver) != 1 || unver[0].Reason != core.ReasonLoss {
		t.Errorf("got %v, want one unverifiable, reason loss", unver)
	}
}

// A datagram too short to carry a frame header names no channel, so it can
// account for a gap on any channel of its port.
func TestMBPGapBehindADatagramWithNoChannelIsUnverifiable(t *testing.T) {
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 3, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	e.Flush()
	stub := mbpFrame(core.PortMktData, 1, 3, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(2, 6))
	stub.raw = stub.raw[:wire.FrameHeaderLen-1]
	feed(stub)
	feed(mbpFrame(core.PortMktData, 1, 3, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(3, 7)))
	e.Flush()

	if got := findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Violation); len(got) != 0 {
		t.Errorf("a gap a channel-less datagram accounts for was graded a Violation: %s", got[0].Detail)
	}
	if n := len(findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Unverifiable)); n != 1 {
		t.Errorf("got %d unverifiable finding(s), want 1", n)
	}
}

// An instrument first seen after a loss on its channel starts at the channel's
// current counters: the loss came before anything of it was seen, so it accounts
// for none of its gaps. Here the instrument's first message is a snapshot group,
// and its first delta then skips on a dense series.
func TestMBPInstrumentFirstSeenAfterALossIsNotExcused(t *testing.T) {
	const late = uint32(2)
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	// Datagram 1 is lost; instrument 1 takes the excuse.
	feed(mbpFrame(core.PortMktData, 2, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(3, 6)))
	e.Flush()
	// Instrument 2 appears through a group at Last Instrument Seq 5.
	feed(mbpFrame(core.PortSnapshot, 0, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(late, 2, 1, 1, 5, 0)))
	feed(mbpFrame(core.PortSnapshot, 1, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(1, 1000, 5, mbpClearSideBid)))
	feed(mbpFrame(core.PortSnapshot, 2, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(late, 2, 1)))
	e.Flush()
	// Its first delta skips from 5 to 8, on a dense datagram series.
	feed(mbpFrame(core.PortMktData, 3, 0, 0, wire.TypeLevelUpdate, 48, 0,
		mbpLevelUpdate(late, mbpClearSideBid, mbpActionNew, 8, 1000, 6)))
	e.Flush()

	var got []core.Finding
	for _, f := range ac.findings {
		if f.RuleID == "MBP.DELTA.PERINSTR_DENSITY" && f.InstrumentID == late {
			got = append(got, f)
		}
	}
	if len(got) != 1 || got[0].Status != core.Violation {
		t.Errorf("instrument %d: got %v, want one violation: a loss before it was first seen excused its skip", late, got)
	}
}

// The arrival-time counter is compared with > and spent with max, because the
// values datagrams carry are not monotonic in classification order across
// instances.
func TestMBPLossMarkIgnoresAnEarlierArrival(t *testing.T) {
	var m mbpLossMark
	m.spend(mbpLossMark{dropped: 2})
	// A datagram that arrived before the second drop is classified now.
	early := mbpLossMark{dropped: 1}
	if m.behind(early) {
		t.Error("a datagram that arrived before a drop the instrument already spent reopened it")
	}
	m.spend(early)
	if m.dropped != 2 {
		t.Errorf("spending an earlier arrival rewound the mark to %d, want 2", m.dropped)
	}
	if m.behind(mbpLossMark{dropped: 2}) {
		t.Error("the spent drop accounts for another gap")
	}
	if !m.behind(mbpLossMark{dropped: 3}) {
		t.Error("a later drop is not seen")
	}
}
