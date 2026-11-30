package engine

// mbp_transport_loss_test.go — a per-instrument gap behind a lost datagram.
//
// A publisher that skips a Per-Instrument Seq still sends its datagrams densely; a
// lost datagram leaves a hole in the channel's Sequence Number series too. So
// MBP.DELTA.PERINSTR_DENSITY is a Violation only when no market-data datagram of
// the channel was lost since the instrument's last dense step. Before this, every
// lost datagram on the path to a recorder became a MUST finding for each
// instrument it carried.

import (
	"testing"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
)

// A hole in the frame series in front of the per-instrument gap: loss, not a skip.
func TestMBPGapBehindALostDatagramIsUnverifiable(t *testing.T) {
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	feed(mbpFrame(core.PortMktData, 1, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(2, 6)))
	// Frame 2, carrying Per-Instrument Seq 3, never arrives.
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

// One lost datagram accounts for the first gap of the instrument after it, not for
// a later skip on a series that was dense in between.
func TestMBPOneLostDatagramExcusesOneGap(t *testing.T) {
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	// Frame 1 is lost: the gap 1 -> 3 is loss.
	feed(mbpFrame(core.PortMktData, 2, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(3, 6)))
	feed(mbpFrame(core.PortMktData, 3, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(4, 6)))
	// A skip on a dense frame series: the publisher's.
	feed(mbpFrame(core.PortMktData, 4, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(9, 6)))
	e.Flush()

	if n := len(findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Unverifiable)); n != 1 {
		t.Errorf("got %d unverifiable finding(s), want 1", n)
	}
	if n := len(findingsWithStatus(ac.findings, "MBP.DELTA.PERINSTR_DENSITY", core.Violation)); n != 1 {
		t.Errorf("got %d violation(s), want 1: one lost datagram silenced a later skip", n)
	}
}

// The excuse waits for the instrument the lost datagram broke, however many
// datagrams later it next changes, and the excuse is spent on each instrument
// separately.
func TestMBPLostDatagramExcusesEachInstrumentItCouldHaveCarried(t *testing.T) {
	const other = uint32(2)
	e, ac, feed := mbpFeeder(t)
	feed(mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeLevelUpdate, 48, 0, mbpDelta(1, 5)))
	feed(mbpFrame(core.PortMktData, 1, 0, 0, wire.TypeLevelUpdate, 48, 0,
		mbpLevelUpdate(other, mbpClearSideBid, mbpActionNew, 1, 1000, 5)))
	// Frame 2, carrying the next delta of both instruments, is lost.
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
	// Channel 1 loses frame 1.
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
