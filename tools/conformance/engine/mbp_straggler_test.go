package engine

import (
	"testing"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
	wb "github.com/malbeclabs/edge-feed-spec/tools/conformance/wire/wirebuild"
)

// The tests in this file drive the engine with its default reorder window and do
// not flush between ports, unlike runMBPSteps. The bug they cover needs the
// snapshot port to hold old-era datagrams in its reorder buffer while another
// port enters the new era and wipes the channel.

// runMBPWindowed feeds the steps through one engine with the default reorder
// window, flushes only at the end, and returns the engine and every finding.
func runMBPWindowed(t *testing.T, steps []mbpStep) (*Engine, []core.Finding) {
	t.Helper()
	ac := &allCapture{}
	e := New(Config{Feed: core.FeedMBP, SourceRegistry: stubRegistry{}}, ac)
	for _, s := range steps {
		f, sf := wire.Decode(s.raw, wire.MagicMBP)
		e.Process(srcA, f, s.port, sf)
	}
	e.Flush()
	e.EndRun()
	return e, ac.findings
}

// mbpEnterEra gives the refdata port enough heartbeats of one era that the first
// of them leaves the reorder buffer and is classified. That first datagram wipes the
// channel's state for the new era.
func mbpEnterEra(ch, reset uint8) []mbpStep {
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	var steps []mbpStep
	for i := uint64(0); i < 9; i++ {
		steps = append(steps, mbpFrame(core.PortRefData, i, ch, reset, wire.TypeHeartbeat, 16, 0, hb))
	}
	return steps
}

// An old-era snapshot group that the snapshot port drains after the wipe must not
// become the instrument's baseline in the new era. If it does, its Last Instrument
// Seq (500) stays in the tracker, and the new era's first delta (Per-Instrument
// Seq 1) reads as a restart after a snapshot: a false MUST violation. Every later
// group then reads as a baseline before a hole until the new series passes 500.
func TestMBPOldEraGroupDrainedAfterWipeDoesNotSeedNewEra(t *testing.T) {
	const ch = 1
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	lu := func(perSeq uint32) func(*wb.Body) {
		return mbpLevelUpdate(1, mbpClearSideBid, mbpActionNew, perSeq, 1000, uint64(perSeq))
	}
	steps := []mbpStep{
		// Era 4: the last snapshot group for instrument 1, at Last Instrument Seq
		// 500. Fewer datagrams than the reorder window, so all of them stay in the
		// snapshot port's buffer.
		mbpFrame(core.PortSnapshot, 0, ch, 4, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 1, 7, 500, 0)),
		mbpFrame(core.PortSnapshot, 1, ch, 4, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 2, ch, 4, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 7)),
	}
	// The publisher restarts. Refdata enters era 2 first and wipes the channel.
	steps = append(steps, mbpEnterEra(ch, 2)...)
	// The snapshot port enters era 2 and drains the era-4 group.
	steps = append(steps, mbpFrame(core.PortSnapshot, 0, ch, 2, wire.TypeHeartbeat, 16, 0, hb))
	// The new era's deltas for instrument 1 start at Per-Instrument Seq 1.
	for i := uint32(1); i <= 9; i++ {
		steps = append(steps, mbpFrame(core.PortMktData, uint64(i-1), ch, 2, wire.TypeLevelUpdate, 48, 0, lu(i)))
	}

	e, fs := runMBPWindowed(t, steps)
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.PERINSTR_NO_SNAPSHOT_RESET"); viol != 0 {
		t.Errorf("the new era's first delta after an old-era group drained late: got %d violation(s), want 0", viol)
	}
	in, ok := e.mbp.instr[mbpInstrKey{ch: ch, instrID: 1}]
	if !ok || !in.lastSeqSet || in.lastSeq != 9 {
		t.Errorf("instrument 1 in the new era: want the tracker at the new series' 9, got %+v", in)
	}
	if in != nil && in.baseSet {
		t.Error("instrument 1 in the new era: the old era's group was adopted as its baseline")
	}
}

// A group whose SnapshotBegin the channel classified before the wipe leaves its
// tail in the snapshot port's buffer. The Reset Count change ended that group, so
// the orphans are Unverifiable with reason transition: not a violation, and not
// transport loss, which no datagram here shows.
func TestMBPOldEraGroupTailAfterWipeIsTransition(t *testing.T) {
	const ch = 1
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	steps := []mbpStep{
		// A complete era-4 group, so that the channel has seen a SnapshotBegin.
		mbpFrame(core.PortSnapshot, 0, ch, 4, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(2, 10, 1, 6, 0, 0)),
		mbpFrame(core.PortSnapshot, 1, ch, 4, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(6, 900, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 2, ch, 4, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(2, 10, 6)),
		// The Begin of the last era-4 group. The eight datagrams after it push it
		// out of the reorder buffer, so it is classified before the wipe.
		mbpFrame(core.PortSnapshot, 3, ch, 4, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 1, 7, 0, 0)),
		mbpFrame(core.PortSnapshot, 4, ch, 4, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 5, ch, 4, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 7)),
	}
	for i := uint64(6); i < 12; i++ {
		steps = append(steps, mbpFrame(core.PortSnapshot, i, ch, 4, wire.TypeHeartbeat, 16, 0, hb))
	}
	steps = append(steps, mbpEnterEra(ch, 2)...)
	steps = append(steps, mbpFrame(core.PortSnapshot, 0, ch, 2, wire.TypeHeartbeat, 16, 0, hb))

	_, fs := runMBPWindowed(t, steps)
	if viol, _ := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 0 {
		t.Errorf("the tail of a group that a reset ended: got %d violation(s), want 0", viol)
	}
	if n := countByReason(fs, "MBP.SNAP.GROUP_STRUCTURE", core.ReasonTransition); n != 2 {
		t.Errorf("the tail of a group that a reset ended: got %d Unverifiable (transition), want 2 (its level and its end)", n)
	}
	if n := countByReason(fs, "MBP.SNAP.GROUP_STRUCTURE", core.ReasonLoss); n != 0 {
		t.Errorf("no datagram was lost: got %d Unverifiable (loss), want 0", n)
	}
}

// A port that has not advanced classifies its old-era datagrams one at a time as
// its reorder buffer overflows. The current-era datagrams of another port come
// between them. Those must not end the straggler state: the old-era group must
// keep its SnapshotBegin, complete, and not leave its tail as orphans.
func TestMBPOldEraGroupSurvivesInterleavedCurrentEraDatagrams(t *testing.T) {
	const ch = 1
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	var steps []mbpStep
	snapSeq := uint64(0)
	snap := func(typ, length uint8, flags uint16, body func(*wb.Body)) {
		steps = append(steps, mbpFrame(core.PortSnapshot, snapSeq, ch, 4, typ, length, flags, body))
		snapSeq++
	}
	mktSeq := uint64(0)
	mkt := func() {
		steps = append(steps, mbpFrame(core.PortMktData, mktSeq, ch, 2, wire.TypeHeartbeat, 16, 0, hb))
		mktSeq++
	}
	// The snapshot port fills its buffer with era-4 datagrams.
	for i := 0; i < 8; i++ {
		snap(wire.TypeHeartbeat, 16, 0, hb)
	}
	// Refdata enters era 2 and wipes the channel. Mktdata fills its buffer in era 2.
	steps = append(steps, mbpEnterEra(ch, 2)...)
	for i := 0; i < 8; i++ {
		mkt()
	}
	// The snapshot port is still in era 4. Each datagram it receives now pushes
	// one era-4 datagram out of its buffer, and a mktdata datagram of era 2 is
	// classified between each two of them.
	snap(wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 1, 7, 500, 0))
	mkt()
	snap(wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid))
	mkt()
	snap(wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 7))
	mkt()
	for i := 0; i < 8; i++ {
		snap(wire.TypeHeartbeat, 16, 0, hb)
		mkt()
	}

	e, fs := runMBPWindowed(t, steps)
	if viol, unver := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 0 || unver != 0 {
		t.Errorf("an old-era group interleaved with current-era datagrams: got %d Violation / %d Unverifiable, want 0 / 0",
			viol, unver)
	}
	if n := countByReason(fs, "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT", core.ReasonColdStart); n != 1 {
		t.Errorf("the old-era group did not complete in the straggler state: got %d cold_start finding(s), want 1", n)
	}
	if _, ok := e.mbp.instr[mbpInstrKey{ch: ch, instrID: 1}]; ok {
		t.Error("instrument 1: the old-era group reached the new era's state")
	}
}
