package engine

import (
	"net/netip"
	"testing"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
	wb "github.com/malbeclabs/edge-feed-spec/tools/conformance/wire/wirebuild"
)

// The tests in this file all exist for one property: **loss is never reported as
// non-conformance.** Each was a live false positive — a lost datagram, a reset
// crossed by a second port, two channels sharing a snapshot port, a late
// duplicate — that the tool reported as a publisher MUST violation. A conformance
// tool that cries wolf at ordinary transport reality is worse than no tool,
// because it teaches an operator to ignore the one signal it exists to give.

// mbpFrame builds one frame with explicit channel and reset count, which the
// `mbpTape` helper does not vary.
func mbpFrame(port core.Port, seq uint64, ch, reset uint8, typ, length uint8, flags uint16, body func(*wb.Body)) mbpStep {
	raw := wb.Frame(wire.MagicMBP).Seq(seq).Channel(ch).ResetCount(reset).
		MsgFlags(typ, length, flags, body).Bytes()
	return mbpStep{port, raw}
}

// runMBPSteps feeds a step list through one engine and returns it with every
// finding. Flushes at each port change for the reason `mbpTape.violated`
// documents, and calls EndRun so end-of-observation checks run as `run.go` has
// them run. A step with no datagram (mbpCaptureDrop) is the recorder admitting one
// lost datagram at that point of arrival.
func runMBPSteps(t *testing.T, steps []mbpStep) (*Engine, []core.Finding) {
	t.Helper()
	ac := &allCapture{}
	e := New(Config{Feed: core.FeedMBP, SourceRegistry: stubRegistry{}}, ac)
	var last core.Port
	first := true
	for _, s := range steps {
		if s.raw == nil {
			e.ObserveCaptureLoss(1)
			continue
		}
		if !first && s.port != last {
			e.Flush()
		}
		first = false
		f, sf := wire.Decode(s.raw, wire.MagicMBP)
		e.Process(srcA, f, s.port, sf)
		last = s.port
	}
	e.Flush()
	e.EndRun()
	return e, ac.findings
}

// mbpCaptureDrop is a runMBPSteps step: the recorder admits one lost datagram.
var mbpCaptureDrop = mbpStep{}

// countByStatus tallies one rule's findings by status.
func countByStatus(t *testing.T, fs []core.Finding, rule string) (viol, unver int) {
	t.Helper()
	for _, f := range fs {
		if f.RuleID != rule {
			continue
		}
		switch f.Status {
		case core.Violation:
			viol++
			t.Logf("  Violation: %s", f.Detail)
		case core.Unverifiable:
			unver++
			t.Logf("  Unverifiable (%s): %s", f.Reason, f.Detail)
		}
	}
	return viol, unver
}

// countByReason tallies one rule's unverifiable findings carrying one reason.
func countByReason(fs []core.Finding, rule, reason string) int {
	n := 0
	for _, f := range fs {
		if f.RuleID == rule && f.Status == core.Unverifiable && f.Reason == reason {
			n++
		}
	}
	return n
}

// dropFirst removes the first step whose frame leads with the given message type,
// which is what one lost datagram looks like: the message is gone AND the
// snapshot-port sequence has a hole.
func dropFirst(t *testing.T, steps []mbpStep, typ uint8) []mbpStep {
	t.Helper()
	out := make([]mbpStep, 0, len(steps))
	done := false
	for _, s := range steps {
		f, _ := wire.Decode(s.raw, wire.MagicMBP)
		if !done && len(f.Messages) > 0 && f.Messages[0].Type == typ {
			done = true
			continue
		}
		out = append(out, s)
	}
	if !done {
		t.Fatalf("no frame leading with type 0x%02X to drop", typ)
	}
	return out
}

// dropLast is dropFirst's mirror, for losing a datagram partway through a stream
// rather than at its head: a port's very first frame has nothing to gap from, so
// dropping it is undetectable here exactly as it is on the wire.
func dropLast(t *testing.T, steps []mbpStep, typ uint8) []mbpStep {
	t.Helper()
	idx := -1
	for i, s := range steps {
		f, _ := wire.Decode(s.raw, wire.MagicMBP)
		if len(f.Messages) > 0 && f.Messages[0].Type == typ {
			idx = i
		}
	}
	if idx < 0 {
		t.Fatalf("no frame leading with type 0x%02X to drop", typ)
	}
	out := make([]mbpStep, 0, len(steps)-1)
	out = append(out, steps[:idx]...)
	return append(out, steps[idx+1:]...)
}

// ladder builds an n-level bid side, big enough that a per-level finding storm is
// unmistakable.
func ladder(n int) [][3]int64 {
	out := make([][3]int64, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, bid(int64(1000-i), 5))
	}
	return out
}

// --- one lost snapshot datagram ---

// A dropped `SnapshotBegin` orphans every surviving level of its group. Before the
// gate that was one MUST Violation per level: ~746 findings from one lost packet
// against a fully conformant publisher, on a group the size the real fixture
// carries.
func TestMBPLostSnapshotBeginIsUnverifiable(t *testing.T) {
	// A first, complete group so the snapshot port has a sequence to gap *from*:
	// losing a port's very first datagram is undetectable, here and on the wire.
	steps := newTape().
		delta(1, mbpClearSideBid, mbpActionNew, 1000, 5).
		group(1, 10, 7, 1, 0, ladder(2)...).
		group(1, 11, 8, 1, 0, ladder(20)...).steps

	_, fs := runMBPSteps(t, dropLast(t, steps, wire.TypeSnapshotBegin))
	viol, unver := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE")
	if viol != 0 {
		t.Errorf("a lost SnapshotBegin produced %d Violation(s); loss is not publisher misconduct", viol)
	}
	if unver == 0 {
		t.Error("a lost SnapshotBegin must still be reported, as Unverifiable")
	}
}

// A dropped `SnapshotLevel` leaves the group short of its declared `Total Levels`.
// Under-count is loss-shaped; over-count is not.
func TestMBPLostSnapshotLevelIsUnverifiable(t *testing.T) {
	steps := newTape().group(1, 10, 7, 1, 0, ladder(6)...).steps

	_, fs := runMBPSteps(t, dropLast(t, steps, wire.TypeSnapshotLevel))
	viol, unver := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE")
	if viol != 0 || unver != 1 {
		t.Errorf("lost SnapshotLevel: got %d Violation / %d Unverifiable, want 0 / 1", viol, unver)
	}
}

// The other half of the gate: what loss cannot manufacture stays a Violation even
// on a port that has already lost frames. Loss removes messages; it never adds one
// and never rewrites a field.
func TestMBPOverCountAndBadFieldsStayViolations(t *testing.T) {
	// dirtyTape builds a first group, then a second one whose body the caller
	// supplies, and loses a level from the *first* so the port is provably dirty by
	// the time the second arrives. The first group's own under-count is the gated
	// finding; the second group's defect is what these cases assert on.
	dirtyTape := func(second func(*mbpTape)) []mbpStep {
		tp := newTape().group(1, 10, 7, 1, 0, ladder(3)...)
		second(tp)
		return dropFirst(t, tp.steps, wire.TypeSnapshotLevel)
	}

	// Declared 1, carried 2. Loss removes messages; it never adds one.
	over := dirtyTape(func(tp *mbpTape) {
		tp.add(core.PortSnapshot, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(2, 20, 1, 8, 0, 0))
		tp.add(core.PortSnapshot, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(8, 2000, 5, mbpClearSideBid))
		tp.add(core.PortSnapshot, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(8, 1999, 5, mbpClearSideBid))
		tp.add(core.PortSnapshot, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(2, 20, 8))
	})
	_, fs := runMBPSteps(t, over)
	if viol, _ := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 1 {
		t.Errorf("over-count on a dirty port: got %d Violation(s), want 1", viol)
	}

	// A zero quantity is a rewritten field, which loss cannot do either.
	zero := dirtyTape(func(tp *mbpTape) {
		tp.add(core.PortSnapshot, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(2, 20, 1, 8, 0, 0))
		tp.add(core.PortSnapshot, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(8, 2000, 0, mbpClearSideBid))
		tp.add(core.PortSnapshot, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(2, 20, 8))
	})
	_, zfs := runMBPSteps(t, zero)
	if viol, _ := countByStatus(t, zfs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 1 {
		t.Errorf("SnapshotLevel Quantity = 0 on a dirty port: got %d Violation(s), want 1", viol)
	}

	// A repeated (Side, Price) key likewise: the tuple identifies a level, and a
	// group that states two quantities for one level is malformed however lossy the
	// port was.
	dup := dirtyTape(func(tp *mbpTape) {
		tp.add(core.PortSnapshot, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(2, 20, 2, 8, 0, 0))
		tp.add(core.PortSnapshot, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(8, 2000, 5, mbpClearSideBid))
		tp.add(core.PortSnapshot, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(8, 2000, 7, mbpClearSideBid))
		tp.add(core.PortSnapshot, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(2, 20, 8))
	})
	_, dfs := runMBPSteps(t, dup)
	if viol, _ := countByStatus(t, dfs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 1 {
		t.Errorf("repeated (Side, Price) key on a dirty port: got %d Violation(s), want 1", viol)
	}
}

// --- the reset era, observed three times ---

// Reset Count is channel-wide but each port observes it independently. The wipe
// has to be idempotent per era, or the second port to cross one reset destroys
// state the first has already rebuilt — and a real publisher gap right after a
// reset is swallowed by the tool's own bookkeeping.
func TestMBPResetWipeIsIdempotentPerEra(t *testing.T) {
	lu := func(perSeq uint32, qty uint64) func(*wb.Body) {
		return mbpLevelUpdate(1, mbpClearSideBid, mbpActionNew, perSeq, 1000, qty)
	}
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }

	steps := []mbpStep{
		// refdata sees era 0 first, so its era-1 frame below is a genuine advance.
		mbpFrame(core.PortRefData, 0, 0, 0, wire.TypeHeartbeat, 16, 0, hb),
		// mktdata crosses into era 1 first and establishes the tracker at 2.
		mbpFrame(core.PortMktData, 0, 0, 1, wire.TypeLevelUpdate, 48, 0, lu(1, 5)),
		mbpFrame(core.PortMktData, 1, 0, 1, wire.TypeLevelUpdate, 48, 0, lu(2, 6)),
		// refdata now crosses the SAME reset. This must not wipe again.
		mbpFrame(core.PortRefData, 1, 0, 1, wire.TypeHeartbeat, 16, 0, hb),
		// A real 2 -> 9 publisher gap.
		mbpFrame(core.PortMktData, 2, 0, 1, wire.TypeLevelUpdate, 48, 0, lu(9, 7)),
	}
	_, fs := runMBPSteps(t, steps)
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.PERINSTR_DENSITY"); viol != 1 {
		t.Errorf("a real gap after a cross-port reset: got %d violation(s), want 1", viol)
	}
}

// A group in flight when a *different* port crosses the reset is dropped by the
// wipe, so its remaining frames are orphans. That is the tool's own bookkeeping,
// not the publisher's doing.
func TestMBPGroupSurvivesAnotherPortsReset(t *testing.T) {
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, 0, 1, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 1, 7, 0, 0)),
		mbpFrame(core.PortRefData, 0, 0, 0, wire.TypeHeartbeat, 16, 0, hb),
		mbpFrame(core.PortRefData, 1, 0, 1, wire.TypeHeartbeat, 16, 0, hb),
		mbpFrame(core.PortSnapshot, 1, 0, 1, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 2, 0, 1, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 7)),
	}
	_, fs := runMBPSteps(t, steps)
	if viol, _ := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 0 {
		t.Errorf("a conformant group spanning another port's reset produced %d Violation(s)", viol)
	}
}

// Each channel has its own Reset Count. A reset of one channel must not drop
// another channel's group in flight: its later frames would read as orphans, on a
// channel that did nothing.
func TestMBPGroupSurvivesAnotherChannelsReset(t *testing.T) {
	lu := mbpLevelUpdate(5, mbpClearSideBid, mbpActionNew, 1, 1000, 5)
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, 101, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 1, 7, 0, 0)),
		mbpFrame(core.PortMktData, 0, 1, 0, wire.TypeLevelUpdate, 48, 0, lu),
		// Channel 1 resets.
		mbpFrame(core.PortMktData, 0, 1, 1, wire.TypeLevelUpdate, 48, 0, lu),
		mbpFrame(core.PortSnapshot, 1, 101, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 2, 101, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 7)),
	}
	e, fs := runMBPSteps(t, steps)
	if viol, unver := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 0 || unver != 0 {
		t.Errorf("channel 101's conformant group across channel 1's reset: got %d Violation / %d Unverifiable, want 0 / 0",
			viol, unver)
	}
	if in, ok := e.mbp.instr[mbpInstrKey{ch: 101, instrID: 1}]; !ok || !in.baseSet {
		t.Error("channel 101 instrument 1: the group was dropped rather than adopted")
	}
}

// mbpRestartSteps gives one instrument a Per-Instrument Seq tracker at 50 in one
// era, then restarts it at 1 in the next era with a real 2 -> 9 gap. Only a wipe
// on the reset exposes the gap: without one, 1, 2 and 9 are all at or below the
// stale tracker and are discarded as late duplicates.
func mbpRestartSteps(ch, from, to uint8) []mbpStep {
	lu := func(perSeq uint32) func(*wb.Body) {
		return mbpLevelUpdate(1, mbpClearSideBid, mbpActionNew, perSeq, 1000, uint64(perSeq))
	}
	return []mbpStep{
		mbpFrame(core.PortMktData, 0, ch, from, wire.TypeLevelUpdate, 48, 0, lu(50)),
		mbpFrame(core.PortMktData, 0, ch, to, wire.TypeLevelUpdate, 48, 0, lu(1)),
		mbpFrame(core.PortMktData, 1, ch, to, wire.TypeLevelUpdate, 48, 0, lu(2)),
		mbpFrame(core.PortMktData, 2, ch, to, wire.TypeLevelUpdate, 48, 0, lu(9)),
	}
}

// Any change of the Reset Count is a reset, a jump of more than 127 steps too.
// A comparison by value read 186 -> 159 as a step back and kept the old era's
// trackers.
func TestMBPResetOfAnySizeWipes(t *testing.T) {
	_, fs := runMBPSteps(t, mbpRestartSteps(1, 186, 159))
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.PERINSTR_DENSITY"); viol != 1 {
		t.Errorf("a real gap after a 186 -> 159 reset: got %d violation(s), want 1", viol)
	}
}

// A channel's reset is judged against its own Reset Count, not against another
// channel's. With channel 1 at 184 first, a comparison of values read channel
// 101's 84 -> 85 as a step back and kept the old era's trackers. The channel 1
// frame is on refdata so that runMBPSteps classifies it before the others.
func TestMBPResetIsJudgedPerChannel(t *testing.T) {
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	steps := append([]mbpStep{
		mbpFrame(core.PortRefData, 0, 1, 184, wire.TypeHeartbeat, 16, 0, hb),
	}, mbpRestartSteps(101, 84, 85)...)
	_, fs := runMBPSteps(t, steps)
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.PERINSTR_DENSITY"); viol != 1 {
		t.Errorf("a real gap after channel 101's reset: got %d violation(s), want 1", viol)
	}
}

// A port that is behind the reset belongs to an era the channel left. Its frames
// must wipe nothing, or the state the leading port built in the current era is
// lost and a real gap in it is swallowed.
func TestMBPLaggingPortDoesNotWipe(t *testing.T) {
	lu := func(perSeq uint32) func(*wb.Body) {
		return mbpLevelUpdate(1, mbpClearSideBid, mbpActionNew, perSeq, 1000, uint64(perSeq))
	}
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	steps := []mbpStep{
		mbpFrame(core.PortRefData, 0, 0, 1, wire.TypeHeartbeat, 16, 0, hb),
		mbpFrame(core.PortMktData, 0, 0, 1, wire.TypeLevelUpdate, 48, 0, lu(1)),
		mbpFrame(core.PortMktData, 0, 0, 2, wire.TypeLevelUpdate, 48, 0, lu(1)),
		mbpFrame(core.PortMktData, 0, 0, 3, wire.TypeLevelUpdate, 48, 0, lu(1)),
		mbpFrame(core.PortMktData, 1, 0, 3, wire.TypeLevelUpdate, 48, 0, lu(2)),
		// refdata catches up one era at a time, behind mktdata.
		mbpFrame(core.PortRefData, 0, 0, 2, wire.TypeHeartbeat, 16, 0, hb),
		mbpFrame(core.PortRefData, 0, 0, 3, wire.TypeHeartbeat, 16, 0, hb),
		// A real 2 -> 9 publisher gap in era 3.
		mbpFrame(core.PortMktData, 2, 0, 3, wire.TypeLevelUpdate, 48, 0, lu(9)),
	}
	_, fs := runMBPSteps(t, steps)
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.PERINSTR_DENSITY"); viol != 1 {
		t.Errorf("a real gap after a lagging port caught up: got %d violation(s), want 1", viol)
	}
}

// mbpAddrStep is one mbpStep sent from a given source address.
type mbpAddrStep struct {
	src netip.Addr
	mbpStep
}

// runMBPAddrSteps is runMBPSteps with a source address per step. It flushes at
// each change of port or address.
func runMBPAddrSteps(t *testing.T, steps []mbpAddrStep) []core.Finding {
	t.Helper()
	ac := &allCapture{}
	e := New(Config{Feed: core.FeedMBP, SourceRegistry: stubRegistry{}}, ac)
	for i, s := range steps {
		if i > 0 && (s.port != steps[i-1].port || s.src != steps[i-1].src) {
			e.Flush()
		}
		f, sf := wire.Decode(s.raw, wire.MagicMBP)
		e.Process(s.src, f, s.port, sf)
	}
	e.Flush()
	e.EndRun()
	return ac.findings
}

// A publisher that restarts on a new source address starts a new era for the
// channel. The market-by-price state is keyed by channel, so the first era of
// the new address has to discard the state of the old one. Without the wipe,
// the new session's 1, 2 and 9 are at or below the stale tracker and are
// discarded as late duplicates, and the real 2 -> 9 gap is not seen.
func TestMBPRestartOnNewAddressWipes(t *testing.T) {
	steps := mbpRestartSteps(1, 5, 6)
	addr := []mbpAddrStep{{srcA, steps[0]}}
	for _, s := range steps[1:] {
		addr = append(addr, mbpAddrStep{srcB, s})
	}
	fs := runMBPAddrSteps(t, addr)
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.PERINSTR_DENSITY"); viol != 1 {
		t.Errorf("a real gap after a restart on a new address: got %d violation(s), want 1", viol)
	}
}

// One reset wipes the channel once, also when the channel's ports are on two
// addresses. Here the mktdata series moved to a new address before the reset,
// and the refdata series is still on the old one. The refdata port enters the
// new era after the gap's first half: a second wipe there discards the tracker
// at 2, and the real 2 -> 9 gap is not seen.
func TestMBPLeaseMoveWipesOncePerReset(t *testing.T) {
	lu := func(perSeq uint32) func(*wb.Body) {
		return mbpLevelUpdate(1, mbpClearSideBid, mbpActionNew, perSeq, 1000, uint64(perSeq))
	}
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	fs := runMBPAddrSteps(t, []mbpAddrStep{
		{srcA, mbpFrame(core.PortRefData, 0, 1, 5, wire.TypeHeartbeat, 16, 0, hb)},
		{srcA, mbpFrame(core.PortMktData, 0, 1, 5, wire.TypeLevelUpdate, 48, 0, lu(50))},
		// The lease moves: mktdata continues on srcB, in the same era.
		{srcB, mbpFrame(core.PortMktData, 1, 1, 5, wire.TypeLevelUpdate, 48, 0, lu(51))},
		// The reset.
		{srcB, mbpFrame(core.PortMktData, 0, 1, 6, wire.TypeLevelUpdate, 48, 0, lu(1))},
		{srcB, mbpFrame(core.PortMktData, 1, 1, 6, wire.TypeLevelUpdate, 48, 0, lu(2))},
		{srcA, mbpFrame(core.PortRefData, 0, 1, 6, wire.TypeHeartbeat, 16, 0, hb)},
		{srcB, mbpFrame(core.PortMktData, 2, 1, 6, wire.TypeLevelUpdate, 48, 0, lu(9))},
	})
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.PERINSTR_DENSITY"); viol != 1 {
		t.Errorf("a real gap after a reset across a lease move: got %d violation(s), want 1", viol)
	}
}

// An address whose first classified datagram is from the era the channel last
// left is behind the reset, not a new session. Here the snapshot series is on
// another address, and its era 5 SnapshotBegin is still in its reorder buffer
// when mktdata wipes for era 6. That datagram must not wipe the channel, and
// the snapshot address must not wipe again when it enters era 6, or the real
// 2 -> 9 gap is not seen.
func TestMBPLaggingAddressDoesNotWipe(t *testing.T) {
	lu := func(perSeq uint32) func(*wb.Body) {
		return mbpLevelUpdate(1, mbpClearSideBid, mbpActionNew, perSeq, 1000, uint64(perSeq))
	}
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	const ch = 1
	ac := &allCapture{}
	// A window of 1 holds one datagram per series, so the order of classification
	// is exact.
	e := New(Config{Feed: core.FeedMBP, SourceRegistry: stubRegistry{}, ReorderWindow: 1}, ac)
	send := func(src netip.Addr, s mbpStep) {
		f, sf := wire.Decode(s.raw, wire.MagicMBP)
		e.Process(src, f, s.port, sf)
	}
	send(srcA, mbpFrame(core.PortMktData, 0, ch, 5, wire.TypeLevelUpdate, 48, 0, lu(50)))
	e.Flush()
	send(srcB, mbpFrame(core.PortSnapshot, 0, ch, 5, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 1, 7, 0, 0)))
	// The reset, on mktdata: era 6 wipes the channel and Per-Instrument Seq
	// restarts at 1.
	send(srcA, mbpFrame(core.PortMktData, 0, ch, 6, wire.TypeLevelUpdate, 48, 0, lu(1)))
	send(srcA, mbpFrame(core.PortMktData, 1, ch, 6, wire.TypeLevelUpdate, 48, 0, lu(2)))
	send(srcA, mbpFrame(core.PortMktData, 2, ch, 6, wire.TypeHeartbeat, 16, 0, hb))
	// The snapshot address classifies its era 5 SnapshotBegin, then enters era 6.
	send(srcB, mbpFrame(core.PortSnapshot, 0, ch, 6, wire.TypeHeartbeat, 16, 0, hb))
	send(srcB, mbpFrame(core.PortSnapshot, 1, ch, 6, wire.TypeHeartbeat, 16, 0, hb))
	// A real 2 -> 9 publisher gap in era 6.
	send(srcA, mbpFrame(core.PortMktData, 3, ch, 6, wire.TypeLevelUpdate, 48, 0, lu(9)))
	e.Flush()
	e.EndRun()
	if viol, _ := countByStatus(t, ac.findings, "MBP.DELTA.PERINSTR_DENSITY"); viol != 1 {
		t.Errorf("a real gap after a reset that an address behind it crossed later: got %d violation(s), want 1", viol)
	}
}

// A run of datagrams of an era the port left, longer than the reorder window,
// is the channel's series, and the port enters that era. The checker dropped
// the first datagrams of that run itself, so the era starts tainted: the levels
// of a group whose SnapshotBegin it dropped are Unverifiable, not orphans.
func TestMBPStragglerRunEntersEraTainted(t *testing.T) {
	hb := func(b *wb.Body) { b.U32(0).U64(0).Pad(4) }
	const ch = 1
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, ch, 1, wire.TypeHeartbeat, 16, 0, hb),
		// A complete group in era 2, so that a later orphan is not a cold start.
		mbpFrame(core.PortSnapshot, 0, ch, 2, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 1, 6, 0, 0)),
		mbpFrame(core.PortSnapshot, 1, ch, 2, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(6, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 2, ch, 2, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 6)),
	}
	// The channel returns to Reset Count 1 with a 20-level group, one message
	// per datagram.
	const levels = 20
	steps = append(steps, mbpFrame(core.PortSnapshot, 1, ch, 1, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, levels, 7, 0, 0)))
	for i := 0; i < levels; i++ {
		steps = append(steps, mbpFrame(core.PortSnapshot, uint64(2+i), ch, 1, wire.TypeSnapshotLevel, 32, 1,
			mbpSnapLevel(7, int64(1000+i), 5, mbpClearSideBid)))
	}
	steps = append(steps, mbpFrame(core.PortSnapshot, uint64(2+levels), ch, 1, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 7)))
	_, fs := runMBPSteps(t, steps)
	if viol, unver := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 0 || unver == 0 {
		t.Errorf("a group whose SnapshotBegin the checker dropped: got %d Violation / %d Unverifiable, want 0 / more than 0",
			viol, unver)
	}
}

// --- channels sharing one snapshot port ---

// The non-interleaving rule is about one instrument stream. A channel is an
// independent state machine with its own snapshot cycle, and the frame header
// carries `Channel ID` precisely because a deployment may carry more than one on a
// port — so two conformant channels interleaving groups there are conformant.
func TestMBPTwoChannelsShareOneSnapshotPort(t *testing.T) {
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 1, 7, 0, 0)),
		mbpFrame(core.PortSnapshot, 1, 1, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(2, 20, 1, 8, 0, 0)),
		mbpFrame(core.PortSnapshot, 2, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 3, 1, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(8, 2000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 4, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 7)),
		mbpFrame(core.PortSnapshot, 5, 1, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(2, 20, 8)),
	}
	e, fs := runMBPSteps(t, steps)
	if viol, unver := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 0 || unver != 0 {
		t.Errorf("two conformant channels on one snapshot port: got %d Violation / %d Unverifiable, want 0 / 0",
			viol, unver)
	}
	// And neither group was discarded: both instruments hold an adopted baseline.
	for _, k := range []mbpInstrKey{{ch: 0, instrID: 1}, {ch: 1, instrID: 2}} {
		if in, ok := e.mbp.instr[k]; !ok || !in.baseSet {
			t.Errorf("channel %d instrument %d: group was dropped rather than adopted", k.ch, k.instrID)
		}
	}
}

// Interleaving two instruments **on one channel** is what the spec forbids, and it
// still fires.
func TestMBPInterleavedGroupsOnOneChannelStillFire(t *testing.T) {
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 1, 7, 0, 0)),
		mbpFrame(core.PortSnapshot, 1, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(2, 20, 1, 8, 0, 0)),
	}
	_, fs := runMBPSteps(t, steps)
	if viol, _ := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE"); viol == 0 {
		t.Error("a Begin while the same channel's group is open must be reported")
	}
}

// A capture that ends mid-group is the ordinary case, not publisher misconduct —
// but it is not nothing either, and silence let the real fixture's 39th group
// disappear unremarked.
func TestMBPUnclosedGroupAtEndOfRun(t *testing.T) {
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 2, 7, 0, 0)),
		mbpFrame(core.PortSnapshot, 1, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
	}
	_, fs := runMBPSteps(t, steps)
	viol, unver := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE")
	if viol != 0 || unver != 1 {
		t.Errorf("truncated group at end of run: got %d Violation / %d Unverifiable, want 0 / 1", viol, unver)
	}
}

// --- the per-instrument tracker ---

// A late duplicate must not rewind the tracker. It used to: the next legitimate
// delta then reported a gap that never happened, and the journal went
// non-monotonic so the replay applied a stale quantity and the oracle blamed the
// publisher for it.
func TestMBPLateDuplicateDoesNotRewindTracker(t *testing.T) {
	tp := newTape().
		delta(1, mbpClearSideBid, mbpActionNew, 1000, 5).
		delta(2, mbpClearSideBid, mbpActionChange, 1000, 6).
		delta(3, mbpClearSideBid, mbpActionChange, 1000, 7).
		delta(1, mbpClearSideBid, mbpActionNew, 1000, 5). // late duplicate of seq 1
		delta(4, mbpClearSideBid, mbpActionChange, 1000, 8)

	e, fs := runMBPSteps(t, tp.steps)
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.PERINSTR_DENSITY"); viol != 0 {
		t.Errorf("a dense series interrupted by a duplicate produced %d density violation(s)", viol)
	}

	in := e.mbp.get(mbpInstrKey{ch: 0, instrID: 1}, e.curCaptureEpoch, e.mbpLossNow(0))
	if in.lastSeq != 4 {
		t.Errorf("tracker is at %d, want 4 (the duplicate must not move it)", in.lastSeq)
	}
	var js []uint32
	for _, ent := range in.journal {
		js = append(js, ent.perSeq)
	}
	for i := 1; i < len(js); i++ {
		if js[i] <= js[i-1] {
			t.Fatalf("journal is not monotonic: %v — stateAsOf would replay a stale quantity", js)
		}
	}
	// The discarded duplicate carried quantity 5; the accepted series ends at 8.
	if got := in.book.levels[mbpLevelKey{side: mbpClearSideBid, price: 1000}]; got != 8 {
		t.Errorf("ladder holds quantity %d, want 8 (the duplicate must not be applied)", got)
	}
	// And the instrument stays comparable: a discarded duplicate costs nothing.
	if in.gapped {
		t.Error("a duplicate the subscriber discards must not mark the instrument gapped")
	}
}

// A malformed `BookClear` is one defect and must produce one finding. Its
// `Per-Instrument Seq` is readable whatever its scope/side combination says, so
// skipping the tracker made the next well-formed delta a second, wrongly-named
// finding.
func TestMBPMalformedBookClearAdvancesTracker(t *testing.T) {
	tp := newTape().
		delta(1, mbpClearSideBid, mbpActionNew, 1000, 5).
		clear(2, mbpClearSideBoth, mbpScopeFromPrice, 999). // malformed
		delta(3, mbpClearSideBid, mbpActionChange, 1000, 6)

	_, fs := runMBPSteps(t, tp.steps)
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.ABSOLUTE_APPLY"); viol != 1 {
		t.Errorf("malformed BookClear: got %d ABSOLUTE_APPLY violation(s), want 1", viol)
	}
	if viol, _ := countByStatus(t, fs, "MBP.DELTA.PERINSTR_DENSITY"); viol != 0 {
		t.Errorf("malformed BookClear produced %d spurious density violation(s)", viol)
	}
}

// --- registry consistency ---

// A finding whose rule is not registered for the feed it fired against has no
// `rule_info` row, and the Grafana join drops it silently. `InstrumentReset` is
// byte-identical across the two feeds, both specs state the anchor requirement,
// and tier1's case is not feed-gated — so the registry has to agree.
func TestMBPResetAnchorRuleIsRegisteredForMBP(t *testing.T) {
	ir := func(b *wb.Body) {
		b.U32(1).U16(1).Pad(2)
		b.U64(999) // New Anchor Seq, against frame seq 0
		b.U64(0)
	}
	_, fs := runMBPSteps(t, []mbpStep{
		mbpFrame(core.PortMktData, 0, 0, 0, wire.TypeInstrReset, 28, 0, ir),
	})

	for _, f := range fs {
		if f.RuleID != "RESET.ANCHOR_SEQ_IS_CURRENT_FRAME" {
			continue
		}
		meta, ok := core.Lookup(f.RuleID)
		if !ok {
			t.Fatal("rule is not in the registry")
		}
		for _, fd := range meta.Feeds {
			if fd == f.Feed {
				return
			}
		}
		t.Fatalf("emitted with feed=%s but the registry lists %v", f.Feed, meta.Feeds)
	}
	t.Fatal("the rule never fired under feed=mbp")
}

// --- the two ends of a capture, which pull in opposite directions ---

// A running publisher's snapshot port is always mid-group, so a capture's first
// levels belong to a group whose `SnapshotBegin` predates the recorder. Both
// preserved Phoenix captures open this way; that was their whole count (#65).
func TestMBPCaptureHeadOrphansAreUnverifiable(t *testing.T) {
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 1, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1001, 5, mbpClearSideAsk)),
		mbpFrame(core.PortSnapshot, 2, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 7)),
		// The run's first Begin. Everything from here on is judged normally.
		mbpFrame(core.PortSnapshot, 3, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 20, 1, 8, 0, 0)),
		mbpFrame(core.PortSnapshot, 4, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(8, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 5, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 20, 8)),
	}
	_, fs := runMBPSteps(t, steps)
	viol, unver := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE")
	if viol != 0 || unver != 3 {
		t.Errorf("head partial group: got %d Violation / %d Unverifiable, want 0 / 3", viol, unver)
	}
	// Visible in `unverifiable_by_reason`, never absent: a silently shrinking
	// denominator is this forgiveness's own failure mode.
	if got := countByReason(fs, "MBP.SNAP.GROUP_STRUCTURE", core.ReasonColdStart); got != 3 {
		t.Errorf("head orphans carried %d cold_start reason(s), want 3", got)
	}
}

// The other end. An `InstrumentReset` discards the open snapshot group of its
// instrument (spec, *Instrument Reset* step 1). The publisher can complete that
// group (option a). The reset uses the mktdata port and the group the snapshot
// port, so the engine can read the reset before the rest of a group that the
// publisher sent first (malbeclabs/hyperliquid#745). The group keeps its tail:
// the engine grades its structure, and the oracle does not compare it with the
// ladder after the reset. **A blanket forgive of orphans still fails here:** an
// orphan after the group closes is a violation (malbeclabs/phoenix#163).
func TestMBPResetKeepsTheTailOfItsGroup(t *testing.T) {
	const (
		rule   = "MBP.SNAP.GROUP_STRUCTURE"
		oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	)
	tail := func(resetInstr, total uint32) []mbpStep {
		return []mbpStep{
			// The group captures the book at mktdata 10. The reset comes after it, at
			// mktdata 11, so it makes the group stale.
			mbpFrame(core.PortSnapshot, 0, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, total, 7, 0, 0)),
			mbpFrame(core.PortSnapshot, 1, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
			mbpFrame(core.PortMktData, 11, 0, 0, wire.TypeInstrReset, 28, 0, mbpInstrReset(resetInstr, 11)),
			mbpFrame(core.PortSnapshot, 2, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1001, 5, mbpClearSideBid)),
			mbpFrame(core.PortSnapshot, 3, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1002, 5, mbpClearSideBid)),
			mbpFrame(core.PortSnapshot, 4, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 10, 7)),
		}
	}
	passes := func(fs []core.Finding) int {
		n := 0
		for _, f := range fs {
			if f.RuleID == rule && f.Status == core.Pass {
				n++
			}
		}
		return n
	}

	_, fs := runMBPSteps(t, tail(1, 3))
	if viol, unver := countByStatus(t, fs, rule); viol != 0 || unver != 0 || passes(fs) != 1 {
		t.Errorf("group completed after its reset: got %d Violation / %d Unverifiable / %d Pass, want 0 / 0 / 1",
			viol, unver, passes(fs))
	}
	if got := countByReason(fs, oracle, core.ReasonTransition); got != 1 {
		t.Errorf("group completed after its reset: got %d %s transition finding(s), want 1", got, oracle)
	}

	// A reset of another instrument discards nothing: step 1 is scoped to `I`.
	_, other := runMBPSteps(t, tail(2, 3))
	if viol, unver := countByStatus(t, other, rule); viol != 0 || unver != 0 {
		t.Errorf("another instrument's reset: got %d Violation / %d Unverifiable, want 0 / 0", viol, unver)
	}
	if got := countByReason(other, oracle, core.ReasonTransition); got != 0 {
		t.Errorf("another instrument's reset: got %d %s transition finding(s), want 0", got, oracle)
	}

	// The discarded group still owes the level count that its SnapshotBegin
	// declares.
	_, under := runMBPSteps(t, tail(1, 4))
	if viol, _ := countByStatus(t, under, rule); viol != 1 {
		t.Errorf("discarded group with 3 of 4 levels: got %d Violation(s), want 1", viol)
	}

	// After the group closes, a level with no open SnapshotBegin is an orphan.
	_, orphan := runMBPSteps(t, append(tail(1, 3),
		mbpFrame(core.PortSnapshot, 5, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1003, 5, mbpClearSideBid))))
	if viol, _ := countByStatus(t, orphan, rule); viol != 1 {
		t.Errorf("orphan after the discarded group: got %d Violation(s), want 1", viol)
	}
}

// The publisher can also stop the group of the instrument that it resets
// (option b). The group then has no SnapshotEnd, and the next SnapshotBegin is
// of another instrument. That is not an interleave.
func TestMBPResetDiscardedGroupWithoutEndIsUnverifiable(t *testing.T) {
	const rule = "MBP.SNAP.GROUP_STRUCTURE"
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 10, 3, 7, 0, 0)),
		mbpFrame(core.PortSnapshot, 1, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortMktData, 11, 0, 0, wire.TypeInstrReset, 28, 0, mbpInstrReset(1, 11)),
		mbpFrame(core.PortSnapshot, 2, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(2, 11, 1, 8, 0, 0)),
		mbpFrame(core.PortSnapshot, 3, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(8, 2000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 4, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(2, 11, 8)),
	}
	_, fs := runMBPSteps(t, steps)
	if viol, _ := countByStatus(t, fs, rule); viol != 0 {
		t.Errorf("group stopped after its reset: got %d Violation(s), want 0", viol)
	}
	if got := countByReason(fs, rule, core.ReasonTransition); got != 1 {
		t.Errorf("group stopped after its reset: got %d transition finding(s), want 1", got)
	}

	// Without the reset, the same datagrams are an interleave.
	_, interleave := runMBPSteps(t, append(steps[:2:2], steps[3:]...))
	if viol, _ := countByStatus(t, interleave, rule); viol != 1 {
		t.Errorf("interleave with no reset: got %d Violation(s), want 1", viol)
	}

	// The next group is usually the same instrument's recovery snapshot. The
	// stopped group gets its finding then too.
	recovery := []mbpStep{
		steps[0], steps[1], steps[2],
		mbpFrame(core.PortSnapshot, 2, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 11, 1, 8, 0, 0)),
		mbpFrame(core.PortSnapshot, 3, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(8, 2000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 4, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 11, 8)),
	}
	_, same := runMBPSteps(t, recovery)
	if viol, _ := countByStatus(t, same, rule); viol != 0 {
		t.Errorf("group stopped before its recovery: got %d Violation(s), want 0", viol)
	}
	if got := countByReason(same, rule, core.ReasonTransition); got != 1 {
		t.Errorf("group stopped before its recovery: got %d transition finding(s), want 1", got)
	}
}

// mbpInstrReset is the body of an InstrumentReset of instrID with New Anchor Seq
// newAnchor.
func mbpInstrReset(instrID uint32, newAnchor uint64) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U32(instrID).U16(1).Pad(2)
		b.U64(newAnchor)
		b.U64(0) // Timestamp
	}
}

// The recovery snapshot that an InstrumentReset requires is not the group that
// the reset discards. The publisher sends the reset first and the recovery group
// after it, with Anchor Seq equal to New Anchor Seq. The two travel on different
// ports, so the engine can classify the SnapshotBegin before the reset. A
// captured publisher did this: the engine discarded the recovery group and
// reported each of its levels and its End as an orphan.
func TestMBPRecoverySnapshotBeforeItsResetIsKept(t *testing.T) {
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, 0, 0, wire.TypeSnapshotBegin, 40, 1, mbpSnapBegin(1, 11, 2, 7, 0, 0)),
		mbpFrame(core.PortMktData, 11, 0, 0, wire.TypeInstrReset, 28, 0, mbpInstrReset(1, 11)),
		mbpFrame(core.PortSnapshot, 1, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 2, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1001, 5, mbpClearSideAsk)),
		mbpFrame(core.PortSnapshot, 3, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, 11, 7)),
	}
	_, fs := runMBPSteps(t, steps)
	if viol, unver := countByStatus(t, fs, "MBP.SNAP.GROUP_STRUCTURE"); viol != 0 || unver != 0 {
		t.Errorf("recovery group classified before its reset: got %d Violation / %d Unverifiable, want 0 / 0",
			viol, unver)
	}
}

// A recovery group that the engine completes before it classifies its
// InstrumentReset is not diffed against the ladder that the reset discards
// (#152). The publisher sends the reset at mktdata 3 and then the recovery group
// with Anchor Seq 3. The group's ladder is not the pre-reset ladder, and it is
// conformant: the reset exists because the two differ. The group is complete when
// the delta port is still at 2, so the diff is unverifiable/pending, not a
// violation. After the reset the instrument starts again, and a later group
// compares again.
func TestMBPRecoveryGroupBeforeItsResetIsNotDiffed(t *testing.T) {
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	snap := uint64(0)
	group := func(anchor uint64, snapID, lastK uint32, levels ...[3]int64) []mbpStep {
		out := []mbpStep{mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotBegin, 40, 1,
			mbpSnapBegin(1, anchor, uint32(len(levels)), snapID, lastK, 0))}
		snap++
		for _, l := range levels {
			out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotLevel, 32, 1,
				mbpSnapLevel(snapID, l[0], uint64(l[1]), uint8(l[2]))))
			snap++
		}
		out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, anchor, snapID)))
		snap++
		return out
	}
	delta := func(mkSeq uint64, perSeq uint32, price, qty int64) mbpStep {
		return mbpFrame(core.PortMktData, mkSeq, 0, 0, wire.TypeLevelUpdate, 48, 0,
			mbpLevelUpdate(1, mbpClearSideBid, mbpActionNew, perSeq, price, uint64(qty)))
	}
	var steps []mbpStep
	steps = append(steps, delta(1, 1, 100, 5))
	steps = append(steps, group(1, 1, 1, bid(100, 5))...) // baseline
	steps = append(steps, delta(2, 2, 101, 5))
	steps = append(steps, group(2, 2, 2, bid(100, 5), bid(101, 5))...) // compares: pass
	// The recovery group, complete before the engine classifies mktdata 3.
	steps = append(steps, group(3, 3, 2, bid(200, 7))...)
	steps = append(steps, mbpFrame(core.PortMktData, 3, 0, 0, wire.TypeInstrReset, 28, 0, mbpInstrReset(1, 3)))
	// After the reset: a group becomes the baseline, a delta, and a group that
	// compares.
	steps = append(steps, group(3, 4, 2, bid(200, 7))...)
	steps = append(steps, delta(4, 3, 201, 1))
	steps = append(steps, group(4, 5, 3, bid(200, 7), bid(201, 1))...)

	_, fs := runMBPSteps(t, steps)
	if viol, _ := countByStatus(t, fs, oracle); viol != 0 {
		t.Errorf("recovery group completed before its reset: %d violation(s), want 0", viol)
	}
	if got := countByReason(fs, oracle, core.ReasonTransition); got != 1 {
		t.Errorf("recovery group completed before its reset: %d transition, want 1", got)
	}
	pass := 0
	for _, f := range fs {
		if f.RuleID == oracle && f.Status == core.Pass {
			pass++
		}
	}
	if pass != 2 {
		t.Errorf("%d pass(es), want 2 (one before the reset and one after it)", pass)
	}
}

// A held mismatch is a violation when the mktdata series reaches the anchor and
// no reset came. Here the delta port is at 2 when the group completes, the group's
// Anchor Seq is 3, and mktdata 3 is a delta of another instrument.
func TestMBPHeldMismatchIsAViolationAtTheAnchor(t *testing.T) {
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	snap := uint64(0)
	group := func(anchor uint64, snapID, lastK uint32, levels ...[3]int64) []mbpStep {
		out := []mbpStep{mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotBegin, 40, 1,
			mbpSnapBegin(1, anchor, uint32(len(levels)), snapID, lastK, 0))}
		snap++
		for _, l := range levels {
			out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotLevel, 32, 1,
				mbpSnapLevel(snapID, l[0], uint64(l[1]), uint8(l[2]))))
			snap++
		}
		out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, anchor, snapID)))
		snap++
		return out
	}
	delta := func(mkSeq uint64, instrID, perSeq uint32, price, qty int64) mbpStep {
		return mbpFrame(core.PortMktData, mkSeq, 0, 0, wire.TypeLevelUpdate, 48, 0,
			mbpLevelUpdate(instrID, mbpClearSideBid, mbpActionNew, perSeq, price, uint64(qty)))
	}

	t.Run("mktdata reaches the anchor", func(t *testing.T) {
		snap = 0
		var steps []mbpStep
		steps = append(steps, delta(1, 1, 1, 100, 5))
		steps = append(steps, group(1, 1, 1, bid(100, 5))...) // baseline
		steps = append(steps, delta(2, 1, 2, 101, 5))
		// The deltas say 5 at 101. The group says 9.
		steps = append(steps, group(3, 2, 2, bid(100, 5), bid(101, 9))...)
		steps = append(steps, delta(3, 2, 1, 50, 1))
		_, fs := runMBPSteps(t, steps)
		if viol, _ := countByStatus(t, fs, oracle); viol != 1 {
			t.Errorf("mismatch, no reset, mktdata at the anchor later: %d violation(s), want 1", viol)
		}
	})

	// The delta port is one datagram short of each group's anchor when the group
	// completes, and every group is wrong. Each mismatch is decided by the next
	// delta. The last one waits at the end of the run.
	t.Run("delta port always one short", func(t *testing.T) {
		snap = 0
		var steps []mbpStep
		steps = append(steps, delta(1, 1, 1, 100, 5))
		steps = append(steps, group(1, 1, 1, bid(100, 5))...)
		for i := uint32(2); i <= 6; i++ {
			steps = append(steps, delta(uint64(i), 1, i, 100+int64(i), 5))
			lv := [][3]int64{bid(100, 5)}
			for j := uint32(2); j <= i; j++ {
				lv = append(lv, bid(100+int64(j), 9))
			}
			steps = append(steps, group(uint64(i)+1, i, i, lv...)...)
		}
		_, fs := runMBPSteps(t, steps)
		viol, _ := countByStatus(t, fs, oracle)
		if pending := countByReason(fs, oracle, core.ReasonPending); viol != 4 || pending != 1 {
			t.Errorf("5 wrong groups, delta port one short of each: %d violation(s) and %d pending, want 4 and 1", viol, pending)
		}
	})

	// The mktdata port enters a new Reset Count before it reaches the anchor. Its
	// Sequence Number 10 in the new era is not comparable with Anchor Seq 3 of the
	// old era, so the mismatch is pending.
	t.Run("new era before the anchor", func(t *testing.T) {
		snap = 0
		var steps []mbpStep
		steps = append(steps, delta(1, 1, 1, 100, 5))
		steps = append(steps, group(1, 1, 1, bid(100, 5))...)
		steps = append(steps, delta(2, 1, 2, 101, 5))
		steps = append(steps, group(3, 2, 2, bid(100, 5), bid(101, 9))...)
		steps = append(steps, mbpFrame(core.PortMktData, 10, 0, 1, wire.TypeLevelUpdate, 48, 0,
			mbpLevelUpdate(2, mbpClearSideBid, mbpActionNew, 1, 50, 1)))
		_, fs := runMBPSteps(t, steps)
		viol, _ := countByStatus(t, fs, oracle)
		if pending := countByReason(fs, oracle, core.ReasonPending); viol != 0 || pending != 1 {
			t.Errorf("new era before the anchor: %d violation(s) and %d pending, want 0 and 1", viol, pending)
		}
	})
}

// A lost InstrumentReset leaves no gap in the instrument's Per-Instrument Seq. The
// publisher sends the reset at mktdata 3 and then a recovery group with Anchor Seq
// 3 and a new ladder. Datagram 3 is lost, and mktdata 4, a delta of another
// instrument, shows the gap. The engine still holds the ladder from before the
// reset, so the recovery group differs from it. The loss explains the mismatch, so
// it is unverifiable, reason loss (#154). The group completes before the gap is
// seen (the mismatch is held) or after it.
func TestMBPLostResetMismatchIsLoss(t *testing.T) {
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	for _, c := range []struct {
		held, admitted, earlierDrop bool
	}{
		{held: true}, {held: false},
		{held: true, admitted: true}, {held: false, admitted: true},
		{held: true, earlierDrop: true}, {held: false, earlierDrop: true},
	} {
		held := c.held
		base := uint64(0)
		if c.earlierDrop {
			base = 1
		}
		snap := uint64(0)
		group := func(anchor uint64, snapID, lastK uint32, levels ...[3]int64) []mbpStep {
			out := []mbpStep{mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotBegin, 40, 1,
				mbpSnapBegin(1, anchor, uint32(len(levels)), snapID, lastK, 0))}
			snap++
			for _, l := range levels {
				out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotLevel, 32, 1,
					mbpSnapLevel(snapID, l[0], uint64(l[1]), uint8(l[2]))))
				snap++
			}
			out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, anchor, snapID)))
			snap++
			return out
		}
		delta := func(mkSeq uint64, instrID, perSeq uint32, price, qty int64) mbpStep {
			return mbpFrame(core.PortMktData, mkSeq, 0, 0, wire.TypeLevelUpdate, 48, 0,
				mbpLevelUpdate(instrID, mbpClearSideBid, mbpActionNew, perSeq, price, uint64(qty)))
		}
		var steps []mbpStep
		steps = append(steps, delta(1, 1, 1, 100, 5))
		steps = append(steps, group(1, 1, 1, bid(100, 5))...)
		steps = append(steps, delta(2, 1, 2, 101, 5))
		steps = append(steps, group(2, 2, 2, bid(100, 5), bid(101, 5))...)
		if c.earlierDrop {
			// A drop the recorder admitted before the baseline below. It owns
			// no loss after that baseline.
			steps = append(steps, mbpCaptureDrop, delta(3, 1, 3, 102, 5))
			steps = append(steps, group(3, 3, 3, bid(100, 5), bid(101, 5), bid(102, 5))...)
		}
		if c.admitted {
			// The recorder admits that it did not write mktdata 3, the reset.
			// The recovery group has more than one datagram, and the first of
			// them spends the snapshot port's capture-loss flag.
			steps = append(steps, mbpCaptureDrop)
		}
		other := delta(4+base, 2, 1, 50, 1)
		recovery := group(3+base, 3+uint32(base), 2+uint32(base), bid(200, 7), bid(201, 3))
		if held {
			steps = append(steps, recovery...)
			steps = append(steps, other)
		} else {
			steps = append(steps, other)
			steps = append(steps, recovery...)
		}
		_, fs := runMBPSteps(t, steps)
		viol, _ := countByStatus(t, fs, oracle)
		want, other2 := core.ReasonLoss, core.ReasonCaptureLoss
		if c.admitted {
			want, other2 = other2, want
		}
		if got, wrong := countByReason(fs, oracle, want), countByReason(fs, oracle, other2); viol != 0 || got != 1 || wrong != 0 {
			t.Errorf("held=%v admitted=%v earlier drop=%v: lost reset, conformant recovery group: %d violation(s), %d %s and %d %s, want 0, 1 and 0",
				held, c.admitted, c.earlierDrop, viol, got, want, wrong, other2)
		}
	}
}

// mbpGroupAndDelta returns step builders for one channel: group sends a snapshot
// group on the snapshot port, and delta sends one LevelUpdate on mktdata.
func mbpGroupAndDelta() (group func(anchor uint64, snapID, lastK uint32, levels ...[3]int64) []mbpStep, delta func(mkSeq uint64, instrID, perSeq uint32, price, qty int64) mbpStep) {
	snap := uint64(0)
	group = func(anchor uint64, snapID, lastK uint32, levels ...[3]int64) []mbpStep {
		out := []mbpStep{mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotBegin, 40, 1,
			mbpSnapBegin(1, anchor, uint32(len(levels)), snapID, lastK, 0))}
		snap++
		for _, l := range levels {
			out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotLevel, 32, 1,
				mbpSnapLevel(snapID, l[0], uint64(l[1]), uint8(l[2]))))
			snap++
		}
		out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, anchor, snapID)))
		snap++
		return out
	}
	delta = func(mkSeq uint64, instrID, perSeq uint32, price, qty int64) mbpStep {
		return mbpFrame(core.PortMktData, mkSeq, 0, 0, wire.TypeLevelUpdate, 48, 0,
			mbpLevelUpdate(instrID, mbpClearSideBid, mbpActionNew, perSeq, price, uint64(qty)))
	}
	return group, delta
}

// The mktdata port drains ahead of the snapshot port. The publisher sends a
// reset at mktdata 3, which is lost. The engine classifies mktdata 4 and counts
// the gap before it completes the periodic group with Anchor Seq 2. That group
// becomes the baseline. The recovery group with Anchor Seq 5 then differs from
// it. Mktdata 3 is after the baseline's anchor and at or below the group's, so it
// can be the reset, and the mismatch is unverifiable, reason loss. The engine
// counted the gap before it adopted the baseline, so a mark of the loss counter
// at adoption does not show it. The group completes before mktdata 5 (the
// mismatch is held) or after it.
func TestMBPGapCountedBeforeTheBaselineIsLoss(t *testing.T) {
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	for _, held := range []bool{true, false} {
		group, delta := mbpGroupAndDelta()
		var steps []mbpStep
		steps = append(steps, delta(1, 1, 1, 100, 5))
		steps = append(steps, group(1, 1, 1, bid(100, 5))...)
		steps = append(steps, delta(2, 1, 2, 101, 5))
		// Mktdata 3, the reset, is lost. Mktdata 4 shows the gap.
		steps = append(steps, delta(4, 2, 1, 50, 1))
		steps = append(steps, group(2, 2, 2, bid(100, 5), bid(101, 5))...)
		recovery := group(5, 3, 2, bid(200, 7), bid(201, 3))
		next := delta(5, 2, 2, 51, 1)
		if held {
			steps = append(steps, recovery...)
			steps = append(steps, next)
		} else {
			steps = append(steps, next)
			steps = append(steps, recovery...)
		}
		_, fs := runMBPSteps(t, steps)
		viol, _ := countByStatus(t, fs, oracle)
		if loss := countByReason(fs, oracle, core.ReasonLoss); viol != 0 || loss != 1 {
			t.Errorf("held=%v: gap counted before the baseline, conformant recovery group: %d violation(s) and %d loss, want 0 and 1", held, viol, loss)
		}
	}
}

// A loss between the anchors does not decide a mismatch that can still wait. The
// baseline has Anchor Seq 2, and mktdata 3, a delta of another instrument, is
// lost. The recovery group with Anchor Seq 6 completes while the delta port is at
// 4, so the mismatch is held. Then mktdata 5 and the InstrumentReset at mktdata 6
// arrive. The reset is late, not lost, so the reason is transition, not loss.
func TestMBPLateResetAfterALossIsATransition(t *testing.T) {
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	group, delta := mbpGroupAndDelta()
	var steps []mbpStep
	steps = append(steps, delta(1, 1, 1, 100, 5))
	steps = append(steps, group(1, 1, 1, bid(100, 5))...)
	steps = append(steps, delta(2, 1, 2, 101, 5))
	steps = append(steps, group(2, 2, 2, bid(100, 5), bid(101, 5))...)
	// Mktdata 3 is lost. Mktdata 4 shows the gap.
	steps = append(steps, delta(4, 2, 1, 50, 1))
	steps = append(steps, group(6, 3, 2, bid(200, 7), bid(201, 3))...)
	steps = append(steps, delta(5, 2, 2, 51, 1))
	steps = append(steps, mbpFrame(core.PortMktData, 6, 0, 0, wire.TypeInstrReset, 28, 0, mbpInstrReset(1, 6)))
	_, fs := runMBPSteps(t, steps)
	viol, _ := countByStatus(t, fs, oracle)
	transition, loss := countByReason(fs, oracle, core.ReasonTransition), countByReason(fs, oracle, core.ReasonLoss)
	if viol != 0 || transition != 1 || loss != 0 {
		t.Errorf("late reset after a loss: %d violation(s), %d transition and %d loss, want 0, 1 and 0", viol, transition, loss)
	}
}

// A gap after the group's Anchor Seq does not excuse a mismatch. The group is the
// ladder after every mktdata datagram at or below its anchor, so a datagram after
// it cannot discard the ladder that the group shows. The engine classifies the
// gap before it completes the wrong group. The mismatch cannot wait here: the
// instrument's delta at its Last Instrument Seq is mktdata 2, its anchor, so the
// series is at the anchor before the group can compare.
func TestMBPGapAfterTheGroupsAnchorDoesNotExcuseAMismatch(t *testing.T) {
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	group, delta := mbpGroupAndDelta()
	var steps []mbpStep
	steps = append(steps, delta(1, 1, 1, 100, 5))
	steps = append(steps, group(1, 1, 1, bid(100, 5))...)
	steps = append(steps, delta(2, 1, 2, 101, 5))
	// Mktdata 3 is lost. Mktdata 4 shows the gap.
	steps = append(steps, delta(4, 2, 1, 50, 1))
	// The deltas say 5 at 101. The group says 9.
	steps = append(steps, group(2, 2, 2, bid(100, 5), bid(101, 9))...)
	_, fs := runMBPSteps(t, steps)
	if viol, _ := countByStatus(t, fs, oracle); viol != 1 {
		t.Errorf("gap after the group's anchor, then a mismatch: %d violation(s), want 1", viol)
	}
}

// A market-data loss before the baseline does not excuse a later mismatch. The
// baseline is adopted after the gap, so the ladder it starts is complete. The
// mismatch is a violation, whether the delta port reaches the anchor before the
// group completes or after it.
func TestMBPLossBeforeTheBaselineDoesNotExcuseAMismatch(t *testing.T) {
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	for _, held := range []bool{true, false} {
		snap := uint64(0)
		group := func(anchor uint64, snapID, lastK uint32, levels ...[3]int64) []mbpStep {
			out := []mbpStep{mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotBegin, 40, 1,
				mbpSnapBegin(1, anchor, uint32(len(levels)), snapID, lastK, 0))}
			snap++
			for _, l := range levels {
				out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotLevel, 32, 1,
					mbpSnapLevel(snapID, l[0], uint64(l[1]), uint8(l[2]))))
				snap++
			}
			out = append(out, mbpFrame(core.PortSnapshot, snap, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, anchor, snapID)))
			snap++
			return out
		}
		delta := func(mkSeq uint64, instrID, perSeq uint32, price, qty int64) mbpStep {
			return mbpFrame(core.PortMktData, mkSeq, 0, 0, wire.TypeLevelUpdate, 48, 0,
				mbpLevelUpdate(instrID, mbpClearSideBid, mbpActionNew, perSeq, price, uint64(qty)))
		}
		var steps []mbpStep
		steps = append(steps, delta(1, 1, 1, 100, 5))
		// mktdata 2 is lost; mktdata 3, a delta of another instrument, shows it.
		steps = append(steps, delta(3, 2, 1, 50, 1))
		steps = append(steps, group(3, 1, 1, bid(100, 5))...) // baseline after the gap
		steps = append(steps, delta(4, 1, 2, 101, 5))
		// The deltas say 5 at 101. The group says 9.
		wrong := group(5, 2, 2, bid(100, 5), bid(101, 9))
		next := delta(5, 2, 2, 51, 1)
		if held {
			steps = append(steps, wrong...)
			steps = append(steps, next)
		} else {
			steps = append(steps, next)
			steps = append(steps, wrong...)
		}
		_, fs := runMBPSteps(t, steps)
		if viol, _ := countByStatus(t, fs, oracle); viol != 1 {
			t.Errorf("held=%v: loss before the baseline, then a mismatch: %d violation(s), want 1", held, viol)
		}
	}
}

// The mktdata series of an older era has not reached an Anchor Seq of the group's
// era. The snapshot port enters the new Reset Count first. A group of the new era
// becomes the baseline, and it sets Last Instrument Seq without a delta, so the
// next group of the era is diffed while mktdata still holds Sequence Number 5 of
// the old era. That number is not comparable with the new era's Anchor Seq 2.
func TestMBPMismatchWaitsForTheMktdataOfTheGroupsEra(t *testing.T) {
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	snap := map[uint8]uint64{}
	group := func(era uint8, anchor uint64, snapID, lastK uint32, levels ...[3]int64) []mbpStep {
		next := func() uint64 { s := snap[era]; snap[era]++; return s }
		out := []mbpStep{mbpFrame(core.PortSnapshot, next(), 0, era, wire.TypeSnapshotBegin, 40, 1,
			mbpSnapBegin(1, anchor, uint32(len(levels)), snapID, lastK, 0))}
		for _, l := range levels {
			out = append(out, mbpFrame(core.PortSnapshot, next(), 0, era, wire.TypeSnapshotLevel, 32, 1,
				mbpSnapLevel(snapID, l[0], uint64(l[1]), uint8(l[2]))))
		}
		return append(out, mbpFrame(core.PortSnapshot, next(), 0, era, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(1, anchor, snapID)))
	}
	var steps []mbpStep
	for k := uint32(1); k <= 5; k++ {
		steps = append(steps, mbpFrame(core.PortMktData, uint64(k), 0, 1, wire.TypeLevelUpdate, 48, 0,
			mbpLevelUpdate(1, mbpClearSideBid, mbpActionNew, k, 100+int64(k), 5)))
	}
	// The new era on the snapshot port: a baseline, then a group with another
	// ladder at the same Last Instrument Seq.
	steps = append(steps, group(2, 1, 1, 4, bid(300, 1))...)
	steps = append(steps, group(2, 2, 2, 4, bid(400, 1))...)

	_, fs := runMBPSteps(t, steps)
	if viol, _ := countByStatus(t, fs, oracle); viol != 0 {
		t.Errorf("mismatch while mktdata is in the old era: %d violation(s), want 0", viol)
	}
	if got := countByReason(fs, oracle, core.ReasonPending); got != 1 {
		t.Errorf("mismatch while mktdata is in the old era: %d pending, want 1", got)
	}
}

// An orphan level names no instrument. Reporting 0 read as "instrument 0" and
// misattributed a real capture's burst to SOL during phoenix#163's diagnosis (#53).
// An orphan `SnapshotEnd` beside it *does* carry the field, so the flag has to
// discriminate rather than blanket every orphan as unknown.
func TestMBPOrphanLevelNamesNoInstrument(t *testing.T) {
	steps := []mbpStep{
		mbpFrame(core.PortSnapshot, 0, 0, 0, wire.TypeSnapshotLevel, 32, 1, mbpSnapLevel(7, 1000, 5, mbpClearSideBid)),
		mbpFrame(core.PortSnapshot, 1, 0, 0, wire.TypeSnapshotEnd, 20, 1, mbpSnapEnd(42, 10, 7)),
	}
	_, fs := runMBPSteps(t, steps)
	var without, with int
	for _, f := range fs {
		if f.RuleID != "MBP.SNAP.GROUP_STRUCTURE" {
			continue
		}
		if f.NoInstrumentID {
			without++
			if f.InstrumentID != 0 {
				t.Errorf("a finding carrying no instrument id still reports %d", f.InstrumentID)
			}
			continue
		}
		with++
		if f.InstrumentID != 42 {
			t.Errorf("orphan SnapshotEnd reported instrument %d, want 42 from its own field", f.InstrumentID)
		}
	}
	if without != 1 || with != 1 {
		t.Fatalf("got %d finding(s) with no id and %d with one, want 1 and 1", without, with)
	}
}
