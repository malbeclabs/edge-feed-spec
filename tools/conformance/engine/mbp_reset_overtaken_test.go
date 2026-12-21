package engine

import (
	"testing"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
)

// An InstrumentReset can overtake a whole snapshot group of its instrument,
// SnapshotBegin included: the reset uses the mktdata port and the group the
// snapshot port, and a shallow book puts the whole group in one datagram
// (#172). The group is anchored before New Anchor Seq, so it shows the ladder
// that the reset discards. It is marked as discarded when it opens, as a group
// open at the reset is. It is not compared and does not become the baseline. The
// recovery group, at New Anchor Seq, becomes the baseline, and a later group
// compares against it.
func TestMBPResetThatOvertakesTheWholeGroupDiscardsIt(t *testing.T) {
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	type run struct {
		snap  uint64
		steps []mbpStep
	}
	group := func(r *run, anchor uint64, snapID, lastK uint32, levels ...[3]int64) {
		r.steps = append(r.steps, mbpFrame(core.PortSnapshot, r.snap, 0, 0, wire.TypeSnapshotBegin, 40, 1,
			mbpSnapBegin(1, anchor, uint32(len(levels)), snapID, lastK, 0)))
		r.snap++
		for _, l := range levels {
			r.steps = append(r.steps, mbpFrame(core.PortSnapshot, r.snap, 0, 0, wire.TypeSnapshotLevel, 32, 1,
				mbpSnapLevel(snapID, l[0], uint64(l[1]), uint8(l[2]))))
			r.snap++
		}
		r.steps = append(r.steps, mbpFrame(core.PortSnapshot, r.snap, 0, 0, wire.TypeSnapshotEnd, 20, 1,
			mbpSnapEnd(1, anchor, snapID)))
		r.snap++
	}
	delta := func(r *run, mkSeq uint64, perSeq uint32, price, qty int64) {
		r.steps = append(r.steps, mbpFrame(core.PortMktData, mkSeq, 0, 0, wire.TypeLevelUpdate, 48, 0,
			mbpLevelUpdate(1, mbpClearSideBid, mbpActionNew, perSeq, price, uint64(qty))))
	}
	// build: a baseline, a delta, the reset at mktdata 3, then what reads after
	// it: the stale group (anchored at 2, the ladder the reset discards) when
	// stale, and the recovery group at 3. Then a delta and a group that compares.
	build := func(stale, staleAfterRecovery bool) []mbpStep {
		r := &run{}
		delta(r, 1, 1, 100, 5)
		group(r, 1, 1, 1, bid(100, 5)) // baseline
		delta(r, 2, 2, 101, 5)
		r.steps = append(r.steps, mbpFrame(core.PortMktData, 3, 0, 0, wire.TypeInstrReset, 28, 0, mbpInstrReset(1, 3)))
		if stale {
			group(r, 2, 2, 2, bid(100, 5), bid(101, 5))
		}
		group(r, 3, 3, 2, bid(200, 7)) // the recovery
		if staleAfterRecovery {
			group(r, 2, 4, 2, bid(100, 5), bid(101, 5))
		}
		delta(r, 4, 3, 201, 1)
		group(r, 4, 5, 3, bid(200, 7), bid(201, 1))
		return r.steps
	}
	passes := func(fs []core.Finding) int {
		n := 0
		for _, f := range fs {
			if f.RuleID == oracle && f.Status == core.Pass {
				n++
			}
		}
		return n
	}

	_, fs := runMBPSteps(t, build(true, false))
	for _, rule := range []string{"MBP.SNAP.GROUP_STRUCTURE", oracle} {
		if viol, _ := countByStatus(t, fs, rule); viol != 0 {
			t.Errorf("group overtaken by its reset: got %d %s Violation(s), want 0", viol, rule)
		}
	}
	if got := countByReason(fs, oracle, core.ReasonTransition); got != 1 {
		t.Errorf("group overtaken by its reset: got %d transition finding(s), want 1", got)
	}
	if got := passes(fs); got != 1 {
		t.Errorf("group overtaken by its reset: got %d Pass(es) after the recovery, want 1", got)
	}

	// With no stale group, the recovery is the baseline at once.
	_, direct := runMBPSteps(t, build(false, false))
	if viol, _ := countByStatus(t, direct, oracle); viol != 0 || countByReason(direct, oracle, core.ReasonTransition) != 0 || passes(direct) != 1 {
		t.Errorf("recovery with no stale group: got %d Violation / %d transition / %d Pass, want 0 / 0 / 1",
			viol, countByReason(direct, oracle, core.ReasonTransition), passes(direct))
	}

	// Once the recovery completes, the instrument no longer waits for it, so a
	// group anchored before the reset is not discarded: it is compared as any
	// group is, and its stale ladder is a violation, as on main.
	_, late := runMBPSteps(t, build(false, true))
	if got := countByReason(late, oracle, core.ReasonTransition); got != 0 {
		t.Errorf("stale group after the recovery: got %d transition finding(s), want 0", got)
	}
	if viol, _ := countByStatus(t, late, oracle); viol == 0 {
		t.Errorf("stale group after the recovery: got no Violation, want its stale ladder reported")
	}
}
