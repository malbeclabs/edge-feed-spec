package engine

// mbo_reset_group_test.go: an InstrumentReset that the engine reads while a
// snapshot group is open (malbeclabs/hyperliquid#745).
//
// The reset travels on the mktdata port and the group on the snapshot port. The
// engine reads each port on its own socket, so the reset can arrive before the
// rest of a group that the publisher sent first. Step 1 of the spec discards an
// open snapshot of the reset's own instrument only, and option (a) lets the
// publisher complete that snapshot.

import (
	"testing"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
)

const resetGroupOracle = "SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"

// A reset of instrument B does not end the open group of instrument A. The
// group completes and gets no grouping finding.
func TestResetOfAnotherInstrumentKeepsTheOpenGroup(t *testing.T) {
	const ch, instrA, instrB = uint8(1), uint32(700), uint32(701)
	e, ac := newMBOEngineW1()

	runStream(e, []streamEntry{
		mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 1), 1),
		flushEntry(),
		snapEntrySeq(buildSnapBeginFull(ch, instrA, 1, 2, 1, 1), 1),
		snapEntrySeq(buildSnapOrderFull(ch, 1, 1001, 100), 2),
		flushEntry(),
		// The publisher sent this reset after the End of A's group. The engine
		// reads it first.
		mktdataEntrySeq(buildInstrumentResetFrame(ch, instrB, 2), 2),
		flushEntry(),
		snapEntrySeq(buildSnapOrderFull(ch, 1, 1002, 200), 3),
		snapEntrySeq(buildSnapEndFull(ch, instrA, 1, 1), 4),
	})

	if v := violations(ac, "SNAP."); len(v) != 0 {
		t.Errorf("got %d SNAP violation(s), want 0: a reset of B ended the group of A%s", len(v), describe(v))
	}
	for _, f := range findingsFor(ac, "SNAP.BEGIN_ORDER_END_GROUPING") {
		t.Errorf("got a SNAP.BEGIN_ORDER_END_GROUPING finding for a complete group: %s", f.Detail)
	}
	// The group of A is an ordinary group: the oracle reports it, and not as a
	// group that a reset discarded.
	got := findingsFor(ac, resetGroupOracle)
	if len(got) != 1 {
		t.Fatalf("got %d %s finding(s), want 1 for the group of A%s", len(got), resetGroupOracle, describe(got))
	}
	if got[0].InstrumentID != instrA || got[0].Reason == core.ReasonTransition {
		t.Errorf("oracle finding for the group of A: instrument %d, reason %q; want instrument %d and a reason other than %q",
			got[0].InstrumentID, got[0].Reason, instrA, core.ReasonTransition)
	}
}

// A reset of instrument A discards the open group of A. The publisher can
// complete the group (option a). The engine grades the structure of the group,
// gives no false violation, and does not let the group seed the book or count
// as the recovery snapshot.
func TestResetOfItsInstrumentDiscardsTheOpenGroup(t *testing.T) {
	const ch, instrA = uint8(1), uint32(710)
	e, ac := newMBOEngineW1()

	runStream(e, []streamEntry{
		mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 1), 1),
		flushEntry(),
		snapEntrySeq(buildSnapBeginFull(ch, instrA, 1, 2, 1, 1), 1),
		snapEntrySeq(buildSnapOrderFull(ch, 1, 1001, 100), 2),
		flushEntry(),
		mktdataEntrySeq(buildInstrumentResetFrame(ch, instrA, 2), 2),
		flushEntry(),
		snapEntrySeq(buildSnapOrderFull(ch, 1, 1002, 200), 3),
		snapEntrySeq(buildSnapEndFull(ch, instrA, 1, 1), 4),
		flushEntry(),
	})

	if v := violations(ac, ""); len(v) != 0 {
		t.Errorf("got %d violation(s) for a group that the publisher completed after a reset, want 0%s", len(v), describe(v))
	}
	if !hasUnverifiable(ac, resetGroupOracle, core.ReasonTransition) {
		t.Errorf("the discarded group got no %s Unverifiable with reason %q%s",
			resetGroupOracle, core.ReasonTransition, describe(findingsFor(ac, resetGroupOracle)))
	}
	if dt := e.mbo.tracker(ch, instrA); dt.seeded || dt.bookTrusted {
		t.Error("the discarded group seeded the book of A: the reset discarded the book that the group shows")
	}
	if !e.mbo.tracker(ch, instrA).awaitingRecovery {
		t.Error("the discarded group was taken as the recovery snapshot of the reset")
	}

	// The recovery snapshot then completes the recovery.
	clearFindings(ac)
	runStream(e, []streamEntry{
		snapEntrySeq(buildSnapBeginFull(ch, instrA, 2, 0, 2, 1), 5),
		snapEntrySeq(buildSnapEndFull(ch, instrA, 2, 2), 6),
		flushEntry(),
		mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 2), 3),
	})
	if v := violations(ac, ""); len(v) != 0 {
		t.Errorf("got %d violation(s) after the recovery snapshot, want 0%s", len(v), describe(v))
	}
	if !hasPass(ac, "RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET") {
		t.Error("the recovery snapshot did not pass RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET")
	}
}

// The publisher can also stop the group of the instrument that it resets
// (option b). The group then has no SnapshotEnd. That is not a violation, and
// the group still gets a finding, at the next SnapshotBegin and at the end of
// the run.
func TestResetDiscardedGroupWithoutEndIsUnverifiable(t *testing.T) {
	const ch, instrA, instrC = uint8(1), uint32(720), uint32(721)
	next := map[string][]streamEntry{
		"next SnapshotBegin": {
			snapEntrySeq(buildSnapBeginFull(ch, instrC, 2, 0, 1, 0), 3),
			snapEntrySeq(buildSnapEndFull(ch, instrC, 2, 1), 4),
		},
		"end of run": {flushEntry()},
	}
	for name, last := range next {
		t.Run(name, func(t *testing.T) {
			e, ac := newMBOEngineW1()
			runStream(e, append([]streamEntry{
				mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 1), 1),
				flushEntry(),
				snapEntrySeq(buildSnapBeginFull(ch, instrA, 1, 2, 1, 1), 1),
				snapEntrySeq(buildSnapOrderFull(ch, 1, 1001, 100), 2),
				flushEntry(),
				mktdataEntrySeq(buildInstrumentResetFrame(ch, instrA, 2), 2),
				flushEntry(),
			}, last...))
			e.EndRun()

			if v := violations(ac, "SNAP.BEGIN_ORDER_END_GROUPING"); len(v) != 0 {
				t.Errorf("got %d violation(s) for a group that the publisher stopped after a reset, want 0%s", len(v), describe(v))
			}
			got := findingsFor(ac, "SNAP.BEGIN_ORDER_END_GROUPING")
			if len(got) != 1 || got[0].Status != core.Unverifiable || got[0].Reason != core.ReasonTransition {
				t.Errorf("want one SNAP.BEGIN_ORDER_END_GROUPING Unverifiable with reason %q for the stopped group%s",
					core.ReasonTransition, describe(got))
			}
		})
	}
}

// The recovery snapshot can arrive before its own reset: the publisher sends the
// reset first, and the two use different ports. The reset does not discard that
// group, and the group completes the recovery.
func TestRecoveryGroupBeforeItsResetIsKept(t *testing.T) {
	const ch, instrA = uint8(1), uint32(730)
	e, ac := newMBOEngineW1()

	runStream(e, []streamEntry{
		mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 1), 1),
		flushEntry(),
		// The reset waits in the mktdata reorder buffer. The SnapshotOrder pushes
		// the SnapshotBegin out of the snapshot reorder buffer, so the engine reads
		// the SnapshotBegin first. The flush then reads the reset.
		mktdataEntrySeq(buildInstrumentResetFrame(ch, instrA, 2), 2),
		snapEntrySeq(buildSnapBeginFull(ch, instrA, 2, 1, 1, 1), 1),
		snapEntrySeq(buildSnapOrderFull(ch, 1, 1001, 100), 2),
		flushEntry(),
		snapEntrySeq(buildSnapEndFull(ch, instrA, 2, 1), 3),
		flushEntry(),
		mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 2), 3),
	})

	// The test reads the SnapshotBegin before the reset, or it does not test
	// the case.
	if !hasUnverifiable(ac, "SNAP.ANCHOR_IS_MKTDATA_SEQ", core.ReasonReorder) {
		t.Fatalf("the engine did not read the SnapshotBegin before the reset%s", describe(ac.findings))
	}
	if v := violations(ac, ""); len(v) != 0 {
		t.Errorf("got %d violation(s) for a recovery group read before its reset, want 0%s", len(v), describe(v))
	}
	for _, rule := range []string{
		"RESET.SNAPSHOT_FOLLOWS",
		"RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET",
		"RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR",
	} {
		if !hasPass(ac, rule) {
			t.Errorf("%s did not pass for the recovery group%s", rule, describe(findingsFor(ac, rule)))
		}
	}
}

// Guards: a reset does not excuse a group that the publisher sent wrong.
func TestResetDoesNotExcuseAMalformedGroup(t *testing.T) {
	const ch, instrA, instrB, instrC = uint8(1), uint32(740), uint32(741), uint32(742)

	// A reset of B does not excuse the open group of A. A SnapshotBegin of C
	// before the End of A is an interleave.
	t.Run("interleave after a reset of another instrument", func(t *testing.T) {
		e, ac := newMBOEngineW1()
		runStream(e, []streamEntry{
			mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 1), 1),
			flushEntry(),
			snapEntrySeq(buildSnapBeginFull(ch, instrA, 1, 2, 1, 1), 1),
			snapEntrySeq(buildSnapOrderFull(ch, 1, 1001, 100), 2),
			flushEntry(),
			mktdataEntrySeq(buildInstrumentResetFrame(ch, instrB, 2), 2),
			flushEntry(),
			snapEntrySeq(buildSnapBeginFull(ch, instrC, 2, 0, 1, 0), 3),
			snapEntrySeq(buildSnapEndFull(ch, instrC, 2, 1), 4),
		})
		if v := violations(ac, "SNAP.BEGIN_ORDER_END_GROUPING"); len(v) != 1 {
			t.Errorf("got %d SNAP.BEGIN_ORDER_END_GROUPING violation(s), want 1 for the interleave%s", len(v), describe(ac.findings))
		}
	})

	// A group that a reset discarded still owes the order count that its
	// SnapshotBegin declares, when the publisher completes it.
	t.Run("discarded group under-count", func(t *testing.T) {
		e, ac := newMBOEngineW1()
		runStream(e, []streamEntry{
			mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 1), 1),
			flushEntry(),
			snapEntrySeq(buildSnapBeginFull(ch, instrA, 1, 3, 1, 1), 1),
			snapEntrySeq(buildSnapOrderFull(ch, 1, 1001, 100), 2),
			flushEntry(),
			mktdataEntrySeq(buildInstrumentResetFrame(ch, instrA, 2), 2),
			flushEntry(),
			snapEntrySeq(buildSnapOrderFull(ch, 1, 1002, 200), 3),
			snapEntrySeq(buildSnapEndFull(ch, instrA, 1, 1), 4),
		})
		if v := violations(ac, "SNAP.TOTAL_ORDERS_COUNT_MATCH"); len(v) != 1 {
			t.Errorf("got %d SNAP.TOTAL_ORDERS_COUNT_MATCH violation(s), want 1 for 2 of 3 orders%s", len(v), describe(ac.findings))
		}
		if v := violations(ac, "SNAP.BEGIN_ORDER_END_GROUPING"); len(v) != 0 {
			t.Errorf("got %d SNAP.BEGIN_ORDER_END_GROUPING violation(s), want 0%s", len(v), describe(v))
		}
	})

	// After the discarded group closes, a SnapshotOrder with no SnapshotBegin is
	// an orphan, and the reset does not excuse it.
	t.Run("orphan after the discarded group", func(t *testing.T) {
		e, ac := newMBOEngineW1()
		runStream(e, []streamEntry{
			mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 1), 1),
			flushEntry(),
			snapEntrySeq(buildSnapBeginFull(ch, instrA, 1, 1, 1, 1), 1),
			flushEntry(),
			mktdataEntrySeq(buildInstrumentResetFrame(ch, instrA, 2), 2),
			flushEntry(),
			snapEntrySeq(buildSnapOrderFull(ch, 1, 1001, 100), 2),
			snapEntrySeq(buildSnapEndFull(ch, instrA, 1, 1), 3),
			snapEntrySeq(buildSnapOrderFull(ch, 1, 1002, 200), 4),
		})
		if v := violations(ac, "SNAP.BEGIN_ORDER_END_GROUPING"); len(v) != 1 {
			t.Errorf("got %d SNAP.BEGIN_ORDER_END_GROUPING violation(s), want 1 for the orphan%s", len(v), describe(ac.findings))
		}
	})
}

// The reset can overtake the whole group of its instrument, SnapshotBegin
// included. A shallow book puts the whole group in one datagram. A group
// anchored before New Anchor Seq shows the book that the reset discards, so the
// engine marks it when it opens, as it marks a group open at the reset.
func TestResetThatOvertakesTheWholeGroupDiscardsIt(t *testing.T) {
	const ch, instrA = uint8(1), uint32(750)
	start := []streamEntry{
		mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 1), 1),
		mktdataEntrySeq(buildInstrumentResetFrame(ch, instrA, 2), 2),
		flushEntry(),
		snapEntrySeq(buildSnapBeginFull(ch, instrA, 1, 1, 1, 1), 1),
		snapEntrySeq(buildSnapOrderFull(ch, 1, 1001, 100), 2),
		snapEntrySeq(buildSnapEndFull(ch, instrA, 1, 1), 3),
		flushEntry(),
	}

	e, ac := newMBOEngineW1()
	runStream(e, start)
	if v := violations(ac, ""); len(v) != 0 {
		t.Errorf("got %d violation(s) for a group that its reset overtook, want 0%s", len(v), describe(v))
	}
	if !hasUnverifiable(ac, resetGroupOracle, core.ReasonTransition) {
		t.Errorf("the overtaken group got no %s Unverifiable with reason %q%s",
			resetGroupOracle, core.ReasonTransition, describe(findingsFor(ac, resetGroupOracle)))
	}
	if dt := e.mbo.tracker(ch, instrA); dt.seeded || dt.bookTrusted {
		t.Error("the overtaken group seeded the book of A: the reset discarded the book that the group shows")
	}
	if !e.mbo.tracker(ch, instrA).awaitingRecovery {
		t.Error("the overtaken group was taken as the recovery snapshot of the reset")
	}

	t.Run("the recovery follows", func(t *testing.T) {
		e, ac := newMBOEngineW1()
		runStream(e, append(start,
			snapEntrySeq(buildSnapBeginFull(ch, instrA, 2, 0, 2, 1), 4),
			snapEntrySeq(buildSnapEndFull(ch, instrA, 2, 2), 5),
			flushEntry(),
			mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 2), 3),
		))
		e.EndRun()
		if v := violations(ac, ""); len(v) != 0 {
			t.Errorf("got %d violation(s), want 0%s", len(v), describe(v))
		}
		if !hasPass(ac, "RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET") {
			t.Error("the recovery snapshot did not pass RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET")
		}
	})

	// A publisher that never sends the recovery is still caught.
	t.Run("no recovery", func(t *testing.T) {
		e, ac := newMBOEngineW1()
		runStream(e, start)
		e.EndRun()
		if !hasViolation(ac, "RESET.SNAPSHOT_FOLLOWS") {
			t.Errorf("no RESET.SNAPSHOT_FOLLOWS Violation for a reset with no recovery%s",
				describe(findingsFor(ac, "RESET.SNAPSHOT_FOLLOWS")))
		}
	})
}

// The publisher stops the group of A at its reset (option b) and sends the
// recovery group. The engine can read the recovery SnapshotBegin before the
// reset, and then the reset does not mark the open group in time. A new group of
// the same instrument anchored past the mktdata series read so far can be that
// recovery, so the stopped group is unverifiable, reason reorder.
func TestStoppedGroupBeforeAnUnreadResetIsAReorder(t *testing.T) {
	const ch, instrA = uint8(1), uint32(760)
	run := func(recoveryAnchor uint64, reset bool) *allCapture {
		e, ac := newMBOEngineW1()
		entries := []streamEntry{
			mktdataEntrySeq(buildOrderAddFrame(ch, instrA, 1), 1),
			flushEntry(),
			snapEntrySeq(buildSnapBeginFull(ch, instrA, 1, 2, 1, 1), 1),
			snapEntrySeq(buildSnapOrderFull(ch, 1, 1001, 100), 2),
			flushEntry(),
		}
		if reset {
			// The reset waits in the mktdata reorder buffer. The SnapshotOrder
			// pushes the recovery SnapshotBegin out of the snapshot reorder
			// buffer, so the engine reads the SnapshotBegin first.
			entries = append(entries, mktdataEntrySeq(buildInstrumentResetFrame(ch, instrA, 2), 2))
		}
		entries = append(entries,
			snapEntrySeq(buildSnapBeginFull(ch, instrA, recoveryAnchor, 1, 2, 1), 3),
			snapEntrySeq(buildSnapOrderFull(ch, 2, 1002, 200), 4),
			flushEntry(),
			snapEntrySeq(buildSnapEndFull(ch, instrA, recoveryAnchor, 2), 5),
			flushEntry(),
		)
		runStream(e, entries)
		return ac
	}

	ac := run(2, true)
	if !hasUnverifiable(ac, "SNAP.ANCHOR_IS_MKTDATA_SEQ", core.ReasonReorder) {
		t.Fatalf("the engine did not read the recovery SnapshotBegin before the reset%s", describe(ac.findings))
	}
	if v := violations(ac, ""); len(v) != 0 {
		t.Errorf("got %d violation(s), want 0%s", len(v), describe(v))
	}
	if !hasUnverifiable(ac, "SNAP.BEGIN_ORDER_END_GROUPING", core.ReasonReorder) {
		t.Errorf("the stopped group got no SNAP.BEGIN_ORDER_END_GROUPING Unverifiable with reason %q%s",
			core.ReasonReorder, describe(findingsFor(ac, "SNAP.BEGIN_ORDER_END_GROUPING")))
	}

	// Guard: a new group of A inside the mktdata series read so far is a group
	// with no End, as before.
	ac = run(1, false)
	if v := violations(ac, "SNAP.BEGIN_ORDER_END_GROUPING"); len(v) != 1 {
		t.Errorf("got %d SNAP.BEGIN_ORDER_END_GROUPING violation(s), want 1%s", len(v), describe(ac.findings))
	}
}
