package engine

import (
	"strings"
	"testing"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
)

// newQueueEngine is newOracleEngine with --expect-queue-position set to decl.
// The InstrumentDefinition of reachedReadyMBO carries Source ID 1.
func newQueueEngine(t *testing.T, decl string) (*Engine, *oracleCapture) {
	t.Helper()
	var d Declarations
	if decl != "" {
		if err := d.Set(decl); err != nil {
			t.Fatal(err)
		}
	}
	oc := &oracleCapture{}
	cfg := Config{Feed: core.FeedMBO, ReorderWindow: 1, OracleConfirmCycles: 1, ExpectQueuePosition: d}
	return New(cfg, oc), oc
}

// queueStatus returns the one finding of SNAP.QUEUE_POSITION_MATCHES_DELTAS
// since the last clearFindings, or fails.
func queueStatus(t *testing.T, oc *oracleCapture) core.Finding {
	t.Helper()
	fs := findingsFor(&oc.allCapture, queueRule)
	if len(fs) != 1 {
		t.Fatalf("got %d %s findings, want 1: %v", len(fs), queueRule, fs)
	}
	return fs[0]
}

// The two orders of seedOracleHistory(…, 2, …): one bid queue, price 100,
// quantity 10 each. The deltas queue 80001 before 80002.
const qA, qB = uint64(80001), uint64(80002)

func snapOrder(ch uint8, snapID uint32, id uint64, qty uint64) []byte {
	return buildSnapOrderFields(ch, snapID, id, 0, 0, 1000, 100, qty)
}

// runGroups sends one snapshot group for each entry of groups, all at the K of
// the delta book, and returns the status of the queue rule for each. Each group
// sends the orders of one bid queue, price 100, quantity 10, in the sequence
// given.
func runGroups(t *testing.T, e *Engine, oc *oracleCapture, ch uint8, instrID uint32, anchor uint64, k uint32, groups [][]uint64) []core.Finding {
	t.Helper()
	var out []core.Finding
	next := uint64(1)
	for g, ids := range groups {
		snapID := uint32(g + 1)
		var orders [][]byte
		for _, id := range ids {
			orders = append(orders, snapOrder(ch, snapID, id, 10))
		}
		clearFindings(&oc.allCapture)
		next = completeSnapshot(e, ch, instrID, anchor, snapID, k, orders, next)
		if oc.lastAudit() != "match" {
			t.Fatalf("group %d: book audit = %q, want match", g+1, oc.lastAudit())
		}
		out = append(out, queueStatus(t, oc))
	}
	return out
}

// TestQueuePositionSnapshotSequence: the deltas queue 80001 before 80002. One
// wrong source gives one violation, and the next groups tell which source was
// wrong:
//
//   - a group in the sequence of the deltas passes;
//   - a wrong group is a violation, and the correct group after it passes;
//   - when the deltas are wrong, the first group is a violation, and the next
//     groups agree with it and are unverifiable, reason superseded;
//   - a group that is wrong again after a correct group is a new violation;
//   - a group that changes the queue with no delta to move it is a violation.
func TestQueuePositionSnapshotSequence(t *testing.T) {
	const ch, instrID = uint8(1), uint32(600)
	ab, ba := []uint64{qA, qB}, []uint64{qB, qA}
	P, V, U := core.Pass, core.Violation, core.Unverifiable
	for _, tc := range []struct {
		name   string
		groups [][]uint64
		want   []core.Status
	}{
		{"in_queue_position", [][]uint64{ab, ab}, []core.Status{P, P}},
		{"wrong_group_once", [][]uint64{ba, ab, ab}, []core.Status{V, P, P}},
		{"wrong_deltas", [][]uint64{ba, ba, ba}, []core.Status{V, U, U}},
		// After two groups agree against the deltas, the book takes their queue,
		// so a third group that goes back to the first queue is a new violation.
		{"wrong_deltas_then_back", [][]uint64{ba, ba, ab}, []core.Status{V, U, V}},
		{"wrong_group_twice", [][]uint64{ba, ab, ba}, []core.Status{V, P, V}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, oc := newQueueEngine(t, "1:1")
			mktSeq := seedOracleHistory(e, ch, instrID, 2, 1)
			got := runGroups(t, e, oc, ch, instrID, mktSeq-1, 2, tc.groups)
			for g, f := range got {
				if f.Status != tc.want[g] {
					t.Errorf("group %d: got %v (%s), want %v", g+1, f.Status, f.Detail, tc.want[g])
				}
				if f.Status == core.Unverifiable && f.Reason != core.ReasonSuperseded {
					t.Errorf("group %d: reason %q, want %q", g+1, f.Reason, core.ReasonSuperseded)
				}
			}
		})
	}
}

// TestQueuePositionExecute: an OrderExecute that leaves quantity keeps the
// position of its order. An order that an execute leaves at zero is not in the
// snapshot, so it leaves the comparison.
func TestQueuePositionExecute(t *testing.T) {
	const ch, instrID = uint8(1), uint32(630)
	const qC = uint64(80003)

	t.Run("partial_keeps_the_front", func(t *testing.T) {
		for _, tc := range []struct {
			first, second uint64
			want          core.Status
		}{{qA, qB, core.Pass}, {qB, qA, core.Violation}} {
			e, oc := newQueueEngine(t, "1:1")
			mktSeq := seedOracleHistory(e, ch, instrID, 2, 1)
			runMktdataSeq(e, buildOrderExecuteWithQty(ch, instrID, 3, qA, 0, 6), mktSeq)
			e.Flush()
			clearFindings(&oc.allCapture)
			qty := map[uint64]uint64{qA: 4, qB: 10}
			completeSnapshot(e, ch, instrID, mktSeq, 1, 3,
				[][]byte{snapOrder(ch, 1, tc.first, qty[tc.first]), snapOrder(ch, 1, tc.second, qty[tc.second])}, 1)
			if f := queueStatus(t, oc); f.Status != tc.want {
				t.Errorf("snapshot %d, %d: got %v (%s), want %v", tc.first, tc.second, f.Status, f.Detail, tc.want)
			}
		}
	})

	t.Run("zero_leaves_the_comparison", func(t *testing.T) {
		e, oc := newQueueEngine(t, "1:1")
		mktSeq := seedOracleHistory(e, ch, instrID, 3, 1)
		// 80001 goes to zero and stays in the book until its cancel.
		runMktdataSeq(e, buildOrderExecuteWithQty(ch, instrID, 4, qA, 0, 10), mktSeq)
		e.Flush()
		clearFindings(&oc.allCapture)
		completeSnapshot(e, ch, instrID, mktSeq, 1, 4,
			[][]byte{snapOrder(ch, 1, qB, 10), snapOrder(ch, 1, qC, 10)}, 1)
		f := queueStatus(t, oc)
		if f.Status != core.Pass || !strings.Contains(f.Detail, "(2 order(s))") {
			t.Errorf("got %v (%s), want pass over 2 orders", f.Status, f.Detail)
		}
	})
}

// TestQueuePositionAddAfterK: the delta book is past the group's K. The replay
// puts the OrderAdd after K at the back of the group's queue, so the group in
// queue position passes, and an inverted group is still a violation.
func TestQueuePositionAddAfterK(t *testing.T) {
	const ch, instrID = uint8(1), uint32(640)
	for _, tc := range []struct {
		first, second uint64
		want          core.Status
	}{{qA, qB, core.Pass}, {qB, qA, core.Violation}} {
		e, oc := newQueueEngine(t, "1:1")
		mktSeq := seedOracleHistory(e, ch, instrID, 2, 1)
		runMktdataSeq(e, buildOrderAddExact(ch, instrID, 3, 80003, 0, 0, 1000, 100, 10), mktSeq)
		e.Flush()
		clearFindings(&oc.allCapture)
		completeSnapshot(e, ch, instrID, mktSeq-1, 1, 2,
			[][]byte{snapOrder(ch, 1, tc.first, 10), snapOrder(ch, 1, tc.second, 10)}, 1)
		if f := queueStatus(t, oc); f.Status != tc.want {
			t.Errorf("snapshot %d, %d: got %v (%s), want %v", tc.first, tc.second, f.Status, f.Detail, tc.want)
		}
	}
}

// TestQueuePositionColdStartSeedReplaysReduce: the first group seeds the book
// at a K before an OrderReduce with Reduce Flags bit 0 set, and the seed replays
// it, so 80001 goes to the back. The next group compares with that queue.
func TestQueuePositionColdStartSeedReplaysReduce(t *testing.T) {
	const ch, instrID = uint8(1), uint32(650)
	for _, tc := range []struct {
		first, second uint64
		want          core.Status
	}{{qB, qA, core.Pass}, {qA, qB, core.Violation}} {
		e, oc := newQueueEngine(t, "1:1")
		reachedReadyMBO(e, ch, instrID, 0, 1)
		runMktdataSeq(e, buildOrderAddExact(ch, instrID, 1, qA, 0, 0, 1000, 100, 10), 1)
		runMktdataSeq(e, buildOrderAddExact(ch, instrID, 2, qB, 0, 0, 1000, 100, 10), 2)
		runMktdataSeq(e, buildOrderReduce(ch, instrID, 3, qA, reducePositionLost, 4), 3)
		e.Flush()

		// The seeding group, at K = 2: 80001 then 80002.
		next := completeSnapshot(e, ch, instrID, 2, 1, 2,
			[][]byte{snapOrder(ch, 1, qA, 10), snapOrder(ch, 1, qB, 10)}, 0)
		if f := queueStatus(t, oc); f.Status != core.Unverifiable || f.Reason != core.ReasonColdStart {
			t.Fatalf("the seeding group: got %v reason %q, want unverifiable cold_start", f.Status, f.Reason)
		}
		clearFindings(&oc.allCapture)
		qty := map[uint64]uint64{qA: 4, qB: 10}
		completeSnapshot(e, ch, instrID, 3, 2, 3,
			[][]byte{snapOrder(ch, 2, tc.first, qty[tc.first]), snapOrder(ch, 2, tc.second, qty[tc.second])}, next)
		if oc.lastAudit() != "match" {
			t.Fatalf("book audit = %q, want match", oc.lastAudit())
		}
		if f := queueStatus(t, oc); f.Status != tc.want {
			t.Errorf("snapshot %d, %d: got %v (%s), want %v", tc.first, tc.second, f.Status, f.Detail, tc.want)
		}
	}
}

// TestQueuePositionOrderReduce: an OrderReduce with Reduce Flags bit 0 set moves
// its order to the back of the queue. With bit 0 clear the order keeps its
// position. Both when the book is at the snapshot's K and when the delta log
// replays the OrderReduce after K.
func TestQueuePositionOrderReduce(t *testing.T) {
	const ch, instrID = uint8(1), uint32(610)
	for _, tc := range []struct {
		name       string
		flags      uint8
		snapBefore bool // the snapshot is from before the OrderReduce
		first      uint64
		want       core.Status
	}{
		{"bit0_set_at_K_back", reducePositionLost, false, qB, core.Pass},
		{"bit0_set_at_K_front", reducePositionLost, false, qA, core.Violation},
		{"bit0_clear_at_K_front", 0, false, qA, core.Pass},
		{"bit0_clear_at_K_back", 0, false, qB, core.Violation},
		// The snapshot is from before the OrderReduce, so its queue is the
		// OrderAdd sequence, and the replay applies the OrderReduce to it.
		{"bit0_set_replayed", reducePositionLost, true, qA, core.Pass},
		{"bit0_clear_replayed", 0, true, qA, core.Pass},
		{"bit0_clear_replayed_inverted", 0, true, qB, core.Violation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, oc := newQueueEngine(t, "1:1")
			mktSeq := seedOracleHistory(e, ch, instrID, 2, 1)
			runMktdataSeq(e, buildOrderReduce(ch, instrID, 3, qA, tc.flags, 4), mktSeq)
			e.Flush()
			clearFindings(&oc.allCapture)

			k, anchor, qtyA := uint32(3), mktSeq, uint64(4)
			if tc.snapBefore {
				k, anchor, qtyA = 2, mktSeq-1, 10
			}
			second := qA
			if tc.first == qA {
				second = qB
			}
			qty := map[uint64]uint64{qA: qtyA, qB: 10}
			completeSnapshot(e, ch, instrID, anchor, 1, k,
				[][]byte{snapOrder(ch, 1, tc.first, qty[tc.first]), snapOrder(ch, 1, second, qty[second])}, 1)
			if oc.lastAudit() != "match" {
				t.Fatalf("book audit = %q, want match", oc.lastAudit())
			}
			if f := queueStatus(t, oc); f.Status != tc.want {
				t.Errorf("got %v (%s), want %v", f.Status, f.Detail, tc.want)
			}
		})
	}
}

// TestQueuePositionGates: the rule reports one finding for each group while the
// flag names any pair. It is na for an instrument whose (channel, Source ID)
// the flag does not name, unverifiable when the book oracle does not compare or
// finds other orders, and silent with the flag unset.
func TestQueuePositionGates(t *testing.T) {
	const ch, instrID = uint8(1), uint32(620)
	inverted := [][]byte{snapOrder(ch, 1, qB, 10), snapOrder(ch, 1, qA, 10)}

	t.Run("flag_unset", func(t *testing.T) {
		e, oc := newQueueEngine(t, "")
		mktSeq := seedOracleHistory(e, ch, instrID, 2, 1)
		completeSnapshot(e, ch, instrID, mktSeq-1, 1, 2, inverted, 1)
		if fs := findingsFor(&oc.allCapture, queueRule); len(fs) != 0 {
			t.Errorf("got %v, want no finding", fs)
		}
	})

	t.Run("pair_not_declared", func(t *testing.T) {
		for _, decl := range []string{"1:2", "2:1"} {
			e, oc := newQueueEngine(t, decl)
			mktSeq := seedOracleHistory(e, ch, instrID, 2, 1)
			clearFindings(&oc.allCapture)
			completeSnapshot(e, ch, instrID, mktSeq-1, 1, 2, inverted, 1)
			if f := queueStatus(t, oc); f.Status != core.NA {
				t.Errorf("--expect-queue-position=%s: got %v (%s), want na", decl, f.Status, f.Detail)
			}
		}
	})

	t.Run("no_source_id", func(t *testing.T) {
		e, oc := newQueueEngine(t, "*")
		mktSeq := seedOracleHistory(e, ch, instrID, 2, 1)
		for _, st := range e.refdata.channels {
			if di, ok := st.defs[instrID]; ok {
				di.hasSource = false
				st.defs[instrID] = di
			}
		}
		clearFindings(&oc.allCapture)
		completeSnapshot(e, ch, instrID, mktSeq-1, 1, 2, inverted, 1)
		if f := queueStatus(t, oc); f.Status != core.NA {
			t.Errorf("got %v (%s), want na", f.Status, f.Detail)
		}
	})

	t.Run("seeding_group_is_cold_start", func(t *testing.T) {
		e, oc := newQueueEngine(t, "1:1")
		reachedReadyMBO(e, ch, instrID, 0, 1)
		seedEmptyBooks(e, ch, instrID)
		f := queueStatus(t, oc)
		if f.Status != core.Unverifiable || f.Reason != core.ReasonColdStart {
			t.Errorf("got %v reason %q, want unverifiable cold_start", f.Status, f.Reason)
		}
	})

	t.Run("books_differ_is_superseded", func(t *testing.T) {
		e, oc := newQueueEngine(t, "1:1")
		mktSeq := seedOracleHistory(e, ch, instrID, 2, 1)
		clearFindings(&oc.allCapture)
		completeSnapshot(e, ch, instrID, mktSeq-1, 1, 2,
			[][]byte{snapOrder(ch, 1, qB, 10), snapOrder(ch, 1, qA, 9)}, 1)
		f := queueStatus(t, oc)
		if f.Status != core.Unverifiable || f.Reason != core.ReasonSuperseded {
			t.Errorf("got %v reason %q, want unverifiable superseded", f.Status, f.Reason)
		}
	})
}

// TestFirstQueueInversion: the comparison reads each side and price apart, reads
// only the orders that both books hold, and needs no common rank base.
func TestFirstQueueInversion(t *testing.T) {
	a, b := newInstrBook(), newInstrBook()
	b.nextRank = 1000
	// Bid 100: 1, 2, 3 in both. Order 6 is in a only, at the front.
	_ = a.applyOrderAdd(6, 0, 100, 1, 0, 0)
	for _, id := range []uint64{1, 2, 3} {
		_ = a.applyOrderAdd(id, 0, 100, 1, 0, 0)
		_ = b.applyOrderAdd(id, 0, 100, 1, 0, 0)
	}
	if inv, n := firstQueueInversion(a, deltaRank, b); inv != nil || n != 3 {
		t.Fatalf("got %+v over %d orders, want none over 3", inv, n)
	}
	// Ask 100: 4, 5 in a, 5, 4 in b. Bid 101: 8, 9 in a, 9, 8 in b would be
	// an inversion too, but the ask side comes first.
	_ = a.applyOrderAdd(8, 0, 101, 1, 0, 0)
	_ = a.applyOrderAdd(9, 0, 101, 1, 0, 0)
	_ = b.applyOrderAdd(9, 0, 101, 1, 0, 0)
	_ = b.applyOrderAdd(8, 0, 101, 1, 0, 0)
	_ = a.applyOrderAdd(4, 1, 100, 1, 0, 0)
	_ = a.applyOrderAdd(5, 1, 100, 1, 0, 0)
	_ = b.applyOrderAdd(5, 1, 100, 1, 0, 0)
	_ = b.applyOrderAdd(4, 1, 100, 1, 0, 0)
	inv, _ := firstQueueInversion(a, deltaRank, b)
	if inv == nil || inv.side != 0 || inv.price != 101 || inv.first != 8 || inv.second != 9 {
		t.Errorf("got %+v, want side 0, price 101, 8 before 9", inv)
	}
}

// TestQueuePositionAdoptedQueueEnds: after two groups agree against the deltas,
// a group that agrees with the book is unverifiable while the book holds an
// order whose queue it took from a group. When those orders leave the book, the
// queue of the deltas is checked again.
func TestQueuePositionAdoptedQueueEnds(t *testing.T) {
	const ch, instrID = uint8(1), uint32(660)
	const qC, qD = uint64(80003), uint64(80004)
	e, oc := newQueueEngine(t, "1:1")
	mktSeq := seedOracleHistory(e, ch, instrID, 2, 1)
	got := runGroups(t, e, oc, ch, instrID, mktSeq-1, 2, [][]uint64{{qB, qA}, {qB, qA}})
	if got[0].Status != core.Violation || got[1].Status != core.Unverifiable {
		t.Fatalf("groups 1 and 2: got %v, %v, want violation, unverifiable", got[0].Status, got[1].Status)
	}

	// 80001 and 80002 leave the book; 80003 and 80004 join it.
	runMktdataSeq(e, buildOrderCancelFull(ch, instrID, 3, qA, 0), mktSeq)
	runMktdataSeq(e, buildOrderCancelFull(ch, instrID, 4, qB, 0), mktSeq+1)
	runMktdataSeq(e, buildOrderAddExact(ch, instrID, 5, qC, 0, 0, 1000, 100, 10), mktSeq+2)
	runMktdataSeq(e, buildOrderAddExact(ch, instrID, 6, qD, 0, 0, 1000, 100, 10), mktSeq+3)
	e.Flush()
	clearFindings(&oc.allCapture)
	completeSnapshot(e, ch, instrID, mktSeq+3, 3, 6,
		[][]byte{snapOrder(ch, 3, qC, 10), snapOrder(ch, 3, qD, 10)}, 9)
	if f := queueStatus(t, oc); f.Status != core.Pass {
		t.Errorf("group 3: got %v (%s), want pass", f.Status, f.Detail)
	}
}
