package engine

// mbo_reduce_test.go — OrderReduce (0x15) on the market-by-order book.
//
// market-by-order/spec.md, 0x15 OrderReduce: a subscriber sets the remaining
// quantity of the order to New Quantity. It discards an OrderReduce for an
// Order ID that it does not have, or with a New Quantity that is not less than
// the remaining quantity. Before the tool decoded 0x15, it skipped the message,
// the next delta of the instrument had a Per-Instrument Seq gap, and the book
// kept the quantity from before the decrease.

import (
	"testing"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
	wb "github.com/malbeclabs/edge-feed-spec/tools/conformance/wire/wirebuild"
)

// buildOrderReduce builds an OrderReduce frame (0x15, 40 bytes) with Source ID 1.
func buildOrderReduce(ch uint8, instrID uint32, perSeq uint32, orderID uint64, reduceFlags uint8, newQty uint64) []byte {
	return wb.Frame(wire.MagicMBO).
		Channel(ch).
		Msg(wire.TypeOrderReduce, 40, func(b *wb.Body) {
			b.U32(instrID)    // body[0]  Instrument ID
			b.U16(1)          // body[4]  Source ID
			b.U8(reduceFlags) // body[6]  Reduce Flags
			b.U8(0)           // body[7]  Reserved
			b.U32(perSeq)     // body[8]  Per-Instrument Seq
			b.U64(orderID)    // body[12] Order ID
			b.U64(2_000)      // body[20] Timestamp
			b.U64(newQty)     // body[28] New Quantity
		}).
		Bytes()
}

// reduceStatuses counts the findings of ruleID by status, and the reasons of its
// Unverifiable findings.
func reduceStatuses(ac *allCapture, ruleID string) (n map[core.Status]int, reasons []string) {
	n = map[core.Status]int{}
	for _, f := range findingsFor(ac, ruleID) {
		n[f.Status]++
		if f.Status == core.Unverifiable {
			reasons = append(reasons, f.Reason)
		}
	}
	return n, reasons
}

// newDeclaredReduceEngine is newMBOEngineW1 with OrderReduce declared on every
// (channel, Source ID), so that MSG.ORDER_REDUCE_DECLARED passes.
func newDeclaredReduceEngine(t *testing.T) (*Engine, *allCapture) {
	t.Helper()
	var decl Declarations
	if err := decl.Set("*:*"); err != nil {
		t.Fatal(err)
	}
	ac := &allCapture{}
	return New(Config{Feed: core.FeedMBO, ReorderWindow: 1, ExpectOrderReduce: decl}, ac), ac
}

// TestOrderReduceAppliesToTheBook: an OrderReduce continues the per-instrument
// series and sets the remaining quantity. A full-fill execute of the new
// quantity then agrees with the book.
func TestOrderReduceAppliesToTheBook(t *testing.T) {
	const ch, instrID, orderID = uint8(1), uint32(400), uint64(401)
	e, ac := newDeclaredReduceEngine(t)
	seq := seedGaplessHistory(e, ch, instrID, 3, 1)
	// A resting bid of 10.
	runMktdataSeq(e, buildOrderAddExact(ch, instrID, 4, orderID, 0, 0, 1000, 100, 10), seq)
	seq++
	clearFindings(ac)

	runMktdataSeq(e, buildOrderReduce(ch, instrID, 5, orderID, 0, 4), seq)
	seq++
	e.Flush()
	if got := e.mbo.book.book(ch, instrID).live[orderID].remaining; got != 4 {
		t.Fatalf("book remaining after OrderReduce = %d, want 4", got)
	}
	// A sell aggressor takes the 4 that remain, with the full-fill flag.
	runMktdataSeq(e, buildOrderExecuteWithQty(ch, instrID, 6, orderID, 0x01, 4), seq)
	e.Flush()

	for _, f := range ac.findings {
		if f.Status == core.Violation || f.Status == core.Unverifiable {
			t.Errorf("unexpected %s %v (%s): %s", f.RuleID, f.Status, f.Reason, f.Detail)
		}
	}
	if n, _ := reduceStatuses(ac, "REF.REDUCE_QTY_DECREASES"); n[core.Pass] != 1 || len(n) != 1 {
		t.Errorf("REF.REDUCE_QTY_DECREASES: got %v, want one pass", n)
	}
	if _, live := e.mbo.book.book(ch, instrID).live[orderID]; live {
		t.Errorf("order %d is still live after its full-fill execute of the reduced quantity", orderID)
	}
}

// TestOrderReduceNotADecrease: New Quantity not less than the remaining quantity
// is a violation on a trusted, gapless book. The book discards the message, as
// the spec tells a subscriber.
func TestOrderReduceNotADecrease(t *testing.T) {
	const ch, instrID, orderID = uint8(1), uint32(420), uint64(421)

	for _, newQty := range []uint64{10, 11} {
		e, ac := newMBOEngineW1()
		seq := seedGaplessHistory(e, ch, instrID, 3, 1)
		runMktdataSeq(e, buildOrderAddWithQty(ch, instrID, 4, orderID, 10), seq)
		seq++
		clearFindings(ac)

		runMktdataSeq(e, buildOrderReduce(ch, instrID, 5, orderID, 0, newQty), seq)
		e.Flush()

		if n, _ := reduceStatuses(ac, "REF.REDUCE_QTY_DECREASES"); n[core.Violation] != 1 || len(n) != 1 {
			t.Errorf("new quantity %d on remaining 10: got %v, want one violation", newQty, n)
		}
		if got := e.mbo.book.book(ch, instrID).live[orderID].remaining; got != 10 {
			t.Errorf("new quantity %d on remaining 10: book remaining = %d, want 10 (message discarded)", newQty, got)
		}
	}
}

// TestOrderReduceNotADecreaseAfterGap: after a per-instrument gap the book can
// be missing deltas, so the same message is unverifiable, reason loss.
func TestOrderReduceNotADecreaseAfterGap(t *testing.T) {
	const ch, instrID, orderID = uint8(1), uint32(430), uint64(431)
	e, ac := newMBOEngineW1()
	seq := seedGaplessHistory(e, ch, instrID, 3, 1)
	runMktdataSeq(e, buildOrderAddWithQty(ch, instrID, 4, orderID, 10), seq)
	seq++
	clearFindings(ac)

	// Per-Instrument Seq 5 is missing.
	runMktdataSeq(e, buildOrderReduce(ch, instrID, 6, orderID, 0, 12), seq)
	e.Flush()

	n, reasons := reduceStatuses(ac, "REF.REDUCE_QTY_DECREASES")
	if n[core.Unverifiable] != 1 || len(n) != 1 || reasons[0] != core.ReasonLoss {
		t.Errorf("got %v reasons %v, want one unverifiable with reason %q", n, reasons, core.ReasonLoss)
	}
}

// TestOrderReduceDangling: an OrderReduce for an Order ID that no add and no
// snapshot announced is REF.REDUCE_DANGLING_ORDER. The quantity rule reports the
// opportunity as superseded.
func TestOrderReduceDangling(t *testing.T) {
	const ch, instrID = uint8(1), uint32(440)
	e, ac := newMBOEngineW1()
	seq := seedGaplessHistory(e, ch, instrID, 3, 1)
	clearFindings(ac)

	runMktdataSeq(e, buildOrderReduce(ch, instrID, 4, 99, 0, 1), seq)
	e.Flush()

	if !hasViolation(ac, "REF.REDUCE_DANGLING_ORDER") {
		t.Error("expected REF.REDUCE_DANGLING_ORDER violation on a gapless history")
	}
	if !hasUnverifiable(ac, "REF.REDUCE_QTY_DECREASES", core.ReasonSuperseded) {
		t.Error("expected REF.REDUCE_QTY_DECREASES unverifiable, reason superseded")
	}
}

// TestOrderReduceDanglingAfterGap: after a per-instrument gap the spec expects a
// subscriber to see an unknown Order ID, so the rule is unverifiable.
func TestOrderReduceDanglingAfterGap(t *testing.T) {
	const ch, instrID = uint8(1), uint32(450)
	e, ac := newMBOEngineW1()
	seq := seedGaplessHistory(e, ch, instrID, 3, 1)
	clearFindings(ac)

	runMktdataSeq(e, buildOrderReduce(ch, instrID, 5, 99, 0, 1), seq)
	e.Flush()

	if hasViolation(ac, "REF.REDUCE_DANGLING_ORDER") {
		t.Error("a dangling OrderReduce after a per-instrument gap must not be a violation")
	}
	if !hasUnverifiable(ac, "REF.REDUCE_DANGLING_ORDER", core.ReasonLoss) {
		t.Error("expected REF.REDUCE_DANGLING_ORDER unverifiable, reason loss")
	}
}

// TestOrderReduceAfterRemoval: an OrderReduce after the cancel of its order.
func TestOrderReduceAfterRemoval(t *testing.T) {
	const ch, instrID, orderID = uint8(1), uint32(460), uint64(461)
	e, ac := newMBOEngineW1()
	seq := seedGaplessHistory(e, ch, instrID, 3, 1)
	runMktdataSeq(e, buildOrderAddWithQty(ch, instrID, 4, orderID, 10), seq)
	seq++
	runMktdataSeq(e, buildOrderCancelFull(ch, instrID, 5, orderID, 1), seq)
	seq++
	clearFindings(ac)

	runMktdataSeq(e, buildOrderReduce(ch, instrID, 6, orderID, 0, 4), seq)
	e.Flush()

	if !hasViolation(ac, "REF.OPERATION_AFTER_REMOVAL") {
		t.Error("expected REF.OPERATION_AFTER_REMOVAL violation")
	}
	if hasViolation(ac, "REF.REDUCE_DANGLING_ORDER") {
		t.Error("an order that left the book is not dangling")
	}
}

// TestOrderReduceHiddenOrder: a hidden order is not in the live set, and its
// Quantity is the visible tip only. Neither rule can decide, and the quantity
// rule reports na.
func TestOrderReduceHiddenOrder(t *testing.T) {
	const ch, instrID, orderID = uint8(1), uint32(470), uint64(471)
	e, ac := newMBOEngineW1()
	seq := seedGaplessHistory(e, ch, instrID, 3, 1)
	runMktdataSeq(e, buildOrderAddFull(ch, instrID, 4, orderID, 0, 1, 100, 0x04 /*hidden*/), seq)
	seq++
	clearFindings(ac)

	runMktdataSeq(e, buildOrderReduce(ch, instrID, 5, orderID, 0, 1), seq)
	e.Flush()

	if n, _ := reduceStatuses(ac, "REF.REDUCE_QTY_DECREASES"); n[core.NA] != 1 || len(n) != 1 {
		t.Errorf("REF.REDUCE_QTY_DECREASES: got %v, want one na", n)
	}
	if len(findingsFor(ac, "REF.REDUCE_DANGLING_ORDER")) != 0 {
		t.Error("a hidden order is not dangling")
	}
}

// TestOracleAppliesOrderReduce: the reconstruction oracle compares the book with
// a snapshot after an OrderReduce, both when the book is at the snapshot's K and
// when the delta log replays the OrderReduce after K.
func TestOracleAppliesOrderReduce(t *testing.T) {
	const ch, instrID = uint8(1), uint32(480)

	t.Run("book_at_K", func(t *testing.T) {
		e, oc := newOracleEngine(1)
		mktSeq := seedOracleHistory(e, ch, instrID, 1, 1) // order 80001 qty 10 at seq 1
		runMktdataSeq(e, buildOrderReduce(ch, instrID, 2, 80001, 0, 4), mktSeq)
		e.Flush()
		oc.auditResults = nil

		completeSnapshot(e, ch, instrID, mktSeq, 1, 2,
			[][]byte{buildSnapOrderFields(ch, 1, 80001, 0, 0, 1000, 100, 4)}, 1)
		if oc.lastAudit() != "match" {
			t.Errorf("audit = %q, want match", oc.lastAudit())
		}
	})

	t.Run("replayed_after_K", func(t *testing.T) {
		e, oc := newOracleEngine(1)
		mktSeq := seedOracleHistory(e, ch, instrID, 1, 1)
		runMktdataSeq(e, buildOrderReduce(ch, instrID, 2, 80001, 0, 4), mktSeq)
		e.Flush()
		oc.auditResults = nil

		// The snapshot is from before the OrderReduce: K = 1, quantity 10.
		completeSnapshot(e, ch, instrID, mktSeq-1, 1, 1,
			[][]byte{buildSnapOrderFields(ch, 1, 80001, 0, 0, 1000, 100, 10)}, 1)
		if oc.lastAudit() != "match" {
			t.Errorf("audit = %q, want match", oc.lastAudit())
		}
	})
}

// TestOrderReduceGateReasons: when the gate is closed, the dangling rule names
// the condition that closed it: loss for a per-instrument gap before the
// message, untrusted for a book that a gap made untrusted after a seed, and
// reorder for a late or duplicate delta.
func TestOrderReduceGateReasons(t *testing.T) {
	const ch, instrID = uint8(1), uint32(490)
	for _, tc := range []struct {
		name   string
		perSeq []uint32 // the Per-Instrument Seq of each dangling OrderReduce
		want   string   // the reason of the last one
	}{
		{"loss", []uint32{5}, core.ReasonLoss},
		{"untrusted", []uint32{5, 6}, core.ReasonUntrusted},
		{"reorder", []uint32{3}, core.ReasonReorder},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, ac := newMBOEngineW1()
			seq := seedGaplessHistory(e, ch, instrID, 3, 1)
			for _, ps := range tc.perSeq {
				clearFindings(ac)
				runMktdataSeq(e, buildOrderReduce(ch, instrID, ps, 99, 0, 1), seq)
				seq++
				e.Flush()
			}
			if !hasUnverifiable(ac, "REF.REDUCE_DANGLING_ORDER", tc.want) {
				t.Errorf("want REF.REDUCE_DANGLING_ORDER unverifiable, reason %q%s", tc.want, describe(ac.findings))
			}
		})
	}
}

// TestOrderReduceToZero: an OrderReduce with New Quantity 0 is one
// FIELD.QTY_POSITIVE violation. The book takes the order off, so a later
// BatchBoundary, a reuse of the Order ID, an execute, a second reduce and the
// publisher's cancel do not report the same defect again.
func TestOrderReduceToZero(t *testing.T) {
	const ch, instrID, orderID = uint8(1), uint32(500), uint64(501)
	for _, then := range []string{"batch_and_cancel", "reuse_id", "execute", "reduce"} {
		t.Run(then, func(t *testing.T) {
			e, ac := newDeclaredReduceEngine(t)
			seq := seedGaplessHistory(e, ch, instrID, 3, 1)
			runMktdataSeq(e, buildOrderAddWithQty(ch, instrID, 4, orderID, 10), seq)
			seq++
			clearFindings(ac)

			runMktdataSeq(e, buildOrderReduce(ch, instrID, 5, orderID, 0, 0), seq)
			seq++
			if then == "batch_and_cancel" {
				runMktdataSeq(e, buildBatchBoundaryFrame(ch, 1), seq)
				seq++
				runMktdataSeq(e, buildOrderCancelFull(ch, instrID, 6, orderID, 1), seq)
			}
			switch then {
			case "reuse_id":
				runMktdataSeq(e, buildOrderAddWithQty(ch, instrID, 6, orderID, 7), seq)
			case "execute":
				runMktdataSeq(e, buildOrderExecuteWithQty(ch, instrID, 6, orderID, 0, 1), seq)
			case "reduce":
				runMktdataSeq(e, buildOrderReduce(ch, instrID, 6, orderID, 0, 1), seq)
			}
			e.Flush()

			var viol []core.Finding
			for _, f := range ac.findings {
				if f.Status == core.Violation {
					viol = append(viol, f)
				}
			}
			if len(viol) != 1 || viol[0].RuleID != "FIELD.QTY_POSITIVE" {
				t.Fatalf("want one FIELD.QTY_POSITIVE violation, got %v", viol)
			}
			if then == "batch_and_cancel" {
				if !hasUnverifiable(ac, "REF.CANCEL_DANGLING_ORDER", core.ReasonSuperseded) {
					t.Errorf("the cancel: want REF.CANCEL_DANGLING_ORDER unverifiable, reason superseded%s", describe(ac.findings))
				}
				if _, live := e.mbo.book.book(ch, instrID).live[orderID]; live {
					t.Error("the order is still in the book")
				}
			}
			switch then {
			case "reuse_id":
				if got := e.mbo.book.book(ch, instrID).live[orderID].remaining; got != 7 {
					t.Errorf("the reused ID: remaining = %d, want 7", got)
				}
			case "execute":
				if !hasUnverifiable(ac, "REF.EXEC_DANGLING_ORDER", core.ReasonSuperseded) {
					t.Errorf("the execute: want REF.EXEC_DANGLING_ORDER unverifiable, reason superseded%s", describe(ac.findings))
				}
			case "reduce":
				if !hasUnverifiable(ac, "REF.REDUCE_DANGLING_ORDER", core.ReasonSuperseded) {
					t.Errorf("the reduce: want REF.REDUCE_DANGLING_ORDER unverifiable, reason superseded%s", describe(ac.findings))
				}
			}
		})
	}
}

// TestOrderReduceOfAnOrderTheSeedDroppedAtZero: the snapshot that seeds the book
// is taken between an execute to zero and an OrderReduce of the same order. The
// order can still be on the publisher's book, so the dangling and removal rules
// cannot decide. New Quantity cannot be less than zero, so the quantity rule is a
// violation.
func TestOrderReduceOfAnOrderTheSeedDroppedAtZero(t *testing.T) {
	e, ac, a := readyPub(t)
	a.send(e, core.PortMktData, buildOrderAddWithQty(instCh, instInstr, 1, 7, 4))
	a.send(e, core.PortMktData, buildOrderExecuteWithQty(instCh, instInstr, 2, 7, 0, 4)) // order 7 at zero
	e.Flush()
	a.group(e, 1, 1, 2) // seeds at K = 2: the snapshot cannot carry order 7
	e.Flush()
	clearFindings(ac)
	a.send(e, core.PortMktData, buildOrderReduce(instCh, instInstr, 3, 7, 0, 1))
	e.Flush()

	for _, rule := range []string{"REF.REDUCE_DANGLING_ORDER", "REF.OPERATION_AFTER_REMOVAL"} {
		got := findingsFor(ac, rule)
		if len(got) != 1 || got[0].Status != core.Unverifiable || got[0].Reason != core.ReasonColdStart {
			t.Errorf("%s: got %v, want one unverifiable, reason cold_start", rule, got)
		}
	}
	if !hasViolation(ac, "REF.REDUCE_QTY_DECREASES") {
		t.Errorf("want REF.REDUCE_QTY_DECREASES violation%s", describe(ac.findings))
	}
}

// TestOrderReduceDeclared: MSG.ORDER_REDUCE_DECLARED passes an OrderReduce on a
// (channel, Source ID) that --expect-order-reduce names, and reports any other
// as a violation, also with the flag unset.
func TestOrderReduceDeclared(t *testing.T) {
	// The message is on channel 1 with Source ID 1.
	for _, tc := range []struct {
		flag string
		want core.Status
	}{
		{"", core.Violation},
		{"1:1", core.Pass},
		{"*:1", core.Pass},
		{"1:*", core.Pass},
		{"*:*", core.Pass},
		{"2:1", core.Violation},
		{"1:7", core.Violation},
		{"2:7,1:1", core.Pass},
	} {
		var decl Declarations
		if tc.flag != "" {
			if err := decl.Set(tc.flag); err != nil {
				t.Fatalf("Set(%q): %v", tc.flag, err)
			}
		}
		ac := &allCapture{}
		e := New(Config{Feed: core.FeedMBO, ReorderWindow: 1, ExpectOrderReduce: decl}, ac)
		runMktdataSeq(e, buildOrderReduce(1, 1, 1, 1, 0, 1), 0)
		e.Flush()

		got := findingsFor(ac, "MSG.ORDER_REDUCE_DECLARED")
		if len(got) != 1 || got[0].Status != tc.want {
			t.Errorf("--expect-order-reduce=%q: got %v, want one %v", tc.flag, got, tc.want)
		}
	}
}

// TestOrderReduceDeclaredTooShort: an OrderReduce too short to hold its Source ID
// is a violation when no item names its channel, and unverifiable with reason
// superseded when an item does: MSG.LENGTH_PER_TYPE reports the message.
func TestOrderReduceDeclaredTooShort(t *testing.T) {
	raw := wb.Frame(wire.MagicMBO).Channel(1).Msg(wire.TypeOrderReduce, 8, func(b *wb.Body) { b.U32(1) }).Bytes()
	for _, tc := range []struct {
		flag   string
		want   core.Status
		reason string
	}{
		{"", core.Violation, ""},
		{"2:1", core.Violation, ""},
		{"1:7", core.Unverifiable, core.ReasonSuperseded},
		{"*", core.Unverifiable, core.ReasonSuperseded},
	} {
		var decl Declarations
		if err := decl.Set(tc.flag); err != nil {
			t.Fatal(err)
		}
		ac := &allCapture{}
		e := New(Config{Feed: core.FeedMBO, ReorderWindow: 1, ExpectOrderReduce: decl}, ac)
		runMktdataSeq(e, raw, 0)
		e.Flush()
		got := findingsFor(ac, "MSG.ORDER_REDUCE_DECLARED")
		if len(got) != 1 || got[0].Status != tc.want || got[0].Reason != tc.reason {
			t.Errorf("--expect-order-reduce=%q: got %v, want one %v %q", tc.flag, got, tc.want, tc.reason)
		}
	}
}
