package engine

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
)

// queueRule is the rule that checks the queue position a declared feed gives.
const queueRule = "SNAP.QUEUE_POSITION_MATCHES_DELTAS"

// checkQueuePosition is SNAP.QUEUE_POSITION_MATCHES_DELTAS for one complete
// snapshot group. market-by-order/spec.md, Queue Position: on a (channel,
// Source ID) that declares queue position, the snapshot sends the orders of one
// side and one price in queue position (rule 1), each OrderAdd puts its order at
// the back of the queue (rule 2), and an order keeps its position until it
// leaves the book, except that an OrderReduce with Reduce Flags bit 0 set moves
// it to the back (rule 3).
//
// The rule compares the queue of this group, at each side and price, with two
// queues that the book keeps for each order:
//
//   - the delta queue (liveOrder.rank): the queue of the group that seeded the
//     book, with the deltas after it applied;
//   - the group queue (liveOrder.groupRank): the queue of the last group that
//     this rule compared, with the deltas after it applied.
//
// When the book is past the group's Last Instrument Seq, the group's queue is
// first moved forward with the logged deltas, as the book oracle does.
//
// One wrong source makes one violation:
//
//   - The group agrees with the delta queue: pass. When it disagrees with the
//     group queue, the last group was wrong, and its own finding reported it.
//     When the delta queue of an order it compares came from a group and not
//     from the deltas (liveOrder.rankFromGroup), the agreement shows nothing
//     about the deltas: unverifiable with reason superseded.
//   - The group disagrees with both: violation. This group, the group that
//     seeded the book, or a delta is wrong; the next group tells more.
//   - The group agrees with the group queue only: two groups agree and the
//     deltas do not. The deltas, or the group that seeded the book, were wrong,
//     and the finding of the earlier group reported it. Unverifiable with reason
//     superseded, and the delta queue takes the queue of this group, so later
//     groups compare with it. The orders at each side and price that
//     disagreed are marked (liveOrder.rankFromGroup).
//
// The group that seeds the book is not compared (the book oracle reports
// cold_start), and it sets both queues. So when it is wrong, the next correct
// group gets the violation.
//
// After each comparison the group queue takes the queue of this group.
//
// The rule reads the outcome of the book oracle for the same group, and uses
// its gates: it compares only when the book oracle compared and found the same
// orders. When the books disagree, the queue is not the cause to find, so the
// rule is unverifiable with reason superseded.
//
// The declaration names (channel, Source ID). A snapshot group carries no
// Source ID, so the rule takes it from the instrument's InstrumentDefinition.
//
// Denominator: one finding for each complete group while --expect-queue-position
// names any pair: pass, violation, unverifiable (cold_start while the
// instrument's definition is not known, the book oracle's reason, or
// superseded when the books hold different orders or an earlier group's
// finding reported the disagreement), or na when the instrument's (channel, Source ID) is not declared
// or its definition carries no Source ID.
func (e *Engine) checkQueuePosition(ch uint8, snap *openSnapshot, snapPortSeq uint64, oracle bookOracleOutcome) {
	if e.mbo == nil || !e.cfg.ExpectQueuePosition.Any() {
		return
	}
	instrID := snap.instrID
	if e.refdata == nil {
		e.unverified(queueRule, core.ReasonColdStart, core.PortSnapshot, snapPortSeq, ch, instrID,
			"no reference data received yet, so the instrument's Source ID is not known")
		return
	}
	di, ok := e.refdata.defInfoFor(ch, instrID)
	if !ok {
		e.unverified(queueRule, core.ReasonColdStart, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d not yet known to channel %d's reference data, so its Source ID is not known", instrID, ch))
		return
	}
	if !di.hasSource {
		e.inapplicable(queueRule, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: its InstrumentDefinition carries no Source ID, so no (channel, Source ID) declaration can name it", instrID))
		return
	}
	if !e.cfg.ExpectQueuePosition.Covers(ch, di.sourceID) {
		e.inapplicable(queueRule, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: --expect-queue-position does not declare channel %d, Source ID %d", instrID, ch, di.sourceID))
		return
	}
	if !oracle.compared {
		e.unverified(queueRule, oracle.reason, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: the book oracle did not compare this group: %s", instrID, oracle.detail))
		return
	}
	if oracle.diffs > 0 {
		e.unverified(queueRule, core.ReasonSuperseded, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: the delta book and the snapshot hold different orders (SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT), so the queue is not compared", instrID))
		return
	}

	bk := e.mbo.book.book(ch, instrID)
	// The oracle replayed the deltas after K into a book seeded from the group.
	// When the delta book is at K there is nothing to replay.
	snapBook := oracle.snapBook
	if snapBook == nil {
		snapBook = newInstrBook()
		snapBook.seed(snap.orders, snap.orderSeq)
	}

	deltaInvs, n := queueInversions(bk, deltaRank, snapBook)
	groupInvs, _ := queueInversions(bk, lastGroupRank, snapBook)
	var deltaInv *queueInversion
	if len(deltaInvs) > 0 {
		deltaInv = &deltaInvs[0]
	}
	switch {
	case deltaInv == nil && rankFromGroup(bk, snapBook):
		e.unverified(queueRule, core.ReasonSuperseded, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: the snapshot gives the queue of the book, but the book took part of that queue from an earlier group "+
				"whose finding reported the disagreement (%d order(s))", instrID, n))
	case deltaInv == nil:
		e.passed(queueRule, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: the snapshot gives the queue position that the deltas give, at each side and price (%d order(s))", instrID, n))
	case len(groupInvs) == 0:
		e.unverified(queueRule, core.ReasonSuperseded, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d, side %d, price %d: order %d before order %d, as in the last group; the delta queue disagrees, "+
				"and the last group's finding reported it. The delta queue takes this group's queue",
				instrID, deltaInv.side, deltaInv.price, deltaInv.second, deltaInv.first))
		inverted := map[[2]int64]bool{}
		for _, inv := range deltaInvs {
			inverted[[2]int64{int64(inv.side), inv.price}] = true
		}
		adoptQueue(bk, snapBook, func(lo *liveOrder, r uint64) {
			lo.rank = r
			if inverted[[2]int64{int64(lo.side), lo.price}] {
				lo.rankFromGroup = true
			}
		})
	default:
		e.Emit(queueRule, core.Violation, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d, side %d, price %d: order %d before order %d; the delta queue and the last group's queue disagree. "+
				"Possible causes: this group, the group that seeded the book, or a delta",
				instrID, deltaInv.side, deltaInv.price, deltaInv.second, deltaInv.first))
	}
	adoptQueue(bk, snapBook, func(lo *liveOrder, r uint64) { lo.groupRank = r })
}

// rankFromGroup reports whether an order that both books hold has a delta
// queue rank that came from a group (liveOrder.rankFromGroup).
func rankFromGroup(bk, snapBook *instrBook) bool {
	for id, lo := range bk.live {
		if _, ok := snapBook.live[id]; ok && lo.rankFromGroup {
			return true
		}
	}
	return false
}

// deltaRank and lastGroupRank select one of the two queues of a book order.
func deltaRank(lo liveOrder) uint64     { return lo.rank }
func lastGroupRank(lo liveOrder) uint64 { return lo.groupRank }

// adoptQueue sets, with set, one queue of each order of bk to the rank that
// snapBook gives it. The ranks of snapBook come from its own counter, so the
// counter of bk moves past them: a later order goes to the back of each queue.
func adoptQueue(bk, snapBook *instrBook, set func(*liveOrder, uint64)) {
	for id, lo := range bk.live {
		if so, ok := snapBook.live[id]; ok {
			set(&lo, so.rank)
			bk.live[id] = lo
		}
	}
	bk.nextRank = max(bk.nextRank, snapBook.nextRank)
}

// queueInversion is two orders at one side and price that two books queue in
// opposite sequence: the first book puts first before second.
type queueInversion struct {
	side          uint8
	price         int64
	first, second uint64
}

// firstQueueInversion is the first result of queueInversions, or nil.
func firstQueueInversion(a *instrBook, rankA func(liveOrder) uint64, b *instrBook) (*queueInversion, int) {
	invs, n := queueInversions(a, rankA, b)
	if len(invs) == 0 {
		return nil, n
	}
	return &invs[0], n
}

// queueInversions compares the queue of book a, by the rank that rankA selects,
// with the queue of book b, by liveOrder.rank. It reads the orders that both
// books hold, and returns, for each side and price, the first pair that b
// queues in the opposite sequence of a, in side and price sequence. n is the
// number of orders compared. The result does not depend on map iteration.
func queueInversions(a *instrBook, rankA func(liveOrder) uint64, b *instrBook) (invs []queueInversion, n int) {
	type key struct {
		side  uint8
		price int64
	}
	type entry struct {
		id           uint64
		rankA, rankB uint64
	}
	levels := map[key][]entry{}
	for id, la := range a.live {
		lb, ok := b.live[id]
		if !ok {
			continue
		}
		k := key{la.side, la.price}
		levels[k] = append(levels[k], entry{id, rankA(la), lb.rank})
		n++
	}
	keys := make([]key, 0, len(levels))
	for k := range levels {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(x, y key) int {
		if c := cmp.Compare(x.side, y.side); c != 0 {
			return c
		}
		return cmp.Compare(x.price, y.price)
	})
	for _, k := range keys {
		es := levels[k]
		slices.SortFunc(es, func(x, y entry) int { return cmp.Compare(x.rankA, y.rankA) })
		for i := 1; i < len(es); i++ {
			if es[i].rankB < es[i-1].rankB {
				invs = append(invs, queueInversion{side: k.side, price: k.price, first: es[i-1].id, second: es[i].id})
				break
			}
		}
	}
	return invs, n
}
