package engine

import (
	"fmt"
	"maps"
	"net/netip"
	"slices"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
)

// The market-by-price consumer: reconstructs each instrument's ladder from the
// delta stream, validates snapshot-group structure on the snapshot port, and diffs
// the two at every group.
//
// **Why this needs far less state than the market-by-order consumer.** That one
// carries `bookTrusted`, `bookCorruptedByDup` and an order-id set, because a
// snapshot there enumerates a resting-order population and a missed `OrderAdd`
// leaves the set incomplete in ways later messages cannot repair. Here a snapshot
// *replaces* the ladder outright, and every `LevelUpdate` states the complete
// resulting state of one level, so an instrument's trust has exactly two states:
// continuous since its last completed snapshot, or not. The simpler model is the
// spec's own, not a shortcut.

type mbpInstrKey struct {
	ch      uint8
	instrID uint32
}

// mbpJournalEntry is one applied delta, kept so the consumer can reconstruct its
// own state **as of any per-instrument seq** in the window.
//
// That is the whole reason a journal exists rather than a plain buffer. A
// snapshot is captured at some `K`, and by the time the group is classified the
// consumer has usually applied past it — the ports drain independently. Rewinding
// is not available: `Quantity = 0` carries no pre-image, so the spec says so
// outright. Replaying forward from the last adopted snapshot is.
type mbpJournalEntry struct {
	perSeq uint32
	// clear is set for a BookClear; the level fields are then its scope.
	clear     bool
	side      uint8
	scope     uint8
	price     int64
	qty       uint64
	fromPrice int64
}

// maxMBPJournal bounds the per-instrument journal.
//
// The spec requires a bounded buffer and a defined overflow policy, for the same
// reason it gives: worst case is one snapshot cycle of channel traffic, and an
// operator stretching the cycle for bandwidth is also stretching this. On
// overflow the instrument goes unverifiable until a baseline subsumes what was
// dropped, rather than the journal growing without limit.
//
// Sized against a real venue: a 78-instrument Phoenix capture peaked at 9,529
// entries on its busiest instrument, so a bound near it blinds the rule to
// exactly the markets worth checking.
const maxMBPJournal = 16384

type mbpInstr struct {
	book *mbpBook
	// lastSeq is the last applied Per-Instrument Seq; lastSeqSet distinguishes
	// "none yet this era" from "seq 0", which is not a legal delta value.
	lastSeq    uint32
	lastSeqSet bool
	// holeTop is the Per-Instrument Seq of the first delta after the highest
	// hole in the delta history, and holeOpen is true while no adopted baseline
	// has reached holeTop - 1. The deltas just below holeTop are not in the
	// journal. A baseline at a K below holeTop - 1 therefore has a hole after it,
	// and stateAsOf cannot see the hole. holeReason names the cause. See markHole
	// and finishMBPSnapshot. holeTop is a uint64 because the hole after a
	// baseline at the last uint32 Per-Instrument Seq has its top at 2^32.
	holeTop    uint64
	holeOpen   bool
	holeReason string
	// ready is true once a snapshot group for this instrument has completed, which
	// is what makes the reconstructed ladder comparable to the next one.
	ready bool
	// gapped is set by a per-instrument sequence gap and cleared by the next
	// completed snapshot. While set, the reconstruction is known-incomplete, so a
	// mismatch is Unverifiable rather than a publisher defect: loss is never
	// reported as non-conformance.
	gapped bool
	// sawSnapshotSinceDelta tracks whether a snapshot completed since the last
	// delta, so a delta restarting at 1 across that boundary is attributable.
	sawSnapshotSinceDelta bool
	// awaitingRecovery is true from an InstrumentReset of the instrument until a
	// group at or after its New Anchor Seq, recoveryAnchor, completes. A group
	// that opens meanwhile anchored before recoveryAnchor shows the ladder that
	// the reset discards (#172).
	awaitingRecovery bool
	recoveryAnchor   uint64
	// captureEpoch is the arrival-time capture-loss epoch of the last delta that
	// established or advanced this instrument's numbering. Behind the epoch
	// stamped on the delta in hand, it means the capture admitted a drop between
	// the two, so this instrument's gap is one the drop can account for; equal,
	// the drop has already been spent on it. See mbpDensityStatus.
	captureEpoch uint64
	// loss holds the channel's market-data loss counters as of the last delta
	// that established or advanced this instrument's numbering. When the channel
	// has lost a datagram since, that loss can account for this instrument's next
	// gap. Spent the same way as captureEpoch. See mbpDensityStatus.
	loss mbpLossMark
	// base is the last adopted snapshot's ladder, as of baseK; journal holds every
	// delta applied since, in arrival order. Together they reconstruct the
	// consumer's state at any seq in the window.
	base    map[mbpLevelKey]uint64
	baseK   uint32
	baseSet bool
	// baseAnchor is the Anchor Seq of the group that gave base. A market-data
	// datagram lost after it can carry an InstrumentReset of this instrument,
	// which the Per-Instrument Seq does not show, so a mismatch after such a
	// loss is not the publisher's (#154). See Engine.mbpLossSinceBase.
	baseAnchor uint64
	// baseDropped is the arrival-time drop counter (intakeTuple.mktdataDropped)
	// of the datagram that completed base. These drops have no Sequence Number,
	// so a drop after it can be any datagram after the baseline.
	baseDropped uint64
	// baseCaptureEpoch is the capture-loss epoch of the datagram that completed
	// base. A later epoch says that the recorder admitted a drop since, so a
	// drop after the baseline is the recorder's (capture_loss), not the
	// network's.
	baseCaptureEpoch uint64
	journal          []mbpJournalEntry
	overflow         bool
	// droppedMax is the highest Per-Instrument Seq the bound discarded. A dropped
	// delta never comes back, so overflow clears only once a baseline subsumes it.
	droppedMax uint32
	// deltaSrc is the source IP address of the last delta that seeded or advanced
	// lastSeq, and baseSrc the source IP address of the snapshot group adopted as base.
	// The zero Addr means "not known". See mbpNewSession.
	deltaSrc netip.Addr
	baseSrc  netip.Addr
	// replacedSrc is the address of the baseline that a group from another address
	// replaced, and replacedDeltaSrc the address of the last accepted delta at that
	// moment. While replacedSrc is set, lastSeq and the journal past baseK can be
	// the old session's, so a group that disagrees with them is unverifiable, not a
	// violation. The wait ends on a group that agrees with them, or on a delta
	// accepted from an address that is neither of the two: those are the old
	// publisher's addresses, and its last deltas can still leave a reorder buffer
	// after the new group. On a channel whose ports are on different addresses,
	// the deltas keep coming from replacedDeltaSrc after the snapshot address moves,
	// so there the wait ends on the first group that agrees.
	replacedSrc      netip.Addr
	replacedDeltaSrc netip.Addr
}

// restart discards the instrument's reconstruction and its Per-Instrument Seq
// tracker, so that the next delta seeds the tracker and the next completed group
// is a new baseline.
func (in *mbpInstr) restart() {
	in.book = newMBPBook()
	in.ready = false
	in.gapped = false
	in.lastSeq, in.lastSeqSet = 0, false
	in.holeTop, in.holeOpen, in.holeReason = 0, false, ""
	in.sawSnapshotSinceDelta = false
	in.awaitingRecovery, in.recoveryAnchor = false, 0
	in.base, in.baseSet, in.journal = nil, false, nil
	in.overflow, in.droppedMax = false, 0
	in.deltaSrc, in.baseSrc = netip.Addr{}, netip.Addr{}
	in.replacedSrc, in.replacedDeltaSrc = netip.Addr{}, netip.Addr{}
}

// markHole records that the journal holds no delta just below top, for reason.
// Three things make a hole:
//
//   - the first delta seeds the tracker at its own number, and nothing shows
//     the deltas below it (core.ReasonColdStart);
//   - a forward gap skips the deltas below the number on the wire
//     (core.ReasonLoss);
//   - a group behind the adopted baseline becomes the baseline, and the deltas
//     between the two baselines were pruned with the earlier one
//     (core.ReasonReorder).
//
// Only the highest hole is kept: a baseline that reaches it also reaches every
// hole below it.
func (in *mbpInstr) markHole(top uint64, reason string) {
	if in.holeOpen && top < in.holeTop {
		return
	}
	in.holeTop, in.holeOpen, in.holeReason = top, true, reason
}

// accept records that the delta in front of the engine, from src, seeded or
// advanced the Per-Instrument Seq tracker.
func (in *mbpInstr) accept(src netip.Addr, captureEpoch uint64, loss mbpLossMark, dense bool) {
	if dense {
		in.captureEpoch = captureEpoch
		in.loss.spend(loss)
	}
	in.deltaSrc = src
	if in.replacedSrc.IsValid() && src != in.replacedSrc && src != in.replacedDeltaSrc {
		in.replacedSrc, in.replacedDeltaSrc = netip.Addr{}, netip.Addr{}
	}
}

// stateAsOf replays the base ladder plus every journalled delta at or below k.
func (in *mbpInstr) stateAsOf(k uint32) map[mbpLevelKey]uint64 {
	b := &mbpBook{levels: make(map[mbpLevelKey]uint64, len(in.base))}
	for key, v := range in.base {
		b.levels[key] = v
	}
	for _, e := range in.journal {
		if e.perSeq > k {
			break
		}
		if e.clear {
			b.applyBookClear(e.side, e.scope, e.fromPrice)
			continue
		}
		b.applyLevelUpdate(e.side, e.price, e.qty)
	}
	return b.levels
}

func (in *mbpInstr) record(e mbpJournalEntry) {
	if len(in.journal) >= maxMBPJournal {
		in.overflow = true
		if e.perSeq > in.droppedMax {
			in.droppedMax = e.perSeq
		}
		return
	}
	in.journal = append(in.journal, e)
}

// mbpOpenSnap is a snapshot group in flight on the snapshot port.
type mbpOpenSnap struct {
	key     mbpInstrKey
	snapID  uint32
	anchor  uint64
	total   uint32
	lastK   uint32
	depth   uint32
	levels  map[mbpLevelKey]uint64
	count   uint32
	dupKeys int
	// dirty is set by a snapshot-port sequence gap observed **during** this group,
	// which is the precise condition under which loss can account for a structural
	// anomaly in it: a dropped datagram can carry away a `SnapshotLevel` or the
	// `SnapshotEnd` itself. Gaps before the Begin do not set it — the Begin
	// re-established everything this group needs.
	dirty bool
	// cleanCount and cleanDupKeys are count and dupKeys as they stood when dirty
	// first flipped: the levels that arrived before any loss in this group. Loss
	// can merge the next group's levels into this one only after a gap, so an
	// over-count or a repeated key that these already show is the publisher's.
	cleanCount   uint32
	cleanDupKeys int
	// lastSnapPortSeq is the snapshot-port sequence of the most recent frame seen
	// for this group. Tracked with an explicit `set` flag rather than a zero
	// sentinel because seq 0 is the first frame of an era, not "unset".
	lastSnapPortSeq    uint64
	lastSnapPortSeqSet bool
	// resetDiscarded is true when an InstrumentReset of the group's instrument
	// arrived while the group was open, with a New Anchor Seq after the group's
	// Anchor Seq. Step 1 discards the group, but the publisher can complete it
	// (option a) or stop it (option b). The engine keeps the group open and
	// grades its structure. The oracle does not compare it, and it does not
	// become the baseline.
	resetDiscarded bool
}

type mbpState struct {
	instr map[mbpInstrKey]*mbpInstr
	// gaps holds, per channel, the mktdata Sequence Numbers that the channel
	// lost in this era: a forward gap in the series, or a datagram truncated in
	// transit. At most maxMBPGaps ranges stay. evicted covers the ranges that
	// the bound discarded. See Engine.mbpLossSinceBase.
	gaps    map[uint8][]mbpGapRange
	evicted map[uint8]mbpGapRange
	// open holds the group in flight, **keyed by channel**.
	//
	// The spec's non-interleaving rule scopes to one instrument stream, and a
	// channel is an independent state machine with its own snapshot cycle — the
	// frame header carries `Channel ID` precisely because a deployment may shard
	// instruments across channels and carry more than one of them on a port. A
	// single slot made two conformant channels sharing a snapshot port look like an
	// interleaving publisher, and silently discarded one of their groups.
	open map[uint8]*mbpOpenSnap
	// sawBegin records the channels whose first SnapshotBegin this run has seen;
	// until then an orphan predates the observation window (see mbpOrphanStatus).
	sawBegin map[uint8]bool
	// resetCount holds, per channel, the Reset Count of the era the state of
	// that channel is built for; see Engine.mbpObserveEra.
	resetCount map[uint8]uint8
	// leftCount holds, per channel, the Reset Count of the era the channel left
	// at its last wipe.
	leftCount map[uint8]uint8
	// oldEra is true on the straggler state of an era that the channel instance
	// has left (withMBPEra).
	oldEra bool
}

func newMBPState() *mbpState {
	return &mbpState{
		instr:      make(map[mbpInstrKey]*mbpInstr),
		gaps:       make(map[uint8][]mbpGapRange),
		evicted:    make(map[uint8]mbpGapRange),
		open:       make(map[uint8]*mbpOpenSnap),
		sawBegin:   make(map[uint8]bool),
		resetCount: make(map[uint8]uint8),
		leftCount:  make(map[uint8]uint8),
	}
}

// get returns one instrument's tracker, creating it at the caller's current
// capture-loss epoch: a series that starts after a drop cannot show a gap the
// drop explains, which is the same reason ObserveCaptureLoss does not taint an
// instance first seen after it. Seeding a new tracker at zero instead would hand
// the excuse to every instrument that appears after any drop — including the
// whole set rebuilt behind a Reset Count.
func (s *mbpState) get(k mbpInstrKey, captureEpoch uint64, loss mbpLossMark) *mbpInstr {
	if in, ok := s.instr[k]; ok {
		return in
	}
	in := &mbpInstr{book: newMBPBook(), captureEpoch: captureEpoch, loss: loss}
	s.instr[k] = in
	return in
}

// wipeChannel discards the per-instrument state and the group in flight of one
// channel. Per-Instrument Seq restarts at 1 and Snapshot ID is scoped to the era,
// so carrying either across a reset would judge new-era messages against
// discarded numbers.
//
// **One channel, not all of them.** Each channel has its own Reset Count. A wipe
// of every channel on one channel's reset dropped the other channel's group in
// flight, so each of its later SnapshotLevel datagrams read as a
// MBP.SNAP.GROUP_STRUCTURE orphan, on a channel that did nothing.
func (s *mbpState) wipeChannel(ch uint8) {
	for k := range s.instr {
		if k.ch == ch {
			delete(s.instr, k)
		}
	}
	delete(s.open, ch)
	delete(s.gaps, ch)
	delete(s.evicted, ch)
}

func (e *Engine) ensureMBP() {
	if e.mbp == nil {
		e.mbp = newMBPState()
	}
}

// mbpObserveEra discards the channel's market-by-price state when an accepted
// frame is the first one of a new era for its source address and Channel ID. It
// also taints the channel's snapshot series when a *different* port led the reset.
//
// **Once per era, no matter which port sees it.** Reset Count is shared across
// the three ports, but each port observes it independently. A wipe per port let
// the second and third port to cross one reset destroy state the first had
// already rebuilt: a real per-instrument gap right after a reset was swallowed by
// the tool's own bookkeeping, and a snapshot group in flight was dropped.
//
// **Era order is arrival order** (see eraOrder), not a comparison of values. The
// spec makes any change of the Reset Count a reset. A comparison of values read a
// reset of more than 127 steps as an older era and kept the old state, and it
// compared the Reset Counts of different channels with each other.
//
// **Called on every accepted frame, not only on a port's era advance**, which is
// where this diverges from `mboState.onResetCountForEra`. A port seeds its era from
// whatever `ResetCount` arrives first without that counting as an advance, so a
// capture whose mktdata frames all begin in era 1 while refdata still carries an
// era-0 frame gets no advance on mktdata at all. A frame from a port that is
// still behind the reset belongs to an earlier era and wipes nothing.
//
// **The state is keyed by channel, and the era order by source address.** So
// every new era of an address is compared with the era the channel's state is
// built for, the first era of the address included: a publisher that restarts
// on a new address starts a new era, and the state of the old session would
// read the new session's deltas as late duplicates. It wipes only when its Reset
// Count differs from that era's. The same Reset Count on another address is a
// lease move, in the era the channel already wiped for, and a second wipe would
// discard state the first port rebuilt. Only the first era of the channel in the
// run is recorded and not applied.
//
// **An address whose first era is the one the channel last left is behind the
// reset**, not a new session. Its datagram was in a reorder buffer while another
// address wiped for the new era. It wipes nothing and leaves the record as it
// is, so its later entry into the new era does not wipe again.
//
// That taint keeps the wipe's own consequences off the publisher's record where
// the straggler state (withMBPEra) does not reach. The straggler state takes the
// old-era datagrams of the instance that wiped. The taint is channel-wide, and it
// also reaches a snapshot series keyed under another address, as after a lease
// move (TestSnapTaintIsChannelWide). The datagrams of that series are not
// stragglers of the instance that wiped, so they go to the new-era state. Without
// the taint, the tail of a group that the wipe dropped is a false
// MBP.SNAP.GROUP_STRUCTURE orphan there. The snapshot series clears the flag when
// it advances its own era. Skipped when the
// snapshot port led the reset, since it has already advanced and its new-era groups
// are clean (F4).
func (e *Engine) mbpObserveEra(pt *portTracker, port core.Port, ch uint8) {
	e.mbpStale = false
	if e.cfg.Feed != core.FeedMBP {
		return
	}
	e.ensureMBP()
	o := pt.order
	if o.mbpSeenSet && pt.eraPos <= o.mbpSeen {
		// An earlier era than the latest one of the instance is a straggler: the
		// port drains its reorder buffer after another port entered the new era.
		e.mbpStale = pt.eraPos < o.mbpSeen
		return
	}
	first := !o.mbpSeenSet
	o.mbpSeen, o.mbpSeenSet = pt.eraPos, true
	if left, ok := e.mbp.leftCount[ch]; first && ok && left == pt.era {
		return
	}
	last, ok := e.mbp.resetCount[ch]
	e.mbp.resetCount[ch] = pt.era
	if !ok || last == pt.era {
		// The first era of this channel, or the era its state is built for, seen
		// on another address.
		return
	}
	e.mbp.leftCount[ch] = last
	e.mbp.wipeChannel(ch)
	e.flushMBPHeld(ch, false, "the channel entered a new era")
	// The stragglers of an earlier era end with the era after it.
	e.closeMBPStraggler(ch)
	if port == core.PortSnapshot {
		return
	}
	e.taintOn(core.PortSnapshot, ch)
}

// mbpStraggler is the state that the datagrams of one era, which the channel
// instance has left, are graded against.
type mbpStraggler struct {
	state   *mbpState
	orderID uint64
	pos     uint64
}

// withMBPEra runs fn, one of the market-by-price checks of the datagram that
// classify is handling, against the state of the datagram's era.
//
// **A straggler does not act on the state of the new era.** One port of an
// instance enters a new era first, and mbpObserveEra wipes the channel. The
// other ports still classify the old-era datagrams in their reorder buffers
// before they advance. Without this, an old-era snapshot group then becomes the
// baseline of its instrument in the new era. Its Last Instrument Seq stays in the
// tracker, the new era's first delta (Per-Instrument Seq 1) reads as a restart
// after a snapshot, and every later group reads as a baseline before a hole,
// until the instrument's new series passes the old value. On a quiet instrument
// that is never.
//
// A straggler is graded against a straggler state of its era, which starts empty
// when the first straggler of that era arrives, as for market-by-order
// (selectMBOForDatagram). Its rules still report an outcome, the datagrams of one
// old-era group find each other, and the state of the new era does not change.
// The history before the wipe is gone, so a straggler is graded as at cold start.
//
// **The straggler state lives until the next wipe of the channel, a straggler of
// another era, or the end of the run.** A current-era datagram does not end it. A
// port that has not advanced classifies its old-era datagrams one at a time as its
// reorder buffer overflows, and the current-era datagrams of the other ports come
// between them. If a current-era datagram ended the state, the tail of an old-era
// group would lose its SnapshotBegin and skip the group checks.
func (e *Engine) withMBPEra(ch uint8, fn func()) {
	if !e.mbpStale {
		fn()
		return
	}
	st := e.mbpStragglers[ch]
	if st == nil || st.orderID != e.curEraOrderID || st.pos != e.curEraPos {
		e.closeMBPStraggler(ch)
		if e.mbpStragglers == nil {
			e.mbpStragglers = make(map[uint8]*mbpStraggler)
		}
		st = &mbpStraggler{state: newMBPState(), orderID: e.curEraOrderID, pos: e.curEraPos}
		st.state.oldEra = true
		e.mbpStragglers[ch] = st
	}
	live := e.mbp
	e.mbp = st.state
	defer func() { e.mbp = live }()
	fn()
}

// closeMBPStraggler decides the snapshot group that the channel's straggler state
// still has open, and discards the state. A Reset Count change ends every group
// that its era had in flight, so the group is not a publisher fault: it is
// Unverifiable, reason transition.
func (e *Engine) closeMBPStraggler(ch uint8) {
	st := e.mbpStragglers[ch]
	if st == nil {
		return
	}
	delete(e.mbpStragglers, ch)
	open := st.state.open[ch]
	if open == nil {
		return
	}
	e.withoutEvidence(func() {
		e.unverified("MBP.SNAP.GROUP_STRUCTURE", core.ReasonTransition, core.PortSnapshot, open.lastSnapPortSeq, ch, open.key.instrID,
			fmt.Sprintf("instrument %d: snapshot id %d was open in an era that a Reset Count change ended",
				open.key.instrID, open.snapID))
	})
}

// closeMBPStragglers closes the straggler state of every channel, at end of run.
func (e *Engine) closeMBPStragglers() {
	for _, ch := range slices.Sorted(maps.Keys(e.mbpStragglers)) {
		e.closeMBPStraggler(ch)
	}
}

// checkMBP validates the mktdata deltas in one frame.
func (e *Engine) checkMBP(f *wire.Frame, ch uint8) {
	e.ensureMBP()
	seq := f.Header.Sequence

	for _, m := range f.Messages {
		switch m.Type {
		case wire.TypeLevelUpdate:
			if m.Length != 48 {
				continue // MSG.LENGTH_PER_TYPE already fired
			}
			k := mbpInstrKey{ch: ch, instrID: levelUpdateInstrumentID(m)}
			in := e.mbp.get(k, e.curCaptureEpoch, e.mbpLossNow(k.ch))
			qty := levelUpdateQuantity(m)
			action := levelUpdateAction(m)

			// MBP.DELTA.ABSOLUTE_APPLY: `Quantity = 0` MUST pair with
			// `Action = 3` (Delete) and MUST NOT appear with any other value.
			// A publisher numbering the Action table from New instead of Unknown
			// puts every removal on the wire as a Change carrying zero — the exact
			// shape this catches, and one that no round-trip test can see.
			if qty == 0 && action != mbpActionDelete {
				e.Emit("MBP.DELTA.ABSOLUTE_APPLY", core.Violation, core.PortMktData, seq, ch, k.instrID,
					fmt.Sprintf("Quantity = 0 with Action = %d, which only Delete (3) may carry", action))
			}
			if qty != 0 && action == mbpActionDelete {
				e.Emit("MBP.DELTA.ABSOLUTE_APPLY", core.Violation, core.PortMktData, seq, ch, k.instrID,
					fmt.Sprintf("Action = Delete carrying Quantity = %d, which must be 0", qty))
			}

			perSeq := levelUpdatePerInstrSeq(m)
			if !e.checkMBPSeq(in, k, perSeq, seq, ch) {
				continue
			}
			side, price := levelUpdateSide(m), levelUpdatePrice(m)
			in.book.applyLevelUpdate(side, price, qty)
			in.record(mbpJournalEntry{perSeq: perSeq, side: side, price: price, qty: qty})

		case wire.TypeBookClear:
			if m.Length != 36 {
				continue
			}
			k := mbpInstrKey{ch: ch, instrID: bookClearInstrumentID(m)}
			in := e.mbp.get(k, e.curCaptureEpoch, e.mbpLossNow(k.ch))
			side, scope := bookClearClearSide(m), bookClearScope(m)

			// One price cannot bound both sides, so `Scope = 1` with
			// `Clear Side = Both` is malformed. Discard it rather than guess which
			// side was meant.
			if scope == mbpScopeFromPrice && side == mbpClearSideBoth {
				e.Emit("MBP.DELTA.ABSOLUTE_APPLY", core.Violation, core.PortMktData, seq, ch, k.instrID,
					"BookClear with Scope = 1 and Clear Side = Both is malformed: one price cannot bound both sides")
				// **The sequence check still runs.** `Per-Instrument Seq` is readable
				// whatever the scope/side combination says, and skipping the tracker made
				// the next well-formed delta a false `PERINSTR_DENSITY` finding on top of
				// this one — two findings for one defect, the second naming the wrong
				// problem. The mutation is discarded, because a malformed clear has no
				// defined one, and the instrument goes untrusted until its next completed
				// group so the reconstruction oracle does not report the same defect a
				// third time.
				e.checkMBPSeq(in, k, bookClearPerInstrSeq(m), seq, ch)
				in.gapped = true
				continue
			}
			perSeq := bookClearPerInstrSeq(m)
			if !e.checkMBPSeq(in, k, perSeq, seq, ch) {
				continue
			}
			from := bookClearFromPrice(m)
			in.book.applyBookClear(side, scope, from)
			in.record(mbpJournalEntry{perSeq: perSeq, clear: true, side: side, scope: scope, fromPrice: from})

		case wire.TypeInstrReset:
			if m.Length != 28 {
				continue
			}
			k := mbpInstrKey{ch: ch, instrID: instrResetInstrumentID(m)}
			in := e.mbp.get(k, e.curCaptureEpoch, e.mbpLossNow(k.ch))
			// The reset discards level state and requires a recovery snapshot
			// before deltas resume, so the reconstruction restarts from there.
			in.restart()
			in.awaitingRecovery, in.recoveryAnchor = true, instrResetNewAnchorSeq(m)
			// The recovery snapshot is out of cycle: MBP.SNAP.CYCLE_PERIOD does not
			// count it as a periodic one.
			e.snapCycleReset(ch, k.instrID, instrResetNewAnchorSeq(m), f.Header.SendTS)
			// A mismatch of a group that this reset precedes was compared with the
			// ladder the reset discards.
			e.dropMBPHeldForReset(ch, k.instrID, instrResetNewAnchorSeq(m))
			// Step 1 discards "any open snapshot for `I`" too. The publisher can
			// complete that group (option a), and the reset and the group use
			// different ports, so the engine can read the reset before the rest of a
			// group that the publisher sent first (malbeclabs/hyperliquid#745). The
			// group stays open, and its levels and its End stay in it. It is marked
			// so that it does not reach the oracle or the baseline.
			//
			// A group with an Anchor Seq at or after New Anchor Seq is not that group.
			// It is the recovery snapshot that the reset requires. The publisher sends
			// it after the reset, but the two travel on different ports, so the engine
			// can classify its SnapshotBegin first. Step 3 accepts this snapshot.
			if open := e.mbp.open[ch]; open != nil && open.key == k &&
				open.anchor < instrResetNewAnchorSeq(m) {
				open.resetDiscarded = true
			}
		}
	}
}

// mbpNewSession reports whether the datagram in front of the engine starts a new
// publisher session for one instrument: it comes from another source IP address than
// prev, and it does not continue that address's series. checkMBPSeq and
// finishMBPSnapshot then restart the instrument.
//
// **A publisher session on a new source IP address restarts the instrument.** The
// state is keyed by channel, and mbpObserveEra wipes it when a new address arrives
// in a new era. It does not wipe when the new address arrives in the era the
// channel's state is built for (read as a lease move), or in the era the channel
// last left (read as a datagram behind the reset). A replacement publisher can
// arrive in either. Its Per-Instrument Seq series and its ladders have no relation
// to the old session's, and without a restart:
//
//   - a series below the old tracker is discarded as late duplicates, so the
//     replacement's deltas are never applied, and every group is diffed against
//     the old session's ladder and journal: a MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT
//     violation on each group until the new series passes the old one;
//   - a series above the old tracker is a MBP.DELTA.PERINSTR_DENSITY violation.
//
// So the instrument restarts when a delta comes from another address than the last
// accepted one and does not continue the series (anything but lastSeq+1), or when a
// completed group comes from another address than the adopted baseline and its Last
// Instrument Seq is behind that baseline. A lease move inside one session continues
// the series, so it does not restart. Each port is compared with its own last
// address, because the ports of one channel can be on different addresses.
//
// The cost is in one direction: a real gap or a real late group that coincides with
// an address change is read as a new session, which is silence, not a false finding.
func (e *Engine) mbpNewSession(prev netip.Addr, continues bool) bool {
	return prev.IsValid() && e.curSrc != prev && !continues
}

// checkMBPSeq validates the per-instrument sequence and updates the tracker.
//
// Both `LevelUpdate` and `BookClear` share one series, because both mutate the
// book and their relative order is significant.
//
// **Returns false when the message MUST NOT be applied.** The tracker advances
// only on a path the subscriber accepts; a duplicate or late delta advances
// nothing and mutates nothing, which is what the spec means by discarding it
// silently.
func (e *Engine) checkMBPSeq(in *mbpInstr, k mbpInstrKey, got uint32, seq uint64, ch uint8) bool {
	// Cleared on every *observed* delta, accepted or not: the flag exists only to
	// make a restart-at-1 immediately after a group attributable, and one delta has
	// now answered that question either way.
	sawSnapshot := in.sawSnapshotSinceDelta
	in.sawSnapshotSinceDelta = false

	// The series a delta is compared with belongs to the address of the last
	// accepted delta, or, when the instrument has had groups and no delta, to the
	// address of the adopted group: a group that raised lastSeq set no deltaSrc, and
	// without this a replacement's first delta on such an instrument could not
	// restart it.
	prev := in.deltaSrc
	if !prev.IsValid() {
		prev = in.baseSrc
	}
	if in.lastSeqSet && e.mbpNewSession(prev, got == in.lastSeq+1) {
		// A new session's first delta only seeds the tracker, so the density rule is
		// told so rather than left silent.
		e.unverified("MBP.DELTA.PERINSTR_DENSITY", core.ReasonTransition, core.PortMktData, seq, ch, k.instrID,
			fmt.Sprintf("Per-Instrument Seq %d from another source IP address than the series at %d: a new publisher session, so the instrument restarts",
				got, in.lastSeq))
		in.restart()
		sawSnapshot = false
	}

	if !in.lastSeqSet {
		// The first delta seeds the tracker at its own number. Nothing shows the
		// deltas below it, so a baseline below got - 1 cannot be compared with this
		// journal.
		in.lastSeq, in.lastSeqSet = got, true
		in.markHole(uint64(got), core.ReasonColdStart)
		in.accept(e.curSrc, e.curCaptureEpoch, e.mbpLossNow(k.ch), true)
		return true
	}

	// MBP.DELTA.PERINSTR_NO_SNAPSHOT_RESET: the series is NOT reset at snapshot
	// boundaries — it restarts only on a Reset Count change. Without that, a
	// subscriber that missed a snapshot but then saw seq 1 could not tell a fresh
	// post-snapshot delta from a late duplicate of an old one.
	//
	// Scoped to an actual *restart*, not to any backwards step. A delta carrying a
	// number at or below the tracker right after a group is the ordinary in-flight
	// case — the two ports are independent, so a delta captured before the snapshot
	// can be delivered after it — and the spec has the subscriber discard it as a
	// duplicate rather than complain.
	if sawSnapshot && got == 1 && in.lastSeq > 1 {
		e.Emit("MBP.DELTA.PERINSTR_NO_SNAPSHOT_RESET", core.Violation, core.PortMktData, seq, ch, k.instrID,
			fmt.Sprintf("Per-Instrument Seq restarted at 1 after a snapshot (tracker was %d); the series restarts only on a Reset Count change",
				in.lastSeq))
		// Reported and discarded: the publisher's numbering no longer corresponds to
		// the tracker, so nothing can be applied with confidence until the next
		// completed group re-establishes both.
		in.gapped = true
		return false
	}

	switch {
	case got == in.lastSeq+1:
		// Dense, as required — and a dense step is proof this instrument's chain
		// survived whatever the capture admitted losing, so the excuse below is
		// spent rather than held for a gap this drop cannot have caused.
		in.lastSeq = got
		in.accept(e.curSrc, e.curCaptureEpoch, e.mbpLossNow(k.ch), true)
		return true
	case got > in.lastSeq+1:
		// A forward gap. Publishers MUST emit densely, but loss is
		// indistinguishable from a skip at this layer, so this is reported and the
		// instrument's reconstruction is marked untrustworthy until its next
		// snapshot rather than blamed for a later mismatch. The tracker advances to
		// the number actually on the wire: the following delta is dense against
		// *this* one, not against the number the gap skipped.
		st, reason := e.mbpDensityStatus(in, k.ch)
		e.emitOwnReason("MBP.DELTA.PERINSTR_DENSITY", st, core.PortMktData, seq, ch, k.instrID,
			fmt.Sprintf("Per-Instrument Seq jumped %d -> %d (expected %d)", in.lastSeq, got, in.lastSeq+1),
			reason)
		in.gapped = true
		in.markHole(uint64(got), core.ReasonLoss)
		in.lastSeq = got
		in.accept(e.curSrc, e.curCaptureEpoch, e.mbpLossNow(k.ch), false)
		return true
	default:
		// `<= lastSeq` is a duplicate or a late message, which is exactly what the
		// monotonic-within-era rule exists to make readable — and the spec has the
		// subscriber "discard silently", not report. Multicast duplicates, and a
		// snapshot adopted at `K` legitimately precedes deltas at or below `K` that
		// were already in flight.
		//
		// **Neither applied nor counted against the tracker.** Advancing it here
		// rewound the tracker on a late duplicate, which turned the very next dense
		// delta into a false `PERINSTR_DENSITY` finding and left the journal
		// non-monotonic, so `stateAsOf` replayed a stale quantity and the oracle
		// blamed the publisher for it. Dropping it outright is what the spec's
		// subscriber does, and it leaves the reconstruction exactly as-of `lastSeq` —
		// still comparable, so the instrument is not marked gapped either.
		return false
	}
}

// mbpGroupStatus is the status a `GROUP_STRUCTURE` finding carries when transport
// loss could account for it.
//
// **A conformance tool must not report ordinary transport reality as publisher
// misconduct** — that is the one failure mode that trains an operator to ignore
// the tool. One lost snapshot datagram used to yield one MUST finding per
// surviving level of the group it belonged to. `open` is nil for an orphan, where
// there is no group flag to consult and the era-wide window is all there is.
func (e *Engine) mbpGroupStatus(ch uint8, open *mbpOpenSnap) core.Status {
	if open != nil && open.dirty {
		return core.Unverifiable
	}
	if !e.gateDetectorSnap(ch) {
		return core.Unverifiable
	}
	return core.Violation
}

// mbpDensityStatus grades a per-instrument sequence gap.
//
// At this layer a publisher's skip and a lost datagram look the same. What tells
// them apart is the Sequence Number series of the channel instances: a publisher
// that skips a Per-Instrument Seq still sends its datagrams densely, while a lost
// datagram also leaves a gap in its channel instance's Sequence Number series. So
// a per-instrument gap is a Violation only when no market-data datagram of the
// channel went missing since the instrument's last dense step. Otherwise it is
// Unverifiable: the missing datagram could have carried the missing deltas, and a
// conformance tool must not report ordinary transport loss as publisher
// misconduct. One lost datagram breaks the chain of every instrument it carried,
// so grading those gaps turned each loss on the path to a recorder into several
// MUST findings.
//
// Two kinds of loss are told apart. Admitted capture loss (captureEpoch) means the
// recorder failed to write datagrams it received, so the gap belongs to the
// archive; its reason is capture_loss. Transport loss (the loss counters) means
// the datagrams never arrived, arrived truncated, or were dropped with an evicted
// instance; its reason is loss. The reason is final: emitOwnReason keeps emit
// from renaming it from the channel-wide captureDirty flag.
//
// **The excuse is per instrument and it is spent once.** A drop can account for
// the first gap each chain shows after it, and for nothing after that: the chain
// is proven intact again the moment the instrument takes one dense step. Gating
// on the port-wide window instead read every later gap in the era as loss, which
// silences a MUST rule for the rest of the era on one drop. The datagram series
// going dense again is not the bound either, because an instrument that changes
// once a minute shows the break hundreds of datagrams after the drop that caused
// it.
//
// **Per channel, not per channel instance.** The per-instrument state is keyed by
// channel, and a delta any instance of the channel carried can continue an
// instrument's series, so a drop on any instance of the channel can account for
// its gap.
//
// Spending both here rather than in the caller keeps the two halves of the
// decision (who owns this gap, and that nobody may own the next one) where they
// can only be read together.
func (e *Engine) mbpDensityStatus(in *mbpInstr, ch uint8) (core.Status, string) {
	now := e.mbpLossNow(ch)
	captured := in.captureEpoch != e.curCaptureEpoch
	lost := in.loss.behind(now)
	in.captureEpoch = e.curCaptureEpoch
	in.loss.spend(now)
	switch {
	case captured:
		return core.Unverifiable, core.ReasonCaptureLoss
	case lost:
		return core.Unverifiable, core.ReasonLoss
	}
	return core.Violation, ""
}

// mbpLossMark is a channel's market-data loss counters as one datagram sees them.
//
// gaps is Engine.mktdataGaps, which advances in classification order, as the
// rules run. dropped is the value of the arrival-time counters the datagram
// arrived at (intakeTuple.mktdataDropped). Those drops happen at arrival, and a
// datagram buffered before one is classified after it, so the current counter
// would charge that datagram with a loss that happened after it arrived. Stamped
// values are not monotonic in classification order across instances, so dropped
// is compared with > and spent with max: a datagram that arrived before a drop
// the instrument has already spent neither reopens it nor rewinds it.
type mbpLossMark struct {
	gaps, dropped uint64
}

// mbpLossNow returns the channel's loss counters for the datagram in front of
// the engine.
func (e *Engine) mbpLossNow(ch uint8) mbpLossMark {
	return mbpLossMark{gaps: e.mktdataGaps[ch], dropped: e.curMktdataDropped}
}

// behind reports whether the channel lost a market-data datagram after m was
// recorded.
func (m mbpLossMark) behind(now mbpLossMark) bool {
	return now.gaps != m.gaps || now.dropped > m.dropped
}

// spend records now, so a loss before it accounts for no later gap.
func (m *mbpLossMark) spend(now mbpLossMark) {
	m.gaps = now.gaps
	m.dropped = max(m.dropped, now.dropped)
}

// mbpGapRange is a range of mktdata Sequence Numbers that a channel lost.
// capture is true when the recorder admitted a drop before the datagram that
// showed the loss, so the recorder owns it.
type mbpGapRange struct {
	from, to uint64
	capture  bool
}

// maxMBPGaps bounds the ranges that each channel keeps.
const maxMBPGaps = 256

// mbpNoteGap records that the channel lost the mktdata Sequence Numbers from
// through to, in the state of the era of the datagram in front of the engine.
// Past maxMBPGaps, the oldest range goes into evicted, which keeps the highest
// Sequence Number that the discarded ranges covered.
func (e *Engine) mbpNoteGap(ch uint8, from, to uint64, capture bool) {
	if e.cfg.Feed != core.FeedMBP || e.mbp == nil {
		return
	}
	e.withMBPEra(ch, func() {
		s := e.mbp
		g := append(s.gaps[ch], mbpGapRange{from: from, to: to, capture: capture})
		if len(g) > maxMBPGaps {
			old, ev := g[0], s.evicted[ch]
			ev.to = max(ev.to, old.to)
			ev.capture = ev.capture || old.capture
			s.evicted[ch] = ev
			g = g[1:]
		}
		s.gaps[ch] = g
	})
}

// mbpLossSinceBase reports whether the channel lost a market-data datagram that
// can be an InstrumentReset between a baseline and a group, and names the owner.
//
// **By Sequence Number, not by the order of classification.** The baseline is
// the ladder after every mktdata datagram at or below its Anchor Seq, and the
// group is the ladder after every one at or below its own. So only a datagram
// with a Sequence Number after baseAnchor and at or below anchor can discard the
// ladder between them. The ports drain apart: the engine can count the gap
// before it adopts the baseline, or count a gap after the group's anchor before
// it completes the group. A counter read at adoption missed the first and
// excused a defect for the second.
//
// The ranges are per channel, as the rest of the market-by-price state is. A gap
// of any instance of the channel counts. A drop with no Sequence Number (a
// datagram lost with an evicted instance, or one too short to name its channel)
// counts when it came after the datagram that completed the baseline, in arrival
// order.
func (e *Engine) mbpLossSinceBase(ch uint8, baseAnchor, anchor, baseDropped, baseEpoch uint64) (bool, string) {
	lost, capture := false, false
	in := func(r mbpGapRange) {
		if r.to > baseAnchor && r.from <= anchor {
			lost, capture = true, capture || r.capture
		}
	}
	for _, r := range e.mbp.gaps[ch] {
		in(r)
	}
	if ev, ok := e.mbp.evicted[ch]; ok && ev.to > baseAnchor {
		lost, capture = true, capture || ev.capture
	}
	if !lost && e.curMktdataDropped > baseDropped {
		lost, capture = true, e.curCaptureEpoch != baseEpoch
	}
	switch {
	case !lost:
		return false, ""
	case capture:
		return true, core.ReasonCaptureLoss
	}
	return true, core.ReasonLoss
}

// mbpReason renders the bounded metric reason that pairs with the status above.
func mbpReason(st core.Status) string {
	if st == core.Unverifiable {
		return core.ReasonLoss
	}
	return ""
}

// mbpOrphanStatus grades a snapshot-port message that belongs to no open group.
//
// **Before the channel's first `SnapshotBegin`, forgiven; after it, charged.** The
// rotation is continuous, so every capture and every live join opens mid-group —
// the tail's treatment in `flushOpenMBPSnaps`, applied to the head. But after one,
// an orphan has no group. The tail of a group that an `InstrumentReset` discarded
// stays in that group (resetDiscarded), so it is not an orphan. Blanket-forgiving
// orphans silences the rule while still looking clean on a capture's head
// (malbeclabs/phoenix#163).
//
// On a straggler state, an orphan before its first `SnapshotBegin` belongs to a
// group that began before the wipe. The Reset Count change ended that group, so
// the reason is transition.
func (e *Engine) mbpOrphanStatus(ch uint8) (core.Status, string) {
	if e.mbp.oldEra && !e.mbp.sawBegin[ch] {
		return core.Unverifiable, core.ReasonTransition
	}
	if !e.mbp.sawBegin[ch] {
		return core.Unverifiable, core.ReasonColdStart
	}
	st := e.mbpGroupStatus(ch, nil)
	return st, mbpReason(st)
}

// checkMBPSnapshot validates snapshot-group structure and runs the reconstruction
// diff when a group completes.
func (e *Engine) checkMBPSnapshot(f *wire.Frame, ch uint8, seq uint64) {
	e.ensureMBP()

	// An intra-group snapshot-port gap is more precise than the era-wide dirty
	// window: only loss after this group's Begin can have cost this group a message.
	if open := e.mbp.open[ch]; open != nil {
		if open.lastSnapPortSeqSet && seq > open.lastSnapPortSeq+1 && !open.dirty {
			open.dirty = true
			open.cleanCount, open.cleanDupKeys = open.count, open.dupKeys
		}
		open.lastSnapPortSeq, open.lastSnapPortSeqSet = seq, true
	}

	for _, m := range f.Messages {
		switch m.Type {
		case wire.TypeSnapshotBegin:
			if m.Length != 40 {
				continue
			}
			k := mbpInstrKey{ch: ch, instrID: snapshotBeginInstrumentID(m)}
			// A Begin while another group is open **on the same channel** means the
			// publisher interleaved two instruments, which the spec forbids outright:
			// all frames carrying levels for one instrument MUST precede the first
			// frame for another. Gated, because a dropped SnapshotEnd produces exactly
			// this shape from a conformant publisher.
			//
			// A reset discarded the group, and the publisher can stop such a group
			// (option b). Then the open group is not an interleave, and it gets its
			// finding here whatever the new group's instrument: the next group is
			// usually the same instrument's recovery snapshot.
			if prev := e.mbp.open[ch]; prev != nil && prev.resetDiscarded {
				e.unverified("MBP.SNAP.GROUP_STRUCTURE", core.ReasonTransition, core.PortSnapshot, seq, ch, prev.key.instrID,
					fmt.Sprintf("SnapshotBegin for instrument %d before the End of the group for %d, which an InstrumentReset discarded: the publisher can stop that group",
						k.instrID, prev.key.instrID))
			} else if prev != nil && prev.key != k {
				st := e.mbpGroupStatus(ch, prev)
				e.Emit("MBP.SNAP.GROUP_STRUCTURE", st, core.PortSnapshot, seq, ch, k.instrID,
					fmt.Sprintf("SnapshotBegin for instrument %d while a group for %d is still open",
						k.instrID, prev.key.instrID), mbpReason(st))
			}
			e.mbp.sawBegin[ch] = true
			e.snapCycleBegin(ch, k.instrID, snapshotBeginAnchorSeq(m))
			e.mbp.open[ch] = &mbpOpenSnap{
				key:                k,
				snapID:             snapshotBeginSnapshotID(m),
				anchor:             snapshotBeginAnchorSeq(m),
				total:              snapshotBeginTotalOrders(m), // Total Orders reads as Total Levels
				lastK:              snapshotBeginLastInstrumentSeq(m),
				depth:              snapshotBeginDepthBound(m),
				levels:             make(map[mbpLevelKey]uint64),
				lastSnapPortSeq:    seq,
				lastSnapPortSeqSet: true,
			}
			// A group anchored before a reset that the engine already read shows the
			// ladder that the reset discards. The reset can overtake the whole group,
			// its SnapshotBegin included, because the two use different ports, and a
			// shallow book puts the whole group in one datagram (#172). Mark it as the
			// reset arm marks a group open at the reset. A group at or after New
			// Anchor Seq is the recovery.
			if in := e.mbp.instr[k]; in != nil && in.awaitingRecovery &&
				snapshotBeginAnchorSeq(m) < in.recoveryAnchor {
				e.mbp.open[ch].resetDiscarded = true
			}

		case wire.TypeSnapshotLevel:
			if m.Length != 32 {
				continue
			}
			open := e.mbp.open[ch]
			if open == nil {
				st, rsn := e.mbpOrphanStatus(ch)
				e.emitNoInstrument("MBP.SNAP.GROUP_STRUCTURE", st, core.PortSnapshot, seq, ch,
					"SnapshotLevel with no open SnapshotBegin", rsn)
				continue
			}
			if id := snapshotLevelSnapshotID(m); id != open.snapID {
				st := e.mbpGroupStatus(ch, open)
				e.Emit("MBP.SNAP.GROUP_STRUCTURE", st, core.PortSnapshot, seq, ch, open.key.instrID,
					fmt.Sprintf("SnapshotLevel Snapshot ID %d does not match the open group's %d", id, open.snapID),
					mbpReason(st))
				continue
			}
			qty := snapshotLevelQuantity(m)
			// On this port an absent level is represented by absence. A zero
			// quantity here is malformed, not a removal — removals are a mktdata
			// concept.
			//
			// Ungated: loss drops whole datagrams, it does not rewrite a field, so this
			// is a publisher defect however dirty the port is.
			if qty == 0 {
				e.Emit("MBP.SNAP.GROUP_STRUCTURE", core.Violation, core.PortSnapshot, seq, ch, open.key.instrID,
					"SnapshotLevel carries Quantity = 0; an empty level is represented by absence")
			}
			key := mbpLevelKey{side: snapshotLevelSide(m), price: snapshotLevelPrice(m)}
			if _, dup := open.levels[key]; dup {
				open.dupKeys++
			}
			open.levels[key] = qty
			open.count++

		case wire.TypeSnapshotEnd:
			if m.Length != 20 {
				continue
			}
			e.finishMBPSnapshot(m, ch, seq)
		}
	}
}

func (e *Engine) finishMBPSnapshot(m wire.Message, ch uint8, seq uint64) {
	open := e.mbp.open[ch]
	instrID := snapshotEndInstrumentID(m)
	// MBP.SNAP.CYCLE_PERIOD tracks the group of each channel instance itself: the
	// open group above is shared by every publisher of the channel. A group
	// whose End names its own instrument completed a snapshot of that
	// instrument, whatever its contents.
	e.snapCycleEnd(ch, instrID, seq)
	if open == nil {
		st, rsn := e.mbpOrphanStatus(ch)
		e.Emit("MBP.SNAP.GROUP_STRUCTURE", st, core.PortSnapshot, seq, ch, instrID,
			"SnapshotEnd with no open SnapshotBegin", rsn)
		return
	}
	delete(e.mbp.open, ch)

	// A subscriber discards the group unless the End matches the Begin on all
	// three fields AND the level count matches exactly. Each is checked so the
	// report names which one failed.
	//
	// The three field mismatches and an under-count are all shapes a dropped
	// datagram produces from a conformant publisher — a lost SnapshotEnd leaves the
	// *next* group's End to be matched against this Begin — so each is gated.
	//
	// An over-count and a repeated key are Violations unless this group may have
	// **absorbed the next one**. Loss removes messages, but losing this group's End
	// *and* the next group's Begin merges two groups: the next instrument's levels
	// then count against this Begin whenever they carry the same Snapshot ID, which
	// is the ordinary case for a publisher minting the ID per instrument and
	// snapshotting round-robin (every instrument advances once per pass). The gate
	// takes only that shape:
	//
	//   - an intra-group snapshot-port gap (`dirty`), because only loss can merge;
	//   - an End from another instrument with this group's Snapshot ID, because a
	//     merge adds levels only when the next group's levels carry this ID, and
	//     that group's End carries the same ID. An End for this instrument is this
	//     group's own, whatever its Anchor Seq says, and nothing from another group
	//     can come before it;
	//   - each defect absent from the levels that arrived before the gap
	//     (`cleanCount`, `cleanDupKeys`). The next group's levels can only arrive
	//     after it, so a defect those levels already show is the publisher's.
	gated := e.mbpGroupStatus(ch, open)
	mergeShape := open.dirty &&
		instrID != open.key.instrID &&
		snapshotEndSnapshotID(m) == open.snapID
	overStatus, dupStatus := core.Violation, core.Violation
	if mergeShape && open.cleanCount <= open.total {
		overStatus = gated
	}
	if mergeShape && open.cleanDupKeys == 0 {
		dupStatus = gated
	}
	ok := true
	if instrID != open.key.instrID {
		e.Emit("MBP.SNAP.GROUP_STRUCTURE", gated, core.PortSnapshot, seq, ch, instrID,
			fmt.Sprintf("SnapshotEnd instrument %d does not match the group's %d", instrID, open.key.instrID),
			mbpReason(gated))
		ok = false
	}
	if a := snapshotEndAnchorSeq(m); a != open.anchor {
		e.Emit("MBP.SNAP.GROUP_STRUCTURE", gated, core.PortSnapshot, seq, ch, open.key.instrID,
			fmt.Sprintf("SnapshotEnd Anchor Seq %d does not match the group's %d", a, open.anchor),
			mbpReason(gated))
		ok = false
	}
	if id := snapshotEndSnapshotID(m); id != open.snapID {
		e.Emit("MBP.SNAP.GROUP_STRUCTURE", gated, core.PortSnapshot, seq, ch, open.key.instrID,
			fmt.Sprintf("SnapshotEnd Snapshot ID %d does not match the group's %d", id, open.snapID),
			mbpReason(gated))
		ok = false
	}
	if open.count != open.total {
		st := overStatus
		if open.count < open.total {
			st = gated
		}
		e.Emit("MBP.SNAP.GROUP_STRUCTURE", st, core.PortSnapshot, seq, ch, open.key.instrID,
			fmt.Sprintf("group declared Total Levels = %d but carried %d", open.total, open.count),
			mbpReason(st))
		ok = false
	}
	if open.dupKeys > 0 {
		e.Emit("MBP.SNAP.GROUP_STRUCTURE", dupStatus, core.PortSnapshot, seq, ch, open.key.instrID,
			fmt.Sprintf("group repeated %d (Side, Price) key(s); a level is identified by that tuple", open.dupKeys),
			mbpReason(dupStatus))
		ok = false
	}
	if !ok {
		return
	}
	// The group is well-formed: reported, because a rule that only ever speaks up to
	// complain cannot tell an operator how many groups it vetted. One finding per
	// completed group; a group that fails contributes one per field that failed, so
	// the `pass` series is the count of clean groups and not the complement of the
	// violation count.
	e.passed("MBP.SNAP.GROUP_STRUCTURE", core.PortSnapshot, seq, ch, open.key.instrID,
		fmt.Sprintf("group (Snapshot ID %d) well-formed: %d level(s) between Begin and End", open.snapID, open.count))

	// A reset discarded the group, so the group shows the ladder before the reset.
	// The reset restarted the instrument, so the group is not compared and does
	// not become the baseline.
	if open.resetDiscarded {
		e.unverified("MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT", core.ReasonTransition, core.PortSnapshot, seq, ch, open.key.instrID,
			"an InstrumentReset of the instrument discarded this group, so the group shows the ladder before the reset")
		return
	}

	in := e.mbp.get(open.key, e.curCaptureEpoch, e.mbpLossNow(open.key.ch))
	// The recovery completed, so a later group anchored before the reset is not
	// the one the reset overtook.
	if in.awaitingRecovery && open.anchor >= in.recoveryAnchor {
		in.awaitingRecovery = false
	}
	// A group behind the adopted baseline from another address is a new session, not
	// a late group. A group at or past the baseline from another address is either
	// a lease move or a new session whose deltas this engine has not yet classified,
	// so it is not diffed (fromNewAddress) and becomes the baseline.
	fromNewAddress := false
	oldBaseSrc := in.baseSrc
	if in.baseSet && e.mbpNewSession(in.baseSrc, open.lastK >= in.baseK) {
		in.restart()
	} else if in.baseSet && in.baseSrc.IsValid() && e.curSrc != in.baseSrc {
		fromNewAddress = true
	}
	db := open.depth
	in.book.depthBound = &db

	// MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT — the check the rest of this
	// exists to enable.
	//
	// **Compared as of the snapshot's own `Last Instrument Seq`, replayed from the
	// journal.** An earlier revision required `K == lastSeq` and skipped otherwise,
	// so it only compared when the consumer happened to sit exactly at the capture
	// point: 102 of 344 groups on a real capture, and structurally never for the
	// busiest instruments, because the ports drain independently and the deltas
	// after a capture are routinely classified before the group that precedes them.
	// Replaying forward from the last adopted ladder makes a group comparable
	// regardless of that ordering, which is what the spec's subscriber does with
	// its delta buffer.
	//
	// `Last Instrument Seq` is the discriminator, never `Anchor Seq`: the anchor is
	// a channel-wide mktdata number that moves on every other instrument's deltas
	// and on every Heartbeat.
	//
	// **Every branch reports.** A completed group is one opportunity for this rule, and
	// seven of the eight ways it can end are ones the publisher had no part in — so each
	// is reported as unverifiable with the cause named, never as silence. The silence
	// was the defect: 5 of 38 groups compared here and a clean run looked exactly like
	// a run that compared nothing. See engine/denominator.go.
	const oracle = "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT"
	switch {
	case in.gapped:
		// Loss. Never reported as non-conformance.
		e.unverified(oracle, core.ReasonLoss, core.PortSnapshot, seq, ch, open.key.instrID,
			"instrument's delta history has a gap since its last completed group")
	case in.overflow:
		// A journal we bounded, not a stream we mistrust — a distinct cause, because
		// stretching the snapshot cycle is what produces it and that is an operator
		// dial, not publisher behaviour.
		e.unverified(oracle, core.ReasonOverflow, core.PortSnapshot, seq, ch, open.key.instrID,
			fmt.Sprintf("delta journal exceeded its %d-entry bound before this group", maxMBPJournal))
	case fromNewAddress:
		// The baseline came from another address. A replacement publisher whose
		// deltas are still behind this group would be diffed against the old
		// session's ladder and journal; one comparison of a lease move is the price.
		e.unverified(oracle, core.ReasonTransition, core.PortSnapshot, seq, ch, open.key.instrID,
			"group from another source IP address than the adopted baseline: adopted as the baseline, compared from the next group")
	case !in.baseSet:
		// No adopted ladder to replay from yet; this group becomes it.
		e.unverified(oracle, core.ReasonColdStart, core.PortSnapshot, seq, ch, open.key.instrID,
			"first completed group for this instrument: adopted as the baseline, nothing to compare against")
	case open.lastK < in.baseK:
		// Captured before our own baseline: nothing to replay it against.
		e.unverified(oracle, core.ReasonReorder, core.PortSnapshot, seq, ch, open.key.instrID,
			fmt.Sprintf("group's Last Instrument Seq %d precedes the adopted baseline's %d", open.lastK, in.baseK))
	case in.holeOpen && uint64(in.baseK)+1 < in.holeTop:
		// **The journal does not continue from the baseline.** The deltas between
		// the baseline and holeTop are not in the journal (see markHole), and
		// stateAsOf cannot see that. The diff blamed the publisher for those
		// deltas: a baseline from before the first delta seen made this a
		// violation at each capture object boundary
		// (malbeclabs/edge-feed-spec#141). This group becomes the baseline, and
		// the next group compares if this one reaches holeTop - 1.
		e.unverified(oracle, in.holeReason, core.PortSnapshot, seq, ch, open.key.instrID,
			fmt.Sprintf("adopted baseline at Last Instrument Seq %d is before a hole in the delta history that ends below Per-Instrument Seq %d: the journal after the baseline is not complete",
				in.baseK, in.holeTop))
	case !in.lastSeqSet || open.lastK > in.lastSeq:
		// **We have not applied through K yet.** Replaying "as of K" with a journal
		// that stops short of it silently yields the state as of wherever the
		// journal ends, and the diff then blames the publisher for deltas we simply
		// have not classified — the group and the deltas travel on separate ports.
		// Caught exactly this way: a group at K=579 diffed against a ladder missing
		// the delete that delta 579 carried.
		e.unverified(oracle, core.ReasonPending, core.PortSnapshot, seq, ch, open.key.instrID,
			fmt.Sprintf("group's Last Instrument Seq %d not yet applied from the delta port (at %d)",
				open.lastK, in.lastSeq))
	default:
		d := diffMBPLevels(in.stateAsOf(open.lastK), open.levels)
		switch {
		case len(d) > 0 && in.replacedSrc.IsValid():
			// A group from another address replaced the baseline, and no delta has
			// shown which session the tracker and the journal past the baseline belong
			// to. They can be the old session's, so a mismatch is not the publisher's.
			e.unverified(oracle, core.ReasonTransition, core.PortSnapshot, seq, ch, open.key.instrID,
				fmt.Sprintf("at Last Instrument Seq %d the ladder differs in %d level(s), but a group from another source IP address replaced the baseline and the deltas since may be the old session's",
					open.lastK, len(d)))
		case len(d) > 0:
			// The verdict waits for the delta port to reach the Anchor Seq: see
			// mbpHeldMismatch.
			detail := fmt.Sprintf("at Last Instrument Seq %d the delta-reconstructed ladder differs from the snapshot in %d level(s): %s",
				open.lastK, len(d), describeMBPDiff(d))
			if !e.holdMBPMismatch(in, ch, open.key.instrID, open.anchor, seq, detail) {
				// The mktdata series is past the anchor, so no reset can still
				// arrive, and the verdict is final here. **A lost market-data
				// datagram can carry an InstrumentReset.** The reset discards the
				// ladder and does not move the Per-Instrument Seq, so its loss
				// leaves no gap in the instrument's series (#154). A mismatch that
				// can still wait does not check for loss: a reset that arrives
				// late makes it a transition. drainMBPHeld checks for loss when
				// the series reaches the anchor.
				//
				// The reason is final. emit renames loss from the captureDirty
				// flag, which the next datagram spends, so a drop that the
				// recorder admitted before this group would read as the
				// network's.
				if lost, lossReason := e.mbpLossSinceBase(ch, in.baseAnchor, open.anchor, in.baseDropped, in.baseCaptureEpoch); lost {
					e.emitOwnReason(oracle, core.Unverifiable, core.PortSnapshot, seq, ch, open.key.instrID,
						fmt.Sprintf("at Last Instrument Seq %d the ladder differs in %d level(s), but the channel lost a market-data datagram between the baseline's Anchor Seq %d and the group's %d, and a lost InstrumentReset discards the ladder",
							open.lastK, len(d), in.baseAnchor, open.anchor), lossReason)
				} else {
					e.Emit(oracle, core.Violation, core.PortSnapshot, seq, ch, open.key.instrID, detail)
				}
			}
		default:
			// A match settles the wait only when deltas past the baseline were
			// replayed: then the deltas reconstruct this address's ladder. A group at
			// the baseline's own Last Instrument Seq replays no delta and always
			// matches, so it proves nothing about the deltas.
			if open.lastK > in.baseK {
				in.replacedSrc, in.replacedDeltaSrc = netip.Addr{}, netip.Addr{}
			}
			e.passed(oracle, core.PortSnapshot, seq, ch, open.key.instrID,
				fmt.Sprintf("delta-reconstructed ladder matches the snapshot at Last Instrument Seq %d (%d level(s))",
					open.lastK, len(open.levels)))
		}
	}

	// Adopt this group as the new baseline and drop the journal it subsumes.
	// A group behind the old baseline goes back past deltas that were pruned with
	// the old baseline, so the journal has a hole after this one.
	if in.baseSet && open.lastK < in.baseK {
		in.markHole(uint64(in.baseK)+1, core.ReasonReorder)
	}
	in.base = open.levels
	in.baseK = open.lastK
	in.baseSet = true
	in.baseAnchor = open.anchor
	in.baseDropped = e.curMktdataDropped
	in.baseCaptureEpoch = e.curCaptureEpoch
	in.baseSrc = e.curSrc
	if fromNewAddress {
		in.replacedSrc, in.replacedDeltaSrc = oldBaseSrc, in.deltaSrc
	}
	kept := in.journal[:0]
	for _, ent := range in.journal {
		if ent.perSeq > open.lastK {
			kept = append(kept, ent)
		}
	}
	in.journal = kept
	// A baseline at or past holeTop - 1 continues into the journal from holeTop
	// on, so the hole is behind it now.
	if in.holeOpen && uint64(open.lastK)+1 >= in.holeTop {
		in.holeOpen = false
	}
	// Clearing this unconditionally replayed a journal with a hole in it and
	// reported the deltas we discarded as publisher drift (malbeclabs/phoenix#181).
	in.overflow = in.droppedMax > open.lastK
	if !in.overflow {
		in.droppedMax = 0
	}
	// The live ladder is the new baseline plus whatever the journal still holds.
	in.book.levels = in.stateAsOf(^uint32(0))
	in.ready = true
	in.gapped = false
	in.sawSnapshotSinceDelta = true
	if open.lastK > in.lastSeq {
		in.lastSeq = open.lastK
		in.lastSeqSet = true
	}
}

// flushOpenMBPSnaps reports the snapshot groups still in flight at end-of-run.
//
// **Unverifiable, never a Violation — deliberately unlike MBO's
// `flushOpenSnaps`.** A capture that ends mid-group is the ordinary case: the
// observation window closed, which is not something the publisher did, and a
// truncated group is the shape every finite capture ends in. Silence is wrong too
// — a group counted as neither conformant nor not is exactly what an operator
// needs told — so it is reported as unverifiable and the reason names the cause.
func (e *Engine) flushOpenMBPSnaps() {
	if e.mbp == nil {
		return
	}
	for ch, open := range e.mbp.open {
		if open == nil {
			continue
		}
		e.Emit("MBP.SNAP.GROUP_STRUCTURE", core.Unverifiable, core.PortSnapshot, 0, ch, open.key.instrID,
			fmt.Sprintf("SnapshotBegin (Snapshot ID %d) never followed by a SnapshotEnd: %d of %d level(s) seen at end of stream",
				open.snapID, open.count, open.total), core.ReasonTruncated)
	}
	clear(e.mbp.open)
}

// describeMBPDiff renders up to three differing levels, so a report is actionable
// without dumping a whole ladder.
func describeMBPDiff(d []mbpLevelDiff) string {
	const max = 3
	out := ""
	for i, x := range d {
		if i == max {
			out += fmt.Sprintf(" (+%d more)", len(d)-max)
			break
		}
		if i > 0 {
			out += ", "
		}
		out += fmt.Sprintf("side=%d price=%d delta-book=%d snapshot=%d",
			x.key.side, x.key.price, x.fromBook, x.fromSnap)
	}
	return out
}
