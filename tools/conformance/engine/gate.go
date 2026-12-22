package engine

// gate.go — Per-instrument sequence trackers and the verifiability gate.
//
// The verifiability gate answers a single question for each per-instrument
// anomaly: "is this anomaly definitely a publisher fault, or could transport
// loss explain it?"
//
// The gate consults the mktdata port's dirtyWindow flag (set by the channel-seq
// tracker in state.go when a forward gap is declared in the reorder window). When
// the channel was gapless, a per-instrument seq jump must be the publisher's
// fault. When the channel had a gap, the missing frames could have carried the
// missing deltas, so the anomaly is Unverifiable (loss-explained).
//
// State layout:
//
//	Engine.mbos      (source address, channelID) → mboState, one per channel instance
//	instrTrackerKey  (channelID, instrumentID) → instrTracker, inside one mboState
//	instrTracker     { lastInstrSeq *uint32, status }
//
// One mboState per channel instance, never per channel: two publishers that serve
// one channel each mint their own Per-Instrument Seq, Snapshot ID, Anchor Seq and
// Reset Count, and each has its own order flow (market-by-order/spec.md,
// "Redundant Channel Instances"). The instance's gate is its own window too; see
// instanceGapless.
//
// Era-boundary semantics:
//
//	onResetCount()                  — wipe ALL per-instrument trackers of the instance.
//	onManifestBump(ch, survivors)   — drop trackers for removed instruments on
//	                                  channel ch; retain survivors' trackers.
//	onInstrumentReset(ch, instrID)  — reset only that instrument's tracker and
//	                                  mark it as awaiting (first-value check reset).

import (
	"cmp"
	"errors"
	"fmt"
	"hash/maphash"
	"maps"
	"net/netip"
	"slices"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
)

// instrPayloadRing is a small ring buffer mapping per-instrument seq → payload hash,
// used by DELTA.PERINSTR_DUP_DIVERGENT to detect replayed deltas with different payloads.
const instrPayloadRingCap = 16

type instrPayloadRing struct {
	keys [instrPayloadRingCap]uint32 // per-instrument seq
	vals [instrPayloadRingCap]uint64 // payload hash
	pos  int                         // next write position
	size int                         // number of valid entries
}

func (r *instrPayloadRing) record(seq uint32, h uint64) {
	r.keys[r.pos] = seq
	r.vals[r.pos] = h
	r.pos = (r.pos + 1) % instrPayloadRingCap
	if r.size < instrPayloadRingCap {
		r.size++
	}
}

// lookup returns (hash, true) if seq is found in the ring.
func (r *instrPayloadRing) lookup(seq uint32) (uint64, bool) {
	for i := range r.size {
		idx := (r.pos - 1 - i + instrPayloadRingCap) % instrPayloadRingCap
		if r.keys[idx] == seq {
			return r.vals[idx], true
		}
	}
	return 0, false
}

// perDeltaPayloadHash computes a quick hash of the delta message body for dup detection.
var instrHashSeed = maphash.MakeSeed()

func perDeltaPayloadHash(m wire.Message) uint64 {
	var h maphash.Hash
	h.SetSeed(instrHashSeed)
	_, _ = h.Write(m.Body)
	return h.Sum64()
}

// snapTracker holds per-(channel, instrument) snapshot counters state.
type snapTracker struct {
	// lastAnchorSeq is the most recent Anchor Seq observed in a SnapshotBegin for this instrument.
	lastAnchorSeq *uint64
	// lastSnapshotID is the most recent Snapshot ID observed for this instrument on the snapshot port.
	lastSnapshotID *uint32
	// lastSnapPortSeq is the snapshot-port frame seq corresponding to lastSnapshotID.
	lastSnapPortSeq *uint64
	// snapCount is the number of completed snapshot groups (SnapshotEnd received) for
	// this instrument in the current era. Used for SNAP.ROUND_ROBIN_COVERS_MANIFEST (Task 22).
	snapCount int
}

// instrTrackerKey is the composite key for the per-instrument tracker map.
type instrTrackerKey struct {
	channelID    uint8
	instrumentID uint32
}

// sortedTrackerKeys returns the keys of m in (Channel ID, Instrument ID) order.
// A loop that emits several findings from a map must not follow map order: the
// rule report keeps the detail of the first finding of an entry, so map order
// makes one capture give a different report on each run.
func sortedTrackerKeys[V any](m map[instrTrackerKey]V) []instrTrackerKey {
	return slices.SortedFunc(maps.Keys(m), func(a, b instrTrackerKey) int {
		if c := cmp.Compare(a.channelID, b.channelID); c != 0 {
			return c
		}
		return cmp.Compare(a.instrumentID, b.instrumentID)
	})
}

// instrTracker holds per-(channel, instrument) sequencing state.
type instrTracker struct {
	// lastInstrSeq is nil until the first delta is accepted for this instrument.
	lastInstrSeq *uint32
	// seenReset is true if an InstrumentReset for this instrument was observed
	// in-stream (not just inferred from cold start). When true, the first delta
	// after the reset is expected to have seq==1; a non-1 value is a publisher
	// fault (not cold-start ambiguity).
	seenReset bool
	// payloads is a small ring of recent (perInstrSeq → payload hash) entries
	// used for DELTA.PERINSTR_DUP_DIVERGENT detection.
	payloads instrPayloadRing
	// pendingResetAnchor is set when an InstrumentReset was observed; it is the
	// New Anchor Seq from that reset. The next delta for this instrument must
	// have per-instrument seq == recoveryK+1. pendingResetAnchorSet gates use.
	pendingResetAnchor    uint64
	pendingResetAnchorSet bool
	// recoveryK is the Last Instrument Seq from the recovery snapshot that followed
	// the InstrumentReset. Set when we process the matching SnapshotBegin.
	recoveryK    uint32
	recoveryKSet bool
	// bookTrusted is true when the order-id set for this instrument is considered
	// complete and reliable: a complete snapshot group seeded the book
	// (seedBookFromSnapshot), and every delta since then continued the
	// per-instrument series. Only a snapshot sets it. A first delta at
	// Per-Instrument Seq 1 does not: it is the first delta of the era, and the book
	// at the start of an era can hold resting orders that only a snapshot announces
	// (market-by-order/spec.md, Cold Start). A per-instrument gap
	// (DELTA.PERINSTR_DENSITY) clears this flag because missing deltas could have
	// carried OrderAdd messages that would populate the live set.
	// gateConsumer requires bookTrusted=true to elevate referential anomalies to Violation.
	bookTrusted bool
	// bookCorruptedByDup is true if a duplicate/late delta (perSeq <= lastInstrSeq)
	// was applied to the live book after the instrument reached a given seq K.
	// A duplicate mutates the book state without advancing lastInstrSeq, so the
	// delta book may differ from the as-of-K snapshot state even when
	// lastInstrSeq == K. The oracle gates on !bookCorruptedByDup to avoid emitting
	// false-positive mismatches caused by replayed deltas (Task 26).
	// Cleared on InstrumentReset (new book lifecycle).
	bookCorruptedByDup bool
	// awaitingRecovery is true when an InstrumentReset was observed and a matching
	// recovery snapshot group has not yet completed. Cleared when handleSnapEnd
	// confirms the recovery group (Task 22: RESET.SNAPSHOT_FOLLOWS,
	// RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET).
	awaitingRecovery       bool
	awaitingRecoveryAnchor uint64 // New Anchor Seq from the InstrumentReset
	// resetFrameSeq is the mktdata Sequence Number of the datagram that carried the
	// InstrumentReset. A RESET.SNAPSHOT_FOLLOWS verdict decided at end of run or at
	// eviction names it as its evidence.
	resetFrameSeq uint64
	// seeded is true once a snapshot group seeded this book in the current
	// lifecycle (seedBookFromSnapshot). The oracle reads it to tell a book that is
	// still waiting for its first seed (cold_start) from one that lost its trust to
	// a per-instrument gap (untrusted).
	seeded bool
}

// snapOrderRecord is the full order record collected from a SnapshotOrder message.
// It mirrors restingOrder but is collected during snapshot accumulation for the
// oracle (Task 26).
type snapOrderRecord struct {
	side       uint8
	orderFlags uint8
	enterTS    uint64
	price      int64
	qty        uint64
}

// openSnapshot holds accumulator state for an in-progress snapshot group
// (SnapshotBegin seen, SnapshotEnd not yet received).
type openSnapshot struct {
	instrID    uint32
	snapshotID uint32
	anchorSeq  uint64
	total      uint32 // TotalOrders from SnapshotBegin
	received   uint32 // SnapshotOrder messages counted so far
	// lastInstrSeqK is the Last Instrument Seq from SnapshotBegin. The oracle
	// uses this as the per-instrument seq K at which the snapshot was taken.
	lastInstrSeqK uint32
	// orderIDs tracks Order IDs seen in this group for dup detection.
	orderIDs map[uint64]struct{}
	// orders holds the full SnapshotOrder records collected for the oracle (Task 26).
	orders map[uint64]snapOrderRecord
	// orderSeq holds the Order IDs of orders in the sequence the group sent them:
	// the snapshot-port Sequence Number of their datagrams, then their position in
	// the datagram. On a feed that declares queue position, that sequence is the
	// queue position at each side and price (market-by-order/spec.md, Queue
	// Position, rule 1). Only the queue rule reads it, so it is kept only while
	// --expect-queue-position names a pair; when it is nil, a seed inserts the
	// orders in Order ID sequence.
	orderSeq []uint64
	// dirty is true if a snapshot-port seq gap was observed DURING this group
	// (i.e. after this group's SnapshotBegin). Pre-group gaps do not set dirty.
	// Set it with taint, which also records cleanCount.
	dirty bool
	// cleanCount is received at the moment the group became dirty. Orders of a
	// group that loss merged into this one arrive only after that moment, so an
	// over-count already present in cleanCount is the publisher's.
	cleanCount uint32
	// captureEpoch is the arrival-time capture-loss epoch this group opened at.
	// A drop admitted after it is loss inside this group's window — and one that
	// cost the group its SnapshotEnd leaves no snapshot-port gap for dirty to
	// see, because the group simply never closes. See Engine.captureLossSince.
	captureEpoch uint64
	// structuralViolation is true if any structural violation was detected during
	// this group (ORDER_SNAPSHOT_ID_MATCH, SNAPSHOT_ORDER_NO_DUP_ORDER_ID,
	// EMPTY_BOOK_WELL_FORMED, etc.). The oracle gates on this flag to avoid
	// diffing a malformed snapshot against the delta book (false positive risk).
	structuralViolation bool
	// lastSnapPortSeq is the snapshot-port frame seq of the most-recent frame
	// processed for this group. Used to detect intra-group gaps.
	// lastSnapPortSeqSet says it holds a frame's seq. Sequence Number 0 is a
	// real frame, the start of the snapshot series, so a zero value cannot
	// mean "none" (mbpOpenGroup keeps the same flag).
	lastSnapPortSeq    uint64
	lastSnapPortSeqSet bool
	// resetDiscarded is true when an InstrumentReset of the group's instrument
	// arrived while the group was open, with a New Anchor Seq after the group's
	// Anchor Seq. Subscriber step 1 discards the group, but the publisher can
	// complete it (option a) or stop it (option b). The engine keeps the group
	// open and grades its structure. The group does not seed the book, does not
	// count as a snapshot of the instrument, and the oracle does not compare it.
	resetDiscarded bool
}

// taint marks the group dirty. At the first taint it records the order count
// so far as cleanCount.
func (o *openSnapshot) taint() {
	if !o.dirty {
		o.dirty = true
		o.cleanCount = o.received
	}
}

// oracleSuspect records an unconfirmed mismatch for one instrument.
// When the same mismatch signature reproduces across OracleConfirmCycles clean
// snapshot groups, it is promoted to a Violation.
type oracleSuspect struct {
	signature string // sorted canonical diff string; empty means "no suspect"
	count     int    // number of consecutive cycles with this exact signature
}

// mboState holds all per-instrument tracker state of one channel instance.
// selectMBO creates it on the instance's first MBO datagram.
type mboState struct {
	trackers map[instrTrackerKey]*instrTracker
	// snapTrackers holds per-(channel, instrument) snapshot counters.
	snapTrackers map[instrTrackerKey]*snapTracker
	// pastJoinGroup is true once the subscriber is past the snapshot group it can
	// have joined inside: this state saw a SnapshotBegin or a SnapshotEnd, a
	// snapshot datagram with Sequence Number 0 (the start of the series,
	// market-by-order/spec.md, Frame Header), or an orphan of a second Snapshot ID.
	// Before that, a SnapshotOrder or SnapshotEnd with no open group is the tail of
	// a group whose SnapshotBegin went out before the subscriber listened: its cold
	// start, not a publisher fault. That is one group, with one Snapshot ID, and its
	// SnapshotEnd closes it, so an orphan after it is graded. A Reset Count change
	// does not clear it: the subscriber is past its join, and a new era starts with a
	// SnapshotBegin.
	pastJoinGroup bool
	// joinSnapID is the Snapshot ID of the first orphan before pastJoinGroup, the
	// group the subscriber joined inside, when joinSnapIDSet.
	joinSnapID    uint32
	joinSnapIDSet bool
	// oldEra is true on the state of an old era's stragglers (mboStraggler). The
	// Reset Count change discarded that era's open groups, so an orphan here is
	// the tail of one of them: Unverifiable, reason transition, not a join.
	oldEra bool
	// openSnaps holds at most one in-progress snapshot group per channel instance.
	// Keyed by channelID, which is the instance's own; nil value means no open group.
	openSnaps map[uint8]*openSnapshot
	// lastBatchID tracks the most recent BatchBoundary Batch ID for (channel).
	// Key is channelID; value is last seen Batch ID and whether it was set.
	lastBatchID    map[uint8]uint32
	lastBatchIDSet map[uint8]bool
	// highestMktdataSeq is the highest mktdata-port datagram Sequence the instance
	// sent. Used for SNAP.ANCHOR_IS_MKTDATA_SEQ: an Anchor Seq is a value of the
	// mktdata series of the instance that sent the snapshot.
	highestMktdataSeq    uint64
	highestMktdataSeqSet bool
	// firstMktdataSeq is the first mktdata-port datagram Sequence the instance sent
	// that this subscriber classified in the current era. A snapshot whose Anchor Seq
	// is older than firstMktdataSeq-1 was taken before this subscriber saw the
	// instance's mktdata, so deltas after the anchor can be ones it never saw.
	firstMktdataSeq    uint64
	firstMktdataSeqSet bool
	// book holds the per-instrument live order-id set (Task 20).
	book *bookState
	// maxSnapCycle is the highest snapCount observed across all instruments in the
	// current era. A "cycle" elapses when any instrument's snapCount increases.
	// Used for SNAP.ROUND_ROBIN_COVERS_MANIFEST (Task 22).
	maxSnapCycle int
	// oracleSuspects holds per-(channel, instrument) oracle suspect state (Task 26).
	oracleSuspects map[instrTrackerKey]*oracleSuspect
	// mktTaints is the taint count of the instance's mktdata port when this state
	// last read it (syncMktdataGaps).
	mktTaints uint64
	// reseedFrom is the lowest Anchor Seq a snapshot group must have to seed a
	// book after the last mktdata gap (seedPlan). A group anchored below it shows
	// the book from before a datagram that may have carried an InstrumentReset.
	//
	// When a mktdata datagram reveals the gap, it is the last Sequence Number the
	// gap can have removed: the one before that datagram, or the datagram's own
	// when transport truncated it. When the snapshot path finds the taint first, it
	// is the lowest Sequence Number the gap can have removed, one above the highest
	// classified; a group anchored above that is stopped by the next mktdata
	// datagram, whose gap check raises the bound before the group can close.
	reseedFrom uint64
	// fallbackSet is the definition set this state reads from another instance: the
	// set it read when selectMBO created it, then the set that
	// refdataState.notifyMBO last passed to it. Only a state whose address has no
	// refdata instance of its own reads one; see notifyMBO.
	fallbackSet map[uint32]struct{}
	// wipedEraOrderID and wipedEraPos name the era that onResetCountForEra last
	// wiped the state for: the era order of the instance and the ordinal of the era
	// in it. wipedEraSet is false until the first wipe. See Engine.mboStraggler.
	wipedEraOrderID uint64
	wipedEraPos     uint64
	wipedEraSet     bool
	// straggler is the state that the stragglers of one earlier era share
	// (Engine.selectMBOForDatagram), and stragglerPos the ordinal of that era. One
	// state for the whole era, so an old-era snapshot group that arrives in three
	// datagrams is graded as one group. closeStraggler decides its open verdicts
	// and discards it: at a wipe for a new era, for a straggler of another era, and
	// at end of run.
	straggler    *mboState
	stragglerPos uint64
	// resetEra/resetEraSet track the Reset Count era that onResetCountForEra last
	// wiped state for, so a reset of the instance observed on ANY of its ports wipes
	// exactly once even though all three ports advance their era independently (F4).
	resetEra    uint8
	resetEraSet bool
}

// onResetCountForEra wipes all per-instrument MBO state for a new Reset Count
// era, idempotently: the FIRST port to observe the era advance performs the wipe;
// subsequent ports advancing into the same era are no-ops. This keeps the three
// independent ports consistent across a channel-wide reset (F4) — without it, a
// snapshot-port era advance would run new-era snapshots against stale old-era
// trackers and falsely fire monotonic/K/oracle checks.
// Returns true if it actually wiped (i.e. this is the first port to observe the
// new era); false if a prior port already wiped for this era.
func (s *mboState) onResetCountForEra(newEra uint8) bool {
	if s.resetEraSet && s.resetEra == newEra {
		return false
	}
	s.resetEra = newEra
	s.resetEraSet = true
	s.onResetCount()
	return true
}

func newMBOState() *mboState {
	return &mboState{
		trackers:       make(map[instrTrackerKey]*instrTracker),
		snapTrackers:   make(map[instrTrackerKey]*snapTracker),
		openSnaps:      make(map[uint8]*openSnapshot),
		lastBatchID:    make(map[uint8]uint32),
		lastBatchIDSet: make(map[uint8]bool),
		book:           newBookState(),
		oracleSuspects: make(map[instrTrackerKey]*oracleSuspect),
	}
}

// tracker returns (lazily creating) the instrTracker for (ch, instrID).
func (s *mboState) tracker(ch uint8, instrID uint32) *instrTracker {
	key := instrTrackerKey{ch, instrID}
	t, ok := s.trackers[key]
	if !ok {
		t = &instrTracker{}
		s.trackers[key] = t
	}
	return t
}

// snapTrack returns (lazily creating) the snapTracker for (ch, instrID).
func (s *mboState) snapTrack(ch uint8, instrID uint32) *snapTracker {
	key := instrTrackerKey{ch, instrID}
	st, ok := s.snapTrackers[key]
	if !ok {
		st = &snapTracker{}
		s.snapTrackers[key] = st
	}
	return st
}

// onResetCount wipes ALL per-instrument trackers. Called when a new era
// (Reset Count change) is observed on the mktdata port.
func (s *mboState) onResetCount() {
	clear(s.trackers)
	clear(s.snapTrackers)
	clear(s.openSnaps)
	clear(s.lastBatchID)
	clear(s.lastBatchIDSet)
	s.highestMktdataSeq = 0
	s.highestMktdataSeqSet = false
	s.firstMktdataSeqSet = false
	s.reseedFrom = 0
	s.maxSnapCycle = 0
	s.book.onResetCount()
	clear(s.oracleSuspects)
	// fallbackSet stays: it is the set of another instance, and this instance's
	// reset does not change it.
}

// onManifestBump retains trackers for surviving instruments and drops trackers
// for instruments removed from the manifest. ch is the refdata channel whose
// manifest seq bumped; survivingInstrIDs is the new def set for that channel.
// Only trackers whose key.channelID == ch are eligible for pruning: instruments
// on other channels are not affected by this channel's manifest change.
func (s *mboState) onManifestBump(ch uint8, survivingInstrIDs map[uint32]struct{}) {
	for key := range s.trackers {
		if key.channelID != ch {
			continue // different channel — not affected by this manifest bump
		}
		if _, ok := survivingInstrIDs[key.instrumentID]; !ok {
			delete(s.trackers, key)
		}
	}
	for key := range s.snapTrackers {
		if key.channelID != ch {
			continue
		}
		if _, ok := survivingInstrIDs[key.instrumentID]; !ok {
			delete(s.snapTrackers, key)
		}
	}
	// Prune oracle suspects for instruments removed from this channel's manifest.
	// A stale suspect from a previous lifecycle must not contribute to confirmation
	// in a subsequent lifecycle (instrument re-added with a new book state).
	for key := range s.oracleSuspects {
		if key.channelID != ch {
			continue
		}
		if _, ok := survivingInstrIDs[key.instrumentID]; !ok {
			delete(s.oracleSuspects, key)
		}
	}
	// Discard the open snapshot group of this channel only when its instrument left
	// the set: its partial state then describes an instrument that no longer exists.
	// A group whose instrument stays is still the publisher's book of it. The first
	// freeze of a set comes here too, and it usually comes while the subscriber's
	// first group is in flight; discarding that group read each of its remaining
	// SnapshotOrders as a SNAP.BEGIN_ORDER_END_GROUPING violation.
	if open := s.openSnaps[ch]; open != nil {
		if _, ok := survivingInstrIDs[open.instrID]; !ok {
			delete(s.openSnaps, ch)
		}
	}
	s.book.onManifestBump(ch, survivingInstrIDs)
}

// onInstrumentReset resets the tracker for one instrument, marking it as
// awaiting a fresh seq=1 start. Called when an InstrumentReset (0x14) message
// is processed on the mktdata stream.
func (s *mboState) onInstrumentReset(ch uint8, instrID uint32, newAnchorSeq, frameSeq uint64) {
	key := instrTrackerKey{ch, instrID}
	// Replace with a fresh tracker that records the reset was observed in-stream,
	// preserving the new anchor seq for RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR.
	// awaitingRecovery=true gates RESET.SNAPSHOT_FOLLOWS and
	// RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET (Task 22).
	s.trackers[key] = &instrTracker{
		seenReset:              true,
		pendingResetAnchor:     newAnchorSeq,
		pendingResetAnchorSet:  true,
		awaitingRecovery:       true,
		awaitingRecoveryAnchor: newAnchorSeq,
		resetFrameSeq:          frameSeq,
	}
	// Clear oracle suspect state: the instrument's book is being reset, so any
	// prior mismatch suspect is stale and must not carry over to the new lifecycle.
	// A stale count could confirm a divergence across book lifecycles (false positive).
	delete(s.oracleSuspects, key)
	// The open snapshot group of the channel stays open. The reset uses the
	// mktdata port and the group uses the snapshot port, so the engine can read
	// the reset before the rest of a group that the publisher sent first
	// (malbeclabs/hyperliquid#745). Step 1 discards a group of this instrument
	// only, and the publisher can complete that group.
	if open := s.openSnaps[ch]; open != nil && open.instrID == instrID {
		switch {
		case open.anchorSeq < newAnchorSeq:
			open.resetDiscarded = true
		case open.anchorSeq == newAnchorSeq:
			// The group is the recovery snapshot, and its SnapshotBegin arrived
			// before the reset. Record its K, as snapTrack does for a recovery
			// SnapshotBegin that arrives after the reset.
			t := s.trackers[key]
			t.recoveryK, t.recoveryKSet = open.lastInstrSeqK, true
			t.pendingResetAnchorSet = false
		}
	}
	// Clear the book for this instrument: its orders were all invalidated by the reset.
	s.book.onInstrumentReset(ch, instrID)
}

// --- Engine integration ---

// gateDetectorSnap returns true when the channel's snapshot frame-seq series was
// contiguous (no forward gaps), on every instance of the channel. The
// market-by-price snapshot rules gate on it; see Engine.dirtyOn for why any
// instance of the channel gates them.
func (e *Engine) gateDetectorSnap(ch uint8) bool {
	return !e.dirtyOn(core.PortSnapshot, ch)
}

// instanceGapless returns true when the Sequence Number series of the channel
// instance in front of the engine (Engine.curSrc, port, ch) was contiguous in the
// current era. The flag it reads (dirtyWindow) is set when a forward gap is
// declared and cleared on era advance. When it returns false, an anomaly in the
// instance's state is reported as Unverifiable rather than Violation, because the
// missing datagrams could have carried what explains it.
//
// It is the gate of the market-by-order rules. Their state is keyed on the instance,
// so only the instance's own loss can explain an anomaly in it: a datagram that
// another publisher of the channel lost cannot remove an OrderAdd from this
// publisher's book. Gating on the channel would let one lossy publisher turn every
// other publisher's findings into Unverifiable for the rest of its era.
//
// A transport finding taints every instance on its port (taintPortWide), so a
// datagram whose Channel ID is not readable still reaches this gate.
func (e *Engine) instanceGapless(port core.Port, ch uint8) bool {
	pt, ok := e.ports[instanceKey{src: e.curSrc, port: port, ch: ch}]
	return !ok || !pt.dirtyWindow
}

// snapPortBound returns true when the channel instance in front of the engine
// (Engine.curSrc, ch) has sent at least one snapshot-port datagram. Rules that
// depend on the instance's snapshot state must downgrade to NA when this returns
// false, because a Violation or even Unverifiable would be a false positive. Two
// causes have that result:
//
//   - The capture: the snapshot port is not part of it, or the subscriber has not
//     seen it yet (cold start).
//   - The deployment: a publisher that sends its snapshots from another source
//     address than its mktdata is two instances here, because the market-by-order
//     state is keyed on (source IP address, Channel ID). The snapshots of the
//     mktdata instance arrive in the other instance, so this one cannot see them.
func (e *Engine) snapPortBound(ch uint8) bool {
	_, ok := e.ports[instanceKey{src: e.curSrc, port: core.PortSnapshot, ch: ch}]
	return ok
}

// gateConsumer returns true when the referential-integrity checks (REF.*) may be
// treated as Violations (rather than Unverifiable). TRADE.EXEC_GROUPING has a gate
// of its own, in checkMBO, which reads the instance gap.
//
// A referential anomaly is only definitely a publisher fault when ALL of the
// following hold:
//  1. The instrument's refdata is ready() and the instrument is known to the channel
//     (so we know the instrument exists and have its metadata).
//  2. The per-instrument history for (ch, instrID) is trusted: a complete snapshot
//     seeded the book, and every delta since then continued the series
//     (bookTrusted=true). A prior gap could have carried a missing OrderAdd.
//  3. The incoming perInstrSeq == lastInstrSeq+1 (no gap immediately before this msg).
//
// If any condition is false, the anomaly is Unverifiable, never Violation.
//
// A gap in the instance's mktdata series is not a condition of its own. It makes
// every book of the instance untrusted (syncMktdataGaps), which condition 2
// reads, until the instrument's next snapshot group seeds the book again. An
// earlier version required instanceGapless, which stays false for the rest of the
// era after one gap: one lost datagram stopped these rules on every instrument
// for days (malbeclabs/edge-feed-spec#131).
//
// When the gate is closed, the second result is the core.Reason* that names the
// condition that closed it. A rule that reports a denominator gives this reason
// with its Unverifiable.
func (e *Engine) gateConsumer(ch uint8, instrID uint32, perInstrSeq uint32) (bool, string) {
	// Condition 1: refdata ready and instrument known.
	if e.refdata == nil {
		return false, core.ReasonColdStart
	}
	_, ok := e.refdata.defInfoFor(ch, instrID)
	if !ok {
		return false, core.ReasonColdStart
	}
	// Conditions 2 + 3: per-instrument history is trusted and gapless to this message.
	t := e.mbo.tracker(ch, instrID)
	if t.lastInstrSeq == nil {
		// No prior delta seen for this instrument — cannot verify.
		return false, core.ReasonColdStart
	}
	if !t.bookTrusted {
		// History has a prior gap (or cold-started mid-stream): book may be incomplete.
		if t.seeded {
			return false, core.ReasonUntrusted
		}
		return false, core.ReasonColdStart
	}
	// Condition 3: there is no per-instrument seq gap: a missing delta could have
	// added the order.
	switch last := *t.lastInstrSeq; {
	case perInstrSeq == last+1:
		return true, ""
	case perInstrSeq > last+1:
		return false, core.ReasonLoss
	default:
		// A duplicate or a late delta (perInstrSeq <= last).
		return false, core.ReasonReorder
	}
}

// syncMktdataGaps makes every book of the instance in front of the engine
// untrusted when its mktdata series had a gap since the state last read it. A
// lost datagram can carry an InstrumentReset, and Per-Instrument Seq continues
// across one (market-by-order/spec.md, Per-Instrument Delta Sequence: it restarts
// only on a Reset Count change), so the instrument's next delta does not show the
// loss. The next snapshot group of each instrument seeds its book again
// (seedBookFromSnapshot), so the order rules and the oracle stop for at most one
// snapshot cycle after a gap, not for the rest of the era.
//
// lostTo is the last mktdata Sequence Number the gap can have removed. A group
// anchored below it must not seed (reseedFrom): spec option (a) for an
// InstrumentReset during a snapshot lets the publisher finish the group in
// flight, and that group shows the book from before the reset.
func (e *Engine) syncMktdataGaps(ch uint8, lostTo uint64) {
	pt, ok := e.ports[instanceKey{src: e.curSrc, port: core.PortMktData, ch: ch}]
	if !ok || pt.taints == e.mbo.mktTaints {
		return
	}
	e.mbo.mktTaints = pt.taints
	e.mbo.reseedFrom = max(e.mbo.reseedFrom, lostTo)
	for _, t := range e.mbo.trackers {
		t.bookTrusted = false
	}
}

// selectMBO points e.mbo at the state of the channel instance in front of the
// engine, (Engine.curSrc, ch), and returns it. It creates the state on the
// instance's first MBO datagram.
func (e *Engine) selectMBO(ch uint8) *mboState {
	if e.mbos == nil {
		e.mbos = make(map[refdataKey]*mboState)
	}
	k := refdataKey{src: e.curSrc, ch: ch}
	s, ok := e.mbos[k]
	if !ok {
		s = newMBOState()
		// A state at an address with no refdata instance of its own reads another
		// instance's set (refdataState.forChannel). The set it reads now is its
		// baseline, so that a later freeze of an equal set is not a change to it.
		if rs := e.refdata; rs != nil && !rs.hasInstance(k) {
			if cs := rs.forChannel(ch); cs != nil && cs.setSnapshotSet {
				s.fallbackSet = cs.setSnapshot
			}
		}
		e.mbos[k] = s
	}
	e.mbo = s
	return s
}

// mboStraggler reports whether the datagram that classify is handling belongs to
// an era before the one that the instance's state was wiped for. One port of the
// instance wipes the state when it sees a new Reset Count (onResetCountForEra).
// The other ports then still classify the old-era datagrams in their reorder
// buffers before they advance. Those datagrams must not act on the state of the
// new era: an old delta would leave its Per-Instrument Seq in a new-era tracker,
// and an old SnapshotBegin would leave a group open in the new era.
//
// The era order of the instance (eraOrder) numbers its eras in arrival order, so
// an earlier ordinal of the same order is an earlier era. A tracker that was
// evicted and came back has a new order, and its datagrams are not stragglers.
func (e *Engine) mboStraggler(s *mboState) bool {
	return s.wipedEraSet && e.curEraOrderID == s.wipedEraOrderID && e.curEraPos < s.wipedEraPos
}

// selectMBOForDatagram is selectMBO for the datagram that classify is handling.
// A straggler (mboStraggler) is graded against the straggler state of its era,
// which starts empty when the first straggler of that era arrives. Its rules still
// report an outcome, the datagrams of one old-era group find each other, and the
// instance's state is not changed. The history before the wipe is gone, so a
// straggler delta is graded as at cold start.
func (e *Engine) selectMBOForDatagram(ch uint8) *mboState {
	s := e.selectMBO(ch)
	if e.mboStraggler(s) {
		if s.straggler == nil || s.stragglerPos != e.curEraPos {
			e.closeStraggler(s)
			s.straggler, s.stragglerPos = newMBOState(), e.curEraPos
			s.straggler.oldEra = true
		}
		e.mbo = s.straggler
	}
	return e.mbo
}

// closeStraggler decides the open verdicts of the instance's straggler state and
// discards it. A Reset Count change ends every group and every recovery that its
// era had in flight, so a group that an old era left open, or an InstrumentReset
// whose recovery snapshot it never sent, is not a publisher fault: each is
// Unverifiable, reason transition. The caller has the instance's address in curSrc.
func (e *Engine) closeStraggler(s *mboState) {
	st := s.straggler
	if st == nil {
		return
	}
	prev := e.mbo
	e.mbo = st
	// The verdicts are about an era that the instance's ports have left, so their
	// Sequence Numbers are not in the era that a tracker holds now. They name the
	// publisher and carry no evidence.
	e.withoutEvidence(func() {
		for _, ch := range slices.Sorted(maps.Keys(st.openSnaps)) {
			if open := st.openSnaps[ch]; open != nil {
				e.unverified("SNAP.BEGIN_ORDER_END_GROUPING", core.ReasonTransition, core.PortSnapshot, open.lastSnapPortSeq, ch, open.instrID,
					fmt.Sprintf("instrument %d: snapshot id %d was open in an era that a Reset Count change ended",
						open.instrID, open.snapshotID))
			}
		}
		for _, key := range sortedTrackerKeys(st.trackers) {
			if dt := st.trackers[key]; dt.awaitingRecovery {
				e.unverified("RESET.SNAPSHOT_FOLLOWS", core.ReasonTransition, core.PortMktData, dt.resetFrameSeq, key.channelID, key.instrumentID,
					fmt.Sprintf("instrument %d: a Reset Count change ended the era before a recovery snapshot for its InstrumentReset (anchor seq %d)",
						key.instrumentID, dt.awaitingRecoveryAnchor))
			}
		}
	})
	e.mbo = prev
	s.straggler = nil
}

// eachMBOInstance calls fn once for each market-by-order channel instance, in
// (Channel ID, source address) order, with that instance in front of the engine:
// curSrc is its address and e.mbo is its state. The end-of-run checks use it,
// because no datagram is in front of them. It clears both before it returns.
func (e *Engine) eachMBOInstance(fn func(k refdataKey, s *mboState)) {
	keys := slices.SortedFunc(maps.Keys(e.mbos), compareRefdataKeys)
	for _, k := range keys {
		e.curSrc, e.mbo = k.src, e.mbos[k]
		fn(k, e.mbo)
	}
	e.curSrc, e.mbo = netip.Addr{}, nil
}

// checkMBO is the per-feed MBO validator, invoked from Engine.classify for
// mktdata frames when cfg.Feed == FeedMBO. It processes all delta messages in
// the frame, updating per-instrument trackers and emitting:
//
//   - DELTA.PERINSTR_DENSITY: per-instrument seq must be contiguous (+1). A jump
//     (>+1) is Violation on a gapless channel, Unverifiable on a gapped one.
//
//   - DELTA.PERINSTR_FIRST_VALUE: the first delta for an instrument in an era
//     must have seq==1. On cold start (no prior reset observed) this is
//     Unverifiable, never Violation.
//
//   - DELTA.PERINSTR_NO_SNAPSHOT_RESET: per-instrument seq must not restart at a
//     low value without a Reset Count change. Snapshot emission does NOT reset
//     the per-instrument counter.
//
//   - DELTA.PERINSTR_DUP_DIVERGENT: a replayed per-instrument seq whose payload
//     differs from what was seen at that seq is a publisher fault.
//
//   - DELTA.PERINSTR_WRAP_BEFORE_RESET: u32 per-instrument seq must not wrap
//     (0xFFFFFFFF → low) without a Reset Count bump.
//
//   - FRAME.MKTDATA_SEQ_START: on a Reset Count change the mktdata-port seq
//     must restart at 0.
//
//   - BATCH.ID_MONOTONIC: BatchBoundary Batch ID must be monotonically increasing.
//
//   - RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR: after an InstrumentReset, the
//     first post-reset delta must carry per-instrument seq == recoveryK+1.
//
// InstrumentReset (0x14) messages call onInstrumentReset to wipe the tracker.
//
// corrupt is true when transport truncated or corrupted the datagram: then the
// datagram's own messages can be the ones lost.
func (e *Engine) checkMBO(f *wire.Frame, ch uint8, corrupt bool) {
	e.selectMBOForDatagram(ch)
	// The datagrams a gap before this one removed are below its Sequence Number. A
	// truncated datagram lost its own tail, which can be an InstrumentReset.
	lostTo := f.Header.Sequence - min(f.Header.Sequence, 1)
	if corrupt {
		lostTo = f.Header.Sequence
	}
	e.syncMktdataGaps(ch, lostTo)
	frameSeq := f.Header.Sequence

	// Track the first and the highest mktdata-port datagram Sequence of the era, for
	// SNAP.ANCHOR_IS_MKTDATA_SEQ and seedPlan. Only a datagram of the instance's
	// current Reset Count moves them. Another port can wipe the state for a new era
	// first (onResetCountForEra); the mktdata port then still drains datagrams of the
	// old era, and their Sequence Numbers belong to the old series.
	if !e.mbo.resetEraSet || f.Header.ResetCount == e.mbo.resetEra {
		if !e.mbo.highestMktdataSeqSet || frameSeq > e.mbo.highestMktdataSeq {
			e.mbo.highestMktdataSeq = frameSeq
			e.mbo.highestMktdataSeqSet = true
		}
		if !e.mbo.firstMktdataSeqSet {
			e.mbo.firstMktdataSeq = frameSeq
			e.mbo.firstMktdataSeqSet = true
		}
	}

	for _, m := range f.Messages {
		switch m.Type {
		case wire.TypeOrderAdd, wire.TypeOrderCancel, wire.TypeOrderExecute, wire.TypeOrderReduce:
			// Skip tracker mutation when the message length is non-canonical:
			// MSG.LENGTH_PER_TYPE already fired, and body reads would return
			// zero/garbage, corrupting tracker state. At schema 1 an OrderReduce
			// has no canonical length (expectedMsgLen is 0): it is an unknown type
			// there, and it is skipped.
			if m.Length != expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type) {
				continue
			}
			instrID := deltaInstrumentID(m)
			perSeq := deltaPerInstrumentSeq(m)
			// Evaluate gateConsumer BEFORE applyDeltaSeq advances lastInstrSeq.
			// gateConsumer requires perSeq == lastInstrSeq+1 (no gap) to return true;
			// once applyDeltaSeq runs, lastInstrSeq == perSeq so we'd lose that info.
			gated, why := e.gateConsumer(ch, instrID, perSeq)
			e.applyDeltaSeq(ch, instrID, perSeq, frameSeq, m)
			bk := e.mbo.book.book(ch, instrID)
			lo, found := bk.live[deltaOrderID(m)]
			// Referential-integrity checks (Task 20).
			e.checkMBORef(ch, instrID, gated, why, frameSeq, m)
			// Log the delta, and the order it found in the book, so that a snapshot
			// group can seed or audit the book after the book moved past the
			// group's Last Instrument Seq. Without a snapshot port no group reads
			// the log.
			if !e.cfg.NoSnapshotPort {
				bk.log.record(perSeq, m, found, lo)
			}

		case wire.TypeTrade:
			if m.Length != expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type) {
				continue
			}
			instrID := tradeInstrumentID(m)
			// Trade body has no per-instrument seq (Body[8:16] = SourceTimestamp).
			// Gate on mktdata channel gapless + refdata ready + bookTrusted.
			gatedTrade := false
			if e.instanceGapless(core.PortMktData, ch) && e.refdata != nil {
				if _, ok := e.refdata.defInfoFor(ch, instrID); ok {
					t := e.mbo.tracker(ch, instrID)
					gatedTrade = t.bookTrusted
				}
			}
			e.checkTradeExecGrouping(ch, instrID, gatedTrade, frameSeq, m)

		case wire.TypeInstrReset:
			// Same length guard: only act on a well-formed InstrumentReset.
			if m.Length != expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type) {
				continue
			}
			instrID := instrResetInstrumentID(m)
			newAnchor := instrResetNewAnchorSeq(m)
			e.mbo.onInstrumentReset(ch, instrID, newAnchor, frameSeq)
			// The recovery snapshot is out of cycle: SNAP.CYCLE_PERIOD does not
			// count it as a periodic one.
			e.snapCycleReset(ch, instrID, newAnchor, f.Header.SendTS)

		case wire.TypeBatchBoundary:
			if m.Length != expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type) {
				continue
			}
			e.checkBatchIDMonotonic(ch, frameSeq, m)
			e.checkBatchAtomicityConsistency(ch, frameSeq)
		}
	}
}

// checkBatchIDMonotonic implements BATCH.ID_MONOTONIC: BatchBoundary Batch ID
// must be non-decreasing within an era (forward skips are allowed; strictly
// decreasing is the violation). Gated on mktdata seq contiguity.
func (e *Engine) checkBatchIDMonotonic(ch uint8, frameSeq uint64, m wire.Message) {
	batchID := batchBoundaryBatchID(m)
	if e.mbo.lastBatchIDSet[ch] {
		last := e.mbo.lastBatchID[ch]
		if batchID < last {
			st := core.Violation
			if !e.instanceGapless(core.PortMktData, ch) {
				st = core.Unverifiable
			}
			e.Emit("BATCH.ID_MONOTONIC", st, core.PortMktData, frameSeq, ch, 0,
				fmt.Sprintf("batch id decreased: %d → %d", last, batchID))
		}
	}
	e.mbo.lastBatchID[ch] = batchID
	e.mbo.lastBatchIDSet[ch] = true
}

// checkBatchAtomicityConsistency implements BATCH.ATOMICITY_CONSISTENCY: at a
// BatchBoundary (0x13) the reconstructed book must be internally consistent.
// Specifically, no live resting order may have remaining == 0. An execute
// without the full-fill flag that leaves an order at zero does not remove it
// (see the lifecycle in book.go); the publisher removes it with an OrderCancel.
// An order still at zero at the boundary is one whose batch ended before its
// removal.
// The check reads the orders each book recorded as left at zero remaining
// (zeroed), not every live order: with seeded books a channel holds tens of
// thousands of live orders, and a walk of all of them at each BatchBoundary was
// half of the validator's CPU time. An orphan that stays is recorded again, so
// it is reported at each BatchBoundary.
//
// BATCH.ATOMICITY_CONSISTENCY is evaluated only at BatchBoundary, not at every
// intermediate delta, to keep the check precise and false-positive-free.
//
// Gated on mktdata channel contiguity: on a loss-tainted window the book may be
// incomplete (missing OrderAdd deltas), so the anomaly is Unverifiable.
func (e *Engine) checkBatchAtomicityConsistency(ch uint8, frameSeq uint64) {
	if e.mbo == nil || e.mbo.book == nil {
		return
	}
	// This runs at every BatchBoundary, so it walks the books in their own order
	// and sorts only the orphans, which are almost always none.
	type orphan struct {
		instrID uint32
		orderID uint64
	}
	var orphans []orphan
	for key, bk := range e.mbo.book.books {
		if key.channelID != ch || len(bk.zeroed) == 0 {
			continue
		}
		kept := bk.zeroed[:0]
		for _, orderID := range bk.zeroed {
			if lo, live := bk.live[orderID]; live && lo.remaining == 0 && !slices.Contains(kept, orderID) {
				kept = append(kept, orderID)
				orphans = append(orphans, orphan{key.instrumentID, orderID})
			}
		}
		bk.zeroed = kept
	}
	if len(orphans) == 0 {
		return
	}
	slices.SortFunc(orphans, func(a, b orphan) int {
		if c := cmp.Compare(a.instrID, b.instrID); c != 0 {
			return c
		}
		return cmp.Compare(a.orderID, b.orderID)
	})
	// An orphan is the publisher's only when the book is the publisher's book: the
	// instance lost no datagram, a snapshot seeded the book and every delta since
	// continued its series, and no duplicate delta changed it. A duplicate execute
	// can take an order to zero in this book while the publisher's order still has
	// quantity, and a lost delta can leave out the cancel.
	gapless := e.instanceGapless(core.PortMktData, ch)
	for _, o := range orphans {
		const rule = "BATCH.ATOMICITY_CONSISTENCY"
		detail := fmt.Sprintf("instrument %d: live order %d has remaining=0 at BatchBoundary (orphan)",
			o.instrID, o.orderID)
		t := e.mbo.trackers[instrTrackerKey{ch, o.instrID}]
		switch {
		case !gapless:
			e.unverified(rule, core.ReasonLoss, core.PortMktData, frameSeq, ch, o.instrID, detail)
		case t == nil || !t.bookTrusted:
			reason := core.ReasonColdStart
			if t != nil && t.seeded {
				reason = core.ReasonUntrusted
			}
			e.unverified(rule, reason, core.PortMktData, frameSeq, ch, o.instrID, detail)
		case t.bookCorruptedByDup:
			e.unverified(rule, core.ReasonReorder, core.PortMktData, frameSeq, ch, o.instrID, detail)
		default:
			e.Emit(rule, core.Violation, core.PortMktData, frameSeq, ch, o.instrID, detail)
		}
	}
}

// applyDeltaSeq updates the per-instrument tracker for (ch, instrID) with the
// incoming perSeq value, emitting DENSITY, FIRST_VALUE, NO_SNAPSHOT_RESET,
// DUP_DIVERGENT, WRAP_BEFORE_RESET and RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR
// findings as appropriate. frameSeq is the mktdata frame's Sequence Number.
func (e *Engine) applyDeltaSeq(ch uint8, instrID uint32, perSeq uint32, frameSeq uint64, m wire.Message) {
	t := e.mbo.tracker(ch, instrID)
	gapless := e.instanceGapless(core.PortMktData, ch)
	h := perDeltaPayloadHash(m)

	// Task 22: RESET.SNAPSHOT_FOLLOWS — premature delta resumption.
	// If the instrument had an InstrumentReset and no recovery snapshot has
	// completed yet, a new delta is premature. Gate on BOTH mktdata and snapshot
	// port gaplessness.
	// F5: if the instance's snapshot port has never been seen (unbound), the
	// recovery snapshot simply has not arrived yet — downgrade to NA to avoid a
	// false positive on a subscriber that captures mktdata before the snapshot port.
	if t.awaitingRecovery {
		var st core.Status
		if !e.snapPortBound(ch) {
			st = core.NA
		} else {
			gaplessSnap := e.instanceGapless(core.PortSnapshot, ch)
			st = core.Violation
			if !gapless || !gaplessSnap {
				st = core.Unverifiable
			}
		}
		e.Emit("RESET.SNAPSHOT_FOLLOWS", st, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: delta (per-instr seq %d) arrived before recovery snapshot completed after InstrumentReset",
				instrID, perSeq))
		// Clear awaitingRecovery so we don't emit once per delta.
		t.awaitingRecovery = false
	}

	if t.lastInstrSeq == nil {
		// ---- First delta for this instrument in this era ----

		// RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR: if a recovery snapshot
		// has set recoveryK, the first post-reset delta must be recoveryK+1.
		// This takes precedence over FIRST_VALUE: after a reset, the recovery
		// snapshot defines the expected continuation point, not seq=1.
		if t.recoveryKSet {
			if perSeq != t.recoveryK+1 {
				st, reason := core.Violation, ""
				if !gapless {
					st, reason = core.Unverifiable, core.ReasonLoss
				}
				e.Emit("RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR", st, core.PortMktData, frameSeq, ch, instrID,
					fmt.Sprintf("instrument %d: first post-reset delta seq is %d (expected recoveryK+1=%d)",
						instrID, perSeq, t.recoveryK+1), reason)
			} else {
				// The one opportunity this rule gets per recovery, and it took it. Silence
				// here made a stream with no reset at all and a stream whose every recovery
				// resumed correctly report the same nothing (engine/denominator.go).
				e.passed("RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR", core.PortMktData, frameSeq, ch, instrID,
					fmt.Sprintf("instrument %d: first post-reset delta resumes at recoveryK+1=%d as required",
						instrID, perSeq))
			}
			// When perSeq == recoveryK+1 the recovery sequence is correct and seq
			// continuity is established. The recovery snapshot seeded the book at
			// recoveryK (seedBookFromSnapshot), so any other first value means the
			// seeded book is missing deltas.
			if perSeq != t.recoveryK+1 {
				t.bookTrusted = false
			}
			// Clear seenReset now that the first post-recovery delta has been consumed,
			// so future unauthorized restarts to 1 are not suppressed by this flag.
			t.seenReset = false
		} else {
			// DELTA.PERINSTR_FIRST_VALUE: seq must be 1 on a known-clean start.
			// Cold start = never saw a reset in-stream.
			// If we never saw a reset, we cannot assert what seq=1 should be.
			if perSeq != 1 {
				if !t.seenReset {
					// Cold start: joined mid-stream; cannot distinguish publisher
					// fault from normal mid-stream join. → Unverifiable.
					// bookTrusted remains false: we don't know the complete history.
					e.Emit("DELTA.PERINSTR_FIRST_VALUE", core.Unverifiable, core.PortMktData, frameSeq, ch, instrID,
						fmt.Sprintf("instrument %d: first observed per-instrument seq is %d (cold start, expected 1)",
							instrID, perSeq), core.ReasonColdStart)
				} else {
					// We observed the reset in-stream (InstrumentReset message seen);
					// the next delta after a reset must be seq==1. Publisher fault.
					st := core.Violation
					if !gapless {
						st = core.Unverifiable
					}
					e.Emit("DELTA.PERINSTR_FIRST_VALUE", st, core.PortMktData, frameSeq, ch, instrID,
						fmt.Sprintf("instrument %d: first per-instrument seq after reset is %d (expected 1)",
							instrID, perSeq))
				}
				// History is incomplete. A book that a snapshot seeded at K = 0 is
				// missing the deltas before this one.
				t.bookTrusted = false
			}
			// perSeq == 1 is a proper start, but it does not make the book trusted:
			// the book at the start of the era can hold resting orders, and only a
			// snapshot announces them (bookTrusted).
			// Clear seenReset after the first post-reset delta so that future
			// unauthorized restarts to 1 are not suppressed by stale seenReset.
			t.seenReset = false
		}

		// Record the first observed seq regardless (so we can track density forward).
		cp := perSeq
		t.lastInstrSeq = &cp
		t.payloads.record(perSeq, h)
		return
	}

	// ---- Subsequent delta ----
	last := *t.lastInstrSeq

	switch {
	case perSeq == last+1:
		// Exactly the expected next seq — normal.
		// DELTA.PERINSTR_WRAP_BEFORE_RESET: check if last was 0xFFFFFFFF (wrap).
		if last == 0xFFFFFFFF {
			st := core.Violation
			if !gapless {
				st = core.Unverifiable
			}
			e.Emit("DELTA.PERINSTR_WRAP_BEFORE_RESET", st, core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: per-instrument seq wrapped 0xFFFFFFFF→%d without Reset Count bump",
					instrID, perSeq))
		}
		// bookTrusted remains as-is for contiguous seqs.

	case perSeq > last+1:
		// Per-instrument seq jumped forward: publisher skipped some deltas (or
		// transport dropped a frame carrying an intermediate delta).
		// Missing deltas may have carried OrderAdd messages → mark book untrusted.
		t.bookTrusted = false

		// DELTA.PERINSTR_NO_SNAPSHOT_RESET: a drop to a low value (new < last
		// without a reset count change) is handled in the default arm. But a
		// forward jump alone is not a snapshot-reset issue.

		st, reason := core.Violation, ""
		if !gapless {
			// A mktdata channel gap could account for the missing delta(s). The cause
			// is named rather than left empty because it is the label an operator
			// reads off `unverifiable_total{reason}` — and because Emit re-owns it as
			// `capture_loss` when the capture admits the datagram never reached the
			// file, which is the distinction that keeps a replay from charging its own
			// recorder's drops to the publisher.
			st, reason = core.Unverifiable, core.ReasonLoss
		}
		e.Emit("DELTA.PERINSTR_DENSITY", st, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: per-instrument seq jumped %d→%d (expected %d)",
				instrID, last, perSeq, last+1), reason)

	default:
		// perSeq <= last: duplicate or late arrival.

		// DELTA.PERINSTR_NO_SNAPSHOT_RESET: per-instrument seq must NOT restart
		// (drop to a low value) without a Reset Count change. A snapshot being
		// emitted does not permit a restart. We detect a suspicious drop: the new
		// seq is significantly lower than last and not just a single-frame dup.
		// We consider perSeq == 1 (or perSeq <= last) without a prior seenReset
		// and without a pending reset anchor as a NO_SNAPSHOT_RESET violation.
		if perSeq == 1 && last > 1 && !t.seenReset && !t.pendingResetAnchorSet {
			st := core.Violation
			if !gapless {
				st = core.Unverifiable
			}
			e.Emit("DELTA.PERINSTR_NO_SNAPSHOT_RESET", st, core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: per-instrument seq restarted at 1 (last=%d) without Reset Count change",
					instrID, last))
		}

		// DELTA.PERINSTR_DUP_DIVERGENT: a replayed per-instrument seq with a
		// different payload is a publisher fault.
		if prev, ok := t.payloads.lookup(perSeq); ok && prev != h {
			st := core.Violation
			if !gapless {
				st = core.Unverifiable
			}
			e.Emit("DELTA.PERINSTR_DUP_DIVERGENT", st, core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: per-instrument seq %d repeated with different payload",
					instrID, perSeq))
		}

		// Mark the book as corrupted by a duplicate/late delta. checkMBORef will
		// still mutate the live book (so REF.* checks operate on the post-mutation
		// state), but lastInstrSeq stays at `last`. The oracle must not diff a
		// book that has been mutated by replayed deltas against the snapshot: the
		// book state at lastInstrSeq==K is no longer equal to the as-of-K state.
		t.bookCorruptedByDup = true
	}

	// Record payload hash for future dup checks.
	t.payloads.record(perSeq, h)

	// Advance the tracker (forward motion only; don't regress on dup/late).
	if perSeq > last {
		cp := perSeq
		t.lastInstrSeq = &cp
	}
}

// checkMBOSnapshot is the snapshot-port MBO validator, invoked from Engine.classify
// for PortSnapshot frames when cfg.Feed == FeedMBO. It processes SnapshotBegin,
// SnapshotOrder, and SnapshotEnd messages, emitting:
//
// Counter-state rules (Begin only):
//   - SNAP.ANCHOR_IS_MKTDATA_SEQ
//   - SNAP.ANCHOR_MONOTONIC_PER_INSTRUMENT
//   - SNAP.SNAPSHOT_ID_MONOTONIC
//   - SNAP.LAST_INSTRUMENT_SEQ_CONSISTENT_WITH_DELTAS
//
// Snapshot-group rules (Begin→Order→End accumulator):
//   - SNAP.BEGIN_ORDER_END_GROUPING
//   - SNAP.TOTAL_ORDERS_COUNT_MATCH
//   - SNAP.END_FIELDS_MATCH_BEGIN
//   - SNAP.ORDER_SNAPSHOT_ID_MATCH
//   - SNAP.SNAPSHOT_ORDER_NO_DUP_ORDER_ID
//   - SNAP.EMPTY_BOOK_WELL_FORMED
//   - SNAP.ORDER_PRICE_BOUND
func (e *Engine) checkMBOSnapshot(f *wire.Frame, ch uint8, snapPortSeq uint64) {
	e.selectMBOForDatagram(ch)
	// No mktdata datagram after the gap is classified yet, so the lowest Sequence
	// Number the gap can have removed is the one above the highest classified. The
	// next mktdata datagram's gap check raises the bound to the last one
	// (reseedFrom).
	from := uint64(0)
	if e.mbo.highestMktdataSeqSet {
		from = e.mbo.highestMktdataSeq + 1
	}
	e.syncMktdataGaps(ch, from)

	// Sequence Number 0 is the start of the snapshot series: no group began before
	// it, so the subscriber did not join inside one.
	if snapPortSeq == 0 {
		e.mbo.pastJoinGroup = true
	}

	// Detect intra-group snapshot-port seq gaps by comparing snapPortSeq with
	// the group's lastSnapPortSeq. This is more precise than the era-wide
	// dirtyWindow: only gaps that occur DURING the group's lifetime (after its
	// SnapshotBegin) set the dirty flag.
	if open := e.mbo.openSnaps[ch]; open != nil && open.lastSnapPortSeqSet {
		if snapPortSeq > open.lastSnapPortSeq+1 {
			// Forward gap within the group.
			open.taint()
		}
		open.lastSnapPortSeq = snapPortSeq
	}

	for _, m := range f.Messages {
		switch m.Type {
		case wire.TypeSnapshotBegin:
			if m.Length != expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type) {
				continue
			}
			e.handleSnapBegin(m, ch, snapPortSeq)

		case wire.TypeSnapshotOrder:
			if m.Length != expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type) {
				continue
			}
			e.handleSnapOrder(m, ch, snapPortSeq)

		case wire.TypeSnapshotEnd:
			if m.Length != expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type) {
				continue
			}
			e.handleSnapEnd(m, ch, snapPortSeq)
		}
	}
}

// handleSnapBegin processes a SnapshotBegin (0x20) message:
//   - emits the counter-state Begin rules (ANCHOR_IS_MKTDATA_SEQ etc.)
//   - opens (or forcibly replaces) the open snapshot group for the channel.
func (e *Engine) handleSnapBegin(m wire.Message, ch uint8, snapPortSeq uint64) {
	e.mbo.pastJoinGroup = true
	instrID := snapshotBeginInstrumentID(m)
	anchorSeq := snapshotBeginAnchorSeq(m)
	snapID := snapshotBeginSnapshotID(m)
	lastInstrSeq := snapshotBeginLastInstrumentSeq(m)
	totalOrders := snapshotBeginTotalOrders(m)

	gapless := e.instanceGapless(core.PortSnapshot, ch)
	gaplessMkt := e.instanceGapless(core.PortMktData, ch)

	// SNAP.ANCHOR_IS_MKTDATA_SEQ: anchor must be drawn from the mktdata
	// series (≤ the highest mktdata seq observed), never exceed it.
	if e.mbo.highestMktdataSeqSet && anchorSeq > e.mbo.highestMktdataSeq {
		st := core.Violation
		reason := ""
		// Downgrade to Unverifiable when the mktdata view isn't yet as-of-anchor:
		// either a mktdata gap, OR the mktdata reorder buffer still holds frames
		// that could carry seq==anchor (cross-port reorder, F3). Only a Violation
		// when the mktdata stream is gapless AND fully classified past the anchor.
		if !gaplessMkt || e.mktdataPending(ch) {
			st = core.Unverifiable
			reason = core.ReasonReorder
		}
		e.Emit("SNAP.ANCHOR_IS_MKTDATA_SEQ", st, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: SnapshotBegin anchor seq %d > highest mktdata seq %d",
				instrID, anchorSeq, e.mbo.highestMktdataSeq), reason)
	}

	e.snapTrack(ch, instrID, anchorSeq, snapID, lastInstrSeq, snapPortSeq, gapless)

	// SNAP.BEGIN_ORDER_END_GROUPING: if a snapshot group is already open for this
	// channel (no End was seen), emit a grouping violation before opening the new one.
	// Gate: prev.dirty is true if a snapshot-port seq gap was observed during the
	// previous group's lifetime (set by the pre-frame gap check in checkMBOSnapshot).
	if prev := e.mbo.openSnaps[ch]; prev != nil {
		if prev.resetDiscarded {
			e.unverified("SNAP.BEGIN_ORDER_END_GROUPING", core.ReasonTransition, core.PortSnapshot, snapPortSeq, ch, prev.instrID,
				resetDiscardedNoEnd(prev, fmt.Sprintf("before SnapshotBegin (snapshot id %d)", snapID)))
		} else {
			st, reason := core.Violation, ""
			switch {
			case prev.dirty:
				st = core.Unverifiable
			case prev.instrID == instrID && e.mbo.highestMktdataSeqSet && anchorSeq > e.mbo.highestMktdataSeq &&
				(!gaplessMkt || e.mktdataPending(ch)):
				// A new group of the same instrument, anchored past the mktdata
				// series read so far, can be the recovery snapshot of a reset that
				// the engine has not read yet. That reset discards the open group,
				// and the publisher can stop it (option b). The gate is the one
				// SNAP.ANCHOR_IS_MKTDATA_SEQ uses.
				st, reason = core.Unverifiable, core.ReasonReorder
			}
			e.Emit("SNAP.BEGIN_ORDER_END_GROUPING", st, core.PortSnapshot, snapPortSeq, ch, prev.instrID,
				fmt.Sprintf("instrument %d: new SnapshotBegin (snapshot id %d) while previous group (snapshot id %d) still open",
					instrID, snapID, prev.snapshotID), reason)
		}
	}

	// Open a new group. The dirty flag tracks intra-group snapshot-port gaps
	// (from this Begin's frame onward). Pre-group era gaps do not taint this
	// group. lastSnapPortSeq is seeded with snapPortSeq so subsequent frames
	// can detect forward gaps within the group.
	open := &openSnapshot{
		instrID:            instrID,
		snapshotID:         snapID,
		anchorSeq:          anchorSeq,
		total:              totalOrders,
		received:           0,
		lastInstrSeqK:      lastInstrSeq,
		orderIDs:           make(map[uint64]struct{}),
		orders:             make(map[uint64]snapOrderRecord),
		dirty:              false,
		captureEpoch:       e.curCaptureEpoch,
		lastSnapPortSeq:    snapPortSeq,
		lastSnapPortSeqSet: true,
	}
	// A group anchored before a reset that the engine already read shows the book
	// that the reset discards. The reset can overtake the whole group, its
	// SnapshotBegin included, because the two use different ports. A shallow book
	// puts the whole group in one datagram. Mark the group as onInstrumentReset
	// marks a group that is open when the reset arrives. The instrument still
	// waits for its recovery, so a publisher that sends none, or one with a wrong
	// anchor below New Anchor Seq, fails RESET.SNAPSHOT_FOLLOWS.
	if dt := e.mbo.trackers[instrTrackerKey{ch, instrID}]; dt != nil &&
		dt.awaitingRecovery && anchorSeq < dt.awaitingRecoveryAnchor {
		open.resetDiscarded = true
	}
	e.mbo.openSnaps[ch] = open
}

// handleSnapOrder processes a SnapshotOrder (0x21) message against the open group.
func (e *Engine) handleSnapOrder(m wire.Message, ch uint8, snapPortSeq uint64) {
	snapID := snapshotOrderSnapshotID(m)
	orderID := snapshotOrderOrderID(m)
	price := snapshotOrderPrice(m)
	side := snapshotOrderSide(m)
	flags := snapshotOrderFlags(m)
	enterTS := snapshotOrderEnterTimestamp(m)
	qty := snapshotOrderQuantity(m)

	open := e.mbo.openSnaps[ch]

	// SNAP.BEGIN_ORDER_END_GROUPING: order arrived without a preceding Begin.
	if open == nil {
		if reason, why, ok := e.orphanAllowance(snapID); ok {
			detail := fmt.Sprintf("SnapshotOrder (snapshot id %d) %s", snapID, why)
			e.unverified("SNAP.BEGIN_ORDER_END_GROUPING", reason, core.PortSnapshot, snapPortSeq, ch, 0, detail)
			e.unverified("SNAP.ORDER_PRICE_BOUND", reason, core.PortSnapshot, snapPortSeq, ch, 0, detail)
			return
		}
		st := core.Violation
		if !e.instanceGapless(core.PortSnapshot, ch) {
			st = core.Unverifiable
		}
		e.Emit("SNAP.BEGIN_ORDER_END_GROUPING", st, core.PortSnapshot, snapPortSeq, ch, 0,
			fmt.Sprintf("SnapshotOrder (snapshot id %d) received without a preceding SnapshotBegin", snapID))
		// The order names no instrument, and only the SnapshotBegin does, so there is
		// no Price Bound to check it against. The grouping finding names the defect.
		e.unverified("SNAP.ORDER_PRICE_BOUND", core.ReasonSuperseded, core.PortSnapshot, snapPortSeq, ch, 0,
			fmt.Sprintf("SnapshotOrder (snapshot id %d) has no SnapshotBegin, so its instrument and Price Bound are unknown", snapID))
		return
	}

	// SNAP.ORDER_SNAPSHOT_ID_MATCH: SnapshotOrder's snapshot ID must match the
	// open group's snapshot ID.
	//
	// The spec tells a subscriber to discard such an order, so the group does not
	// take it: it does not count toward Total Orders, and it does not enter the
	// group's order IDs or the order set that the oracle and the book seed read.
	// Market-by-price skips a foreign SnapshotLevel the same way. Loss produces
	// this order from a conformant publisher: when the End of this group and the
	// Begin of the next are lost, the orders of the next group arrive while this
	// one is open.
	if snapID != open.snapshotID {
		st := core.Violation
		if open.dirty {
			st = core.Unverifiable
		}
		// Mark group structurally invalid so the oracle won't diff against it.
		open.structuralViolation = true
		e.Emit("SNAP.ORDER_SNAPSHOT_ID_MATCH", st, core.PortSnapshot, snapPortSeq, ch, open.instrID,
			fmt.Sprintf("instrument %d: SnapshotOrder snapshot id %d != open group snapshot id %d",
				open.instrID, snapID, open.snapshotID))
		// The order is one SNAP.ORDER_PRICE_BOUND opportunity. Its instrument is
		// not known, so no Price Bound applies to it. The ID finding names it.
		e.unverified("SNAP.ORDER_PRICE_BOUND", core.ReasonSuperseded, core.PortSnapshot, snapPortSeq, ch, 0,
			fmt.Sprintf("SnapshotOrder (snapshot id %d) is not of the open group (snapshot id %d), so its instrument and Price Bound are unknown",
				snapID, open.snapshotID))
		return
	}

	// SNAP.EMPTY_BOOK_WELL_FORMED: a TotalOrders==0 group must not have any orders.
	if open.total == 0 {
		st := core.Violation
		if open.dirty {
			st = core.Unverifiable
		}
		// Mark group structurally invalid so the oracle won't diff against it.
		open.structuralViolation = true
		e.Emit("SNAP.EMPTY_BOOK_WELL_FORMED", st, core.PortSnapshot, snapPortSeq, ch, open.instrID,
			fmt.Sprintf("instrument %d: SnapshotOrder received but SnapshotBegin declared TotalOrders=0",
				open.instrID))
	}

	// SNAP.SNAPSHOT_ORDER_NO_DUP_ORDER_ID: order IDs within a group must be unique.
	if _, dup := open.orderIDs[orderID]; dup {
		st := core.Violation
		if open.dirty {
			st = core.Unverifiable
		}
		// Mark group structurally invalid so the oracle won't diff against it.
		open.structuralViolation = true
		e.Emit("SNAP.SNAPSHOT_ORDER_NO_DUP_ORDER_ID", st, core.PortSnapshot, snapPortSeq, ch, open.instrID,
			fmt.Sprintf("instrument %d: duplicate order id %d in snapshot group (snapshot id %d)",
				open.instrID, orderID, open.snapshotID))
	}

	open.orderIDs[orderID] = struct{}{}
	// Collect full order record for the oracle (Task 26). Only store once per
	// order ID (first occurrence wins; dup detection fires separately above).
	if _, already := open.orders[orderID]; !already {
		open.orders[orderID] = snapOrderRecord{
			side:       side,
			orderFlags: flags,
			enterTS:    enterTS,
			price:      price,
			qty:        qty,
		}
		if e.cfg.ExpectQueuePosition.Any() {
			open.orderSeq = append(open.orderSeq, orderID)
		}
	}
	open.received++

	// SNAP.ORDER_PRICE_BOUND: gated on refdata ready(); price must not be negative
	// when priceBound is 1 (Bounded[0,1]) or 2 (Non-negative). Every SnapshotOrder is
	// one opportunity and is accounted for either way (engine/denominator.go).
	e.checkSnapOrderPriceBound(ch, open.instrID, snapPortSeq, price)
}

// checkSnapOrderPriceBound is SNAP.ORDER_PRICE_BOUND for one SnapshotOrder.
func (e *Engine) checkSnapOrderPriceBound(ch uint8, instrID uint32, snapPortSeq uint64, price int64) {
	const rule = "SNAP.ORDER_PRICE_BOUND"
	if e.refdata == nil {
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, snapPortSeq, ch, instrID,
			"no reference data received yet, so no Price Bound to check against")
		return
	}
	di, ok := e.refdata.defInfoFor(ch, instrID)
	if !ok {
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: reference data not ready or instrument unknown for channel %d", instrID, ch))
		return
	}
	if di.priceBound != 1 && di.priceBound != 2 {
		e.inapplicable(rule, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d declares Price Bound=%d, which constrains nothing", instrID, di.priceBound))
		return
	}
	if price < 0 {
		e.Emit(rule, core.Violation, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: SnapshotOrder price %d < 0 violates Price Bound=%d",
				instrID, price, di.priceBound))
		return
	}
	e.passed(rule, core.PortSnapshot, snapPortSeq, ch, instrID,
		fmt.Sprintf("instrument %d: SnapshotOrder price %d within Price Bound=%d", instrID, price, di.priceBound))
}

// handleSnapEnd processes a SnapshotEnd (0x22) message, closing the open group
// and emitting count-match / fields-match findings.
func (e *Engine) handleSnapEnd(m wire.Message, ch uint8, snapPortSeq uint64) {
	endInstrID := snapshotEndInstrumentID(m)
	endAnchorSeq := snapshotEndAnchorSeq(m)
	endSnapID := snapshotEndSnapshotID(m)

	open := e.mbo.openSnaps[ch]

	// SNAP.BEGIN_ORDER_END_GROUPING: End arrived without a preceding Begin.
	if open == nil {
		if reason, why, ok := e.orphanAllowance(endSnapID); ok {
			e.unverified("SNAP.BEGIN_ORDER_END_GROUPING", reason, core.PortSnapshot, snapPortSeq, ch, endInstrID,
				fmt.Sprintf("instrument %d: SnapshotEnd (snapshot id %d) %s", endInstrID, endSnapID, why))
			// This End closes the group the subscriber joined inside.
			e.mbo.pastJoinGroup = true
			return
		}
		st := core.Violation
		if !e.instanceGapless(core.PortSnapshot, ch) {
			st = core.Unverifiable
		}
		e.Emit("SNAP.BEGIN_ORDER_END_GROUPING", st, core.PortSnapshot, snapPortSeq, ch, endInstrID,
			fmt.Sprintf("instrument %d: SnapshotEnd (snapshot id %d) received without a preceding SnapshotBegin",
				endInstrID, endSnapID))
		return
	}

	// SNAP.END_FIELDS_MATCH_BEGIN: End's InstrumentID, AnchorSeq, SnapshotID must
	// all match the open Begin's fields.
	if endInstrID != open.instrID || endAnchorSeq != open.anchorSeq || endSnapID != open.snapshotID {
		st := core.Violation
		if open.dirty {
			st = core.Unverifiable
		}
		// Mark group structurally invalid so the oracle won't diff against it.
		open.structuralViolation = true
		e.Emit("SNAP.END_FIELDS_MATCH_BEGIN", st, core.PortSnapshot, snapPortSeq, ch, open.instrID,
			fmt.Sprintf("instrument %d: SnapshotEnd fields (instr=%d anchor=%d snapID=%d) do not match Begin (instr=%d anchor=%d snapID=%d)",
				open.instrID, endInstrID, endAnchorSeq, endSnapID,
				open.instrID, open.anchorSeq, open.snapshotID))
	}

	// SNAP.TOTAL_ORDERS_COUNT_MATCH: received order count must equal TotalOrders.
	if open.received != open.total {
		if open.received > open.total {
			// Over-count. Loss removes messages from one group, but losing the End
			// of this group and the Begin of the next merges two groups. An order
			// of the next group with another Snapshot ID is not counted (see
			// handleSnapOrder). An order with this group's Snapshot ID is counted,
			// and a publisher that mints the ID per instrument can give the next
			// group the same ID. The over-count is loss, as in market-by-price
			// (finishMBPSnapshot), only in that shape:
			//
			//   - an intra-group gap (`dirty`), because only loss can merge;
			//   - an End from another instrument with this group's Snapshot ID,
			//     because that is the End of a merged group;
			//   - no over-count before the gap (`cleanCount`), because the orders
			//     of the next group can only arrive after it.
			//
			// In all other cases the over-count is a Violation.
			st, reason := core.Violation, ""
			if open.dirty && endInstrID != open.instrID && endSnapID == open.snapshotID &&
				open.cleanCount <= open.total {
				st, reason = core.Unverifiable, core.ReasonLoss
			}
			// Mark group structurally invalid so the oracle won't diff against it.
			open.structuralViolation = true
			e.Emit("SNAP.TOTAL_ORDERS_COUNT_MATCH", st, core.PortSnapshot, snapPortSeq, ch, open.instrID,
				fmt.Sprintf("instrument %d: received %d SnapshotOrders but TotalOrders=%d (over-count)",
					open.instrID, open.received, open.total), reason)
		} else {
			// Under-count: Unverifiable if the snapshot port had a gap OR transport
			// corruption during this era (loss/truncation could have dropped the
			// missing SnapshotOrder frames); else Violation. `open.dirty` catches an
			// intra-group snapshot-seq gap; `e.snapPortDirty(ch)` catches transport
			// corruption anywhere in this channel's snapshot series this era (a
			// truncated frame cannot reliably taint the group directly).
			// Either way, mark group structurally invalid for the oracle.
			st := core.Violation
			reason := ""
			if open.dirty || e.snapPortDirty(ch) {
				st = core.Unverifiable
				reason = core.ReasonLoss
			}
			open.structuralViolation = true
			e.Emit("SNAP.TOTAL_ORDERS_COUNT_MATCH", st, core.PortSnapshot, snapPortSeq, ch, open.instrID,
				fmt.Sprintf("instrument %d: received %d SnapshotOrders but TotalOrders=%d (under-count)",
					open.instrID, open.received, open.total), reason)
		}
	}

	// A reset discarded the group, so it shows a book that the reset discarded.
	// The oracle reports it as unverifiable. The group does not seed the book, is
	// not the recovery snapshot, and does not count as a snapshot of the
	// instrument.
	if open.resetDiscarded {
		e.runOracleForGroup(ch, open, snapPortSeq)
		delete(e.mbo.openSnaps, ch)
		return
	}

	// SNAP.CYCLE_PERIOD: a group whose End names its own instrument completed a
	// snapshot of that instrument, whatever its contents.
	if endInstrID == open.instrID {
		e.snapCycleComplete(ch, open.instrID, open.anchorSeq, snapPortSeq)
	}

	// Task 22: cross-port reset-recovery check.
	// A completed snapshot group satisfies (or fails) the recovery requirement for
	// an instrument that had an InstrumentReset with no matching recovery yet.
	e.onSnapGroupComplete(ch, open.instrID, open.anchorSeq, open.dirty, snapPortSeq)

	// Task 26: snapshot-vs-delta reconstruction oracle.
	// Run AFTER onSnapGroupComplete (which may clear awaitingRecovery) so that
	// the oracle sees correct tracker state. Pass the full snapshot record.
	oracle := e.runOracleForGroup(ch, open, snapPortSeq)

	// The queue position oracle compares the same book on the same gates, so it
	// reads the book oracle's outcome. Before the seed, which replaces the ranks.
	e.checkQueuePosition(ch, open, snapPortSeq, oracle)

	// Seed an untrusted book from the group. After the oracle, so that the oracle
	// never compares a book with the snapshot it was seeded from.
	e.seedBookFromSnapshot(ch, open)

	// A later group of the instrument has a Last Instrument Seq of at least this
	// one, so it needs no logged delta at or below it. A structurally invalid group
	// does not trim: its K can be wrong, and a K far ahead would empty the log that
	// the next valid group needs.
	if !open.structuralViolation {
		e.mbo.book.book(ch, open.instrID).log.trimThrough(open.lastInstrSeqK)
	}

	// Close the group.
	delete(e.mbo.openSnaps, ch)
}

// orphanAllowance decides whether a SnapshotOrder or SnapshotEnd with no open
// group, of Snapshot ID snapID, is a fault of the channel instance. It is not, and
// ok is true with the reason and the reason's words, in two cases:
//
//   - The state is an old era's (oldEra): the Reset Count change discarded the
//     group's SnapshotBegin. Reason transition.
//   - The subscriber can be inside the group it joined (pastJoinGroup false), and
//     the orphan has that group's Snapshot ID, the first one an orphan had. Reason
//     cold_start. An orphan of another Snapshot ID is of a later group, so the
//     subscriber is past the join.
func (e *Engine) orphanAllowance(snapID uint32) (reason, why string, ok bool) {
	s := e.mbo
	if s.oldEra {
		return core.ReasonTransition, "of an era that a Reset Count change ended, which discarded its SnapshotBegin", true
	}
	if s.pastJoinGroup {
		return "", "", false
	}
	if s.joinSnapIDSet && snapID != s.joinSnapID {
		s.pastJoinGroup = true
		return "", "", false
	}
	s.joinSnapID, s.joinSnapIDSet = snapID, true
	return core.ReasonColdStart, "before the first SnapshotBegin seen from this channel instance: the subscriber joined inside the group", true
}

// seedBookFromSnapshot builds the book of an instrument from a complete snapshot
// group and makes it trusted, as market-by-order/spec.md, Cold Start steps 5 and
// 6, prescribes. This is the only way a book becomes trusted.
//
// It acts only on a book that is not trusted. A trusted book is compared with the
// snapshot by the oracle instead, and replacing it would hide what the oracle
// reports.
//
// The group must be complete and clean: no structural violation (which includes a
// Total Orders mismatch), no snapshot-port gap during the group, and no capture
// loss since it opened. Otherwise the snapshot book can be missing orders.
//
// The book is as of the group's Last Instrument Seq K. The engine applies deltas
// as they arrive, and the book's delta log (deltaLog) keeps the deltas after K,
// so it seeds where the delta history lines up with K:
//
//   - The tracker is at K. Every delta up to K was applied, and none after it.
//   - The tracker is past K, and the delta log holds every delta from K+1 to the
//     tracker. The book is the snapshot book with those deltas applied, as
//     market-by-order/spec.md, Cold Start steps 5 and 6, prescribes. On a busy
//     instrument this is the usual case: the deltas after K arrive while the
//     group is on the snapshot port.
//   - The tracker has no delta, and K is 0. No delta of the era came before the
//     snapshot. The first delta must then be 1.
//   - The tracker has no delta, and the group is the recovery snapshot of an
//     InstrumentReset (recoveryKSet). RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR
//     grades the first delta against K, and applyDeltaSeq clears the trust if it
//     is not K+1.
//   - The tracker has no delta, and this subscriber classified every mktdata
//     datagram of the instance from the one after the group's Anchor Seq up to
//     the anchor itself and beyond: the first datagram it classified is at most
//     Anchor Seq + 1, it has classified past the anchor, and none is still
//     buffered. Every delta up to K then came before the anchor, and every delta
//     after K is one this subscriber sees. The tracker moves to K, so the next
//     delta must be K+1. If the first datagram it classified is later (a
//     restart), a delta after K can be one it never saw, and moving to K would
//     make the next delta a false DELTA.PERINSTR_DENSITY violation.
//
// When the tracker is past K and the log does not reach back to K+1 (a
// per-instrument gap after K, or more deltas than maxDeltaLog), the book stays
// untrusted until a later group lines up.
func (e *Engine) seedBookFromSnapshot(ch uint8, snap *openSnapshot) {
	ok, moveToK := e.seedPlan(ch, snap)
	if !ok {
		return
	}
	dt := e.mbo.tracker(ch, snap.instrID)
	if moveToK {
		k := snap.lastInstrSeqK
		dt.lastInstrSeq = &k
	}
	bk := e.mbo.book.book(ch, snap.instrID)
	bk.seedAndReplay(snap.orders, snap.orderSeq, snap.lastInstrSeqK, &bk.log)
	dt.bookTrusted = true
	dt.seeded = true
	dt.bookCorruptedByDup = false
}

// seedPlan reports whether a closed snapshot group seeds the book of its
// instrument (ok), and whether the seed moves the tracker to the group's K
// (moveToK). seedBookFromSnapshot gives the conditions. The oracle reads it too,
// to tell the group that seeds a book from a group that cannot.
func (e *Engine) seedPlan(ch uint8, snap *openSnapshot) (ok, moveToK bool) {
	if snap.structuralViolation || snap.dirty || e.captureLossSince(snap.captureEpoch) {
		return false, false
	}
	dt := e.mbo.tracker(ch, snap.instrID)
	if dt.bookTrusted {
		return false, false
	}
	// A group anchored before the last mktdata gap can show the book from before
	// a lost InstrumentReset (syncMktdataGaps).
	if snap.anchorSeq < e.mbo.reseedFrom {
		return false, false
	}
	k := snap.lastInstrSeqK
	switch {
	case dt.lastInstrSeq != nil:
		return e.mbo.book.book(ch, snap.instrID).log.covers(k, *dt.lastInstrSeq), false
	case k == 0 || dt.recoveryKSet:
		// The first delta grades the seed: see applyDeltaSeq.
		return true, false
	case e.mbo.firstMktdataSeqSet && snap.anchorSeq+1 >= e.mbo.firstMktdataSeq &&
		snap.anchorSeq <= e.mbo.highestMktdataSeq && !e.mktdataPending(ch):
		return true, true
	}
	return false, false
}

// onSnapGroupComplete is called when a snapshot group is successfully closed
// (SnapshotEnd received). It handles:
//
//  1. RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET: if the instrument was
//     awaiting a recovery snapshot, the group's anchor must exactly match the
//     InstrumentReset's New Anchor Seq.
//
//  2. SNAP.ROUND_ROBIN_COVERS_MANIFEST: increment per-instrument snapCount and
//     advance the era-wide maxSnapCycle.
//
// dirty is the per-group dirty flag (snapshot-port gap observed during the group).
func (e *Engine) onSnapGroupComplete(ch uint8, instrID uint32, anchorSeq uint64, dirty bool, snapPortSeq uint64) {
	dt := e.mbo.tracker(ch, instrID)

	// RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET: if the instrument had an
	// InstrumentReset and was awaiting recovery, check anchor exact match.
	// Gate: requires BOTH the snapshot port to be gapless (dirty==false) AND the
	// instance's mktdata port to be gapless (instanceGapless). If either has a gap →
	// Unverifiable.
	if dt.awaitingRecovery {
		gapless := !dirty && e.instanceGapless(core.PortMktData, ch)
		// RESET.SNAPSHOT_FOLLOWS passes here, and here is the only place it can: a
		// recovery snapshot arrived after the reset, which is the whole requirement —
		// whether its anchor is right is the *other* rule's business, so this passes
		// even on a wrong anchor (the inverse of that is asserted in
		// TestResetRecoveryWrongAnchor). Both of that rule's other arms are violations
		// at other sites, so without this it had a numerator and no denominator at all.
		e.passed("RESET.SNAPSHOT_FOLLOWS", core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: recovery snapshot completed after its InstrumentReset (anchor seq %d)",
				instrID, dt.awaitingRecoveryAnchor))
		if anchorSeq == dt.awaitingRecoveryAnchor {
			// Correct recovery anchor — recovery satisfied. Clear the flag.
			dt.awaitingRecovery = false
			e.passed("RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET", core.PortSnapshot, snapPortSeq, ch, instrID,
				fmt.Sprintf("instrument %d: recovery snapshot anchor seq %d matches the InstrumentReset",
					instrID, anchorSeq))
		} else {
			st := core.Violation
			if !gapless {
				st = core.Unverifiable
			}
			e.Emit("RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET", st, core.PortSnapshot, snapPortSeq, ch, instrID,
				fmt.Sprintf("instrument %d: recovery snapshot anchor seq %d != expected %d from InstrumentReset",
					instrID, anchorSeq, dt.awaitingRecoveryAnchor))
			// Clear anyway: we've reported the mismatch; don't keep reporting on
			// subsequent groups. The instrument's recovery state is now ambiguous.
			dt.awaitingRecovery = false
		}
	}

	// SNAP.ANCHOR_LE_OR_GT_LAST_APPLIED_HANDLING (info, observability):
	// For a periodic snapshot of an already-ready instrument (not cold-start,
	// not a recovery snapshot following InstrumentReset), note whether the
	// snapshot anchor is ahead of or at/behind the subscriber's last-applied
	// per-instrument seq (dt.lastInstrSeq — a u32 monotone counter of deltas for
	// this instrument). Note that anchorSeq is a mktdata FRAME sequence (u64) and
	// lastInstrSeq is a PER-INSTRUMENT sequence (u32); they are different domains
	// and will diverge when there are multiple instruments on the channel or when
	// frames carry non-delta messages. The comparison is intentionally cross-domain:
	// it measures whether the snapshot anchor has numerically advanced past the
	// count of per-instrument deltas the subscriber has applied.
	//
	// Both cases are legitimate by spec:
	//   anchor > lastApplied → snapshot anchor ahead of per-instr progress.
	//   anchor <= lastApplied → snapshot anchor at or behind per-instr progress.
	// This is never a Violation (status always Pass / info-level).
	//
	// Guards:
	//   dt.lastInstrSeq != nil → at least one delta seen (not cold-start). After
	//     onInstrumentReset this is always nil on the fresh tracker, so recovery
	//     snapshots are silenced by this guard without needing an explicit
	//     awaitingRecovery check.
	//   st.snapCount > 0 → at least one prior snapshot was completed. Avoids firing
	//     for the very first (bootstrap) snapshot of an instrument even if deltas
	//     arrived on the mktdata channel before that first snapshot was seen.

	// Get the snapTracker now; its snapCount is used both for the guard below and
	// for the SNAP.ROUND_ROBIN_COVERS_MANIFEST increment that follows.
	st := e.mbo.snapTrack(ch, instrID)

	if dt.lastInstrSeq != nil && st.snapCount > 0 {
		lastApplied := uint64(*dt.lastInstrSeq)
		detail := fmt.Sprintf("instrument %d: periodic snapshot anchor=%d last_applied_per_instr_seq=%d (re-bootstrap: anchor>last_applied)",
			instrID, anchorSeq, lastApplied)
		if anchorSeq <= lastApplied {
			detail = fmt.Sprintf("instrument %d: periodic snapshot anchor=%d last_applied_per_instr_seq=%d (consistency: anchor<=last_applied)",
				instrID, anchorSeq, lastApplied)
		}
		e.Emit("SNAP.ANCHOR_LE_OR_GT_LAST_APPLIED_HANDLING", core.Pass, core.PortSnapshot, snapPortSeq, ch, instrID, detail)
	}

	// SNAP.ROUND_ROBIN_COVERS_MANIFEST: increment this instrument's snapCount and
	// advance the era-wide maxSnapCycle.
	st.snapCount++
	if st.snapCount > e.mbo.maxSnapCycle {
		e.mbo.maxSnapCycle = st.snapCount
	}
}

// flushOpenSnaps emits SNAP.BEGIN_ORDER_END_GROUPING for any snapshot groups
// that are still open at end-of-run (SnapshotBegin seen, SnapshotEnd never
// received). Called from Engine.EndRun after the reorder buffer is drained.
//
// An unclosed group at EOF is a grouping violation. Gate on dirty flag: if the
// snapshot port had a gap during the group, it is Unverifiable (loss could have
// carried the missing SnapshotEnd); otherwise it is a Violation.
func (e *Engine) flushOpenSnaps() {
	e.eachMBOInstance(func(_ refdataKey, s *mboState) {
		e.flushInstanceOpenSnaps(s)
		e.closeStraggler(s)
	})
}

// flushInstanceOpenSnaps is flushOpenSnaps for the instance in front of the engine.
func (e *Engine) flushInstanceOpenSnaps(s *mboState) {
	for _, ch := range slices.Sorted(maps.Keys(s.openSnaps)) {
		open := s.openSnaps[ch]
		if open == nil {
			continue
		}
		if open.resetDiscarded {
			e.unverified("SNAP.BEGIN_ORDER_END_GROUPING", core.ReasonTransition, core.PortSnapshot, open.lastSnapPortSeq, ch, open.instrID,
				resetDiscardedNoEnd(open, "at end of run"))
			continue
		}
		st := core.Violation
		// The group's own flag catches a snapshot-port gap during its lifetime.
		// It cannot catch the datagram the capture admits it never wrote: that
		// leaves no gap, the group just never closes, and at end of run no later
		// frame can arrive to taint anything. Loss admitted after the last mapped
		// datagram is inside this window too, which is why the run loop hands the
		// residual over before this runs.
		if open.dirty || e.captureLossSince(open.captureEpoch) {
			st = core.Unverifiable
		}
		e.Emit("SNAP.BEGIN_ORDER_END_GROUPING", st, core.PortSnapshot, open.lastSnapPortSeq, ch, open.instrID,
			fmt.Sprintf("instrument %d: SnapshotBegin (snapshot id %d) never followed by SnapshotEnd (end of stream)",
				open.instrID, open.snapshotID))
	}
	clear(s.openSnaps)
}

// resetDiscardedNoEnd is the detail of the SNAP.BEGIN_ORDER_END_GROUPING
// finding for a group that a reset discarded and that got no SnapshotEnd. The
// publisher can stop such a group (option b), so the finding is unverifiable,
// reason transition. when says where the engine stopped to wait for the End.
func resetDiscardedNoEnd(open *openSnapshot, when string) string {
	return fmt.Sprintf("instrument %d: snapshot id %d got no SnapshotEnd %s, and an InstrumentReset of the instrument discarded it: the publisher can stop that group",
		open.instrID, open.snapshotID, when)
}

// checkResetSnapshotFollows emits RESET.SNAPSHOT_FOLLOWS for any instrument that
// had an InstrumentReset but whose recovery snapshot never completed before
// end-of-stream. Called from Engine.EndRun.
//
// Gate: if the snapshot port has a dirty window (gap observed), the anomaly is
// Unverifiable — the missing recovery snapshot could have been in the gap.
// Both the mktdata port and snapshot port must be gapless for Violation.
func (e *Engine) checkResetSnapshotFollows() {
	e.eachMBOInstance(func(_ refdataKey, s *mboState) {
		e.checkInstanceResetSnapshotFollows(s)
	})
}

// checkInstanceResetSnapshotFollows is checkResetSnapshotFollows for the instance
// in front of the engine.
func (e *Engine) checkInstanceResetSnapshotFollows(s *mboState) {
	// F5: if the instance's snapshot port has never been seen (unbound), we cannot
	// determine whether a recovery snapshot was emitted. Downgrade to NA rather than
	// firing Violation or Unverifiable — the subscriber has not observed the
	// instance's snapshot port (see snapPortBound).
	for _, key := range sortedTrackerKeys(s.trackers) {
		dt := s.trackers[key]
		if !dt.awaitingRecovery {
			continue
		}
		var st core.Status
		if !e.snapPortBound(key.channelID) {
			st = core.NA
		} else {
			st = core.Violation
			if !e.instanceGapless(core.PortMktData, key.channelID) || !e.instanceGapless(core.PortSnapshot, key.channelID) {
				st = core.Unverifiable
			}
		}
		e.Emit("RESET.SNAPSHOT_FOLLOWS", st, core.PortMktData, dt.resetFrameSeq, key.channelID, key.instrumentID,
			fmt.Sprintf("instrument %d: InstrumentReset (anchor seq %d) was not followed by a recovery snapshot before end of stream",
				key.instrumentID, dt.awaitingRecoveryAnchor))
		dt.awaitingRecovery = false // mark consumed so we don't emit again on repeated EndRun
	}
}

// checkRoundRobinCoversManifest emits SNAP.ROUND_ROBIN_COVERS_MANIFEST for any
// manifest-ready instrument that was never snapshotted after ≥2 clean snapshot
// cycles. Called from Engine.EndRun.
//
// A "cycle" is gauged by maxSnapCycle: the highest snapCount observed across all
// instruments of the instance. When maxSnapCycle ≥ 2, other instruments have been
// snapshotted at least twice, so the snapshot port has been active long enough that
// a missing instrument is a publisher fault.
//
// Gate: if the snapshot port has a dirty window, downgrade to Unverifiable.
// Conservative: only fires when refdata is ready and the instrument is in the
// manifest.
//
// Every manifest instrument is accounted for — covered, missing, or with the reason
// this run could not say — because the two ways this rule stays quiet (a capture
// shorter than two cycles, a channel whose refdata never converged) are far more
// common than full coverage and used to be indistinguishable from it. See
// engine/denominator.go.
//
// The rule judges each channel instance, on its own snapshot cycle and its own
// definition set: each publisher of a channel runs its own round robin. It judges
// every instance that has MBO state on a channel with reference data, and every
// instance that sent reference data but no MBO datagram: that instance ran no
// snapshot cycle, so its instruments get insufficient_window and not silence.
//
// The exception is a channel where an MBO state reads its set from another
// address (refdataState.forChannel). There a refdata-only instance can be the
// refdata half of that publisher, whose instruments the MBO state already
// accounts for, so the refdata-only instances of the channel are not judged
// again.
func (e *Engine) checkRoundRobinCoversManifest() {
	if e.refdata == nil || len(e.mbos) == 0 {
		// No manifest, or no snapshot state on any instance: there is no instrument
		// set to iterate, or no feed of this kind, so there are no opportunities to
		// account for — not one skipped opportunity.
		return
	}
	withRefdata := make(map[uint8]bool)
	keys := make(map[refdataKey]struct{})
	for _, k := range e.refdata.keys() {
		withRefdata[k.ch] = true
		keys[k] = struct{}{}
	}
	fallbackReader := make(map[uint8]bool)
	for k := range e.mbos {
		if withRefdata[k.ch] {
			keys[k] = struct{}{}
			if !e.refdata.hasInstance(k) {
				fallbackReader[k.ch] = true
			}
		}
	}
	for k := range keys {
		if _, ok := e.mbos[k]; !ok && fallbackReader[k.ch] {
			delete(keys, k)
		}
	}
	for _, k := range slices.SortedFunc(maps.Keys(keys), compareRefdataKeys) {
		e.curSrc, e.mbo = k.src, e.mbos[k]
		e.withoutEvidence(func() { e.checkInstanceRoundRobin(k.ch, e.mbo) })
	}
	e.curSrc, e.mbo = netip.Addr{}, nil
}

// withoutEvidence runs fn with Engine.noEvidence set. A verdict that fn emits names
// its publisher but no sequence range, because no single datagram decided it: the
// round robin is decided over a whole run of snapshot cycles.
func (e *Engine) withoutEvidence(fn func()) {
	e.noEvidence = true
	defer func() { e.noEvidence = false }()
	fn()
}

// checkInstanceRoundRobin is checkRoundRobinCoversManifest for the instance in
// front of the engine. s is nil for an instance with reference data and no MBO
// state.
func (e *Engine) checkInstanceRoundRobin(ch uint8, s *mboState) {
	if s == nil {
		s = newMBOState()
	}
	// Fewer than 2 clean cycles observed — conservative, this rule does not judge. The
	// instruments are still enumerated below and reported, because a capture too short
	// to hold two cycles must not read as one where every instrument was covered.
	enoughCycles := s.maxSnapCycle >= 2
	// The definition set is the one forChannel chooses for the instance in front of
	// the engine: its own, or, if its address sent no refdata, the set of the
	// instance that sent refdata most recently.
	cs := e.refdata.forChannel(ch)
	if !channelReady(cs) {
		// The manifest for this channel never completed, so its instrument set is
		// not knowable. Reported once for the instance rather than silently: a
		// channel whose refdata never converged is exactly the case where this
		// rule's silence would read as coverage.
		e.unverified("SNAP.ROUND_ROBIN_COVERS_MANIFEST", core.ReasonColdStart, core.PortSnapshot, 0, ch, 0,
			fmt.Sprintf("channel %d: reference data never reached ready, so the manifest set is unknown", ch))
		return
	}
	for _, instrID := range slices.Sorted(maps.Keys(cs.defs)) {
		if !enoughCycles {
			e.unverified("SNAP.ROUND_ROBIN_COVERS_MANIFEST", core.ReasonInsufficientWindow,
				core.PortSnapshot, 0, ch, instrID,
				fmt.Sprintf("only %d snapshot cycle(s) observed; 2 are needed before a missing instrument is attributable",
					s.maxSnapCycle))
			continue
		}
		st := s.snapTrackers[instrTrackerKey{ch, instrID}]
		if st != nil && st.snapCount > 0 {
			// This instrument was snapshotted at least once — OK.
			e.passed("SNAP.ROUND_ROBIN_COVERS_MANIFEST", core.PortSnapshot, 0, ch, instrID,
				fmt.Sprintf("instrument %d snapshotted %d time(s) across %d cycle(s)",
					instrID, st.snapCount, s.maxSnapCycle))
			continue
		}
		// Instrument is in the manifest but has never been snapshotted.
		status, reason := core.Violation, ""
		if !e.instanceGapless(core.PortSnapshot, ch) {
			status, reason = core.Unverifiable, core.ReasonLoss
		}
		e.Emit("SNAP.ROUND_ROBIN_COVERS_MANIFEST", status, core.PortSnapshot, 0, ch, instrID,
			fmt.Sprintf("instrument %d: in manifest but never snapshotted after %d cycle(s)",
				instrID, s.maxSnapCycle), reason)
	}
}

// snapTrack applies per-(channel, instrument) snapshot state updates and emits
// SNAP rules for a single SnapshotBegin message.
func (e *Engine) snapTrack(ch uint8, instrID uint32, anchorSeq uint64, snapID uint32, lastInstrSeqK uint32, snapPortSeq uint64, gapless bool) {
	st := e.mbo.snapTrack(ch, instrID)
	gaplessMkt := e.instanceGapless(core.PortMktData, ch)

	// SNAP.ANCHOR_MONOTONIC_PER_INSTRUMENT: successive snapshots for the same
	// instrument must have non-decreasing Anchor Seq.
	//
	// **Both monotonic rules below compare against a predecessor, so both report the
	// first snapshot as a cold start rather than saying nothing.** A capture holding
	// one snapshot per instrument gives them nothing to compare and used to look
	// exactly like a capture where every anchor was monotonic — the same shape as the
	// reconstruction oracle's missing baseline (engine/denominator.go).
	switch {
	case st.lastAnchorSeq == nil:
		e.unverified("SNAP.ANCHOR_MONOTONIC_PER_INSTRUMENT", core.ReasonColdStart, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: first snapshot observed, no prior anchor seq to compare against", instrID))
	case anchorSeq < *st.lastAnchorSeq:
		status, reason := core.Violation, ""
		if !gapless {
			status, reason = core.Unverifiable, core.ReasonLoss
		}
		e.Emit("SNAP.ANCHOR_MONOTONIC_PER_INSTRUMENT", status, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: anchor seq decreased %d→%d",
				instrID, *st.lastAnchorSeq, anchorSeq), reason)
	default:
		e.passed("SNAP.ANCHOR_MONOTONIC_PER_INSTRUMENT", core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: anchor seq %d→%d is non-decreasing", instrID, *st.lastAnchorSeq, anchorSeq))
	}

	// SNAP.SNAPSHOT_ID_MONOTONIC: Snapshot ID must be strictly non-decreasing
	// (forward skips OK; strictly-decreasing/equal at higher snap-port seq is
	// the violation).
	switch {
	case st.lastSnapshotID == nil || st.lastSnapPortSeq == nil:
		e.unverified("SNAP.SNAPSHOT_ID_MONOTONIC", core.ReasonColdStart, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: first snapshot observed, no prior Snapshot ID to compare against", instrID))
	case snapPortSeq <= *st.lastSnapPortSeq:
		// This group is not later on the wire than the one held, so the two cannot be
		// ordered and "not greater than last" proves nothing about the publisher.
		e.unverified("SNAP.SNAPSHOT_ID_MONOTONIC", core.ReasonReorder, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: snapshot-port seq %d is not later than the compared group's %d",
				instrID, snapPortSeq, *st.lastSnapPortSeq))
	case snapID <= *st.lastSnapshotID:
		status, reason := core.Violation, ""
		if !gapless {
			status, reason = core.Unverifiable, core.ReasonLoss
		}
		e.Emit("SNAP.SNAPSHOT_ID_MONOTONIC", status, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: snapshot id %d not greater than last %d (snap port seq %d>%d)",
				instrID, snapID, *st.lastSnapshotID, snapPortSeq, *st.lastSnapPortSeq), reason)
	default:
		e.passed("SNAP.SNAPSHOT_ID_MONOTONIC", core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: snapshot id %d→%d is increasing", instrID, *st.lastSnapshotID, snapID))
	}

	// SNAP.LAST_INSTRUMENT_SEQ_CONSISTENT_WITH_DELTAS: SnapshotBegin's Last
	// Instrument Seq (K) must equal the per-instrument seq of the last delta
	// applied at or before Anchor Seq. We use the current lastInstrSeq as a
	// proxy: if deltas have been applied up to the mktdata stream, the
	// per-instrument tracker should reflect the state at Anchor Seq.
	// We only check this if the instrument's delta tracker has been initialized.
	//
	// F3 (as-of-anchor correctness): only fire when the subscriber's delta tracker
	// is BEHIND the snapshot's K (subscriber has not yet received all deltas that
	// the snapshot claims were applied). When the subscriber is AHEAD of K
	// (lastInstrSeq > K), that is a normal race — deltas arrived and were applied
	// between the publisher's snapshot anchor time and the snapshot frame's delivery.
	// Firing on the ahead case would be a false positive.
	dt := e.mbo.tracker(ch, instrID)
	if dt.lastInstrSeq != nil && *dt.lastInstrSeq < lastInstrSeqK {
		status := core.Violation
		reason := ""
		// The "behind K" case is only a genuine violation when the missing deltas
		// truly never arrived. If the mktdata channel has a gap, or its reorder
		// buffer still holds unclassified frames (the deltas up to K may simply be
		// buffered, not missing — cross-port reorder), downgrade to Unverifiable (F3).
		if !gaplessMkt || !gapless || e.mktdataPending(ch) {
			status = core.Unverifiable
			reason = core.ReasonReorder
		}
		e.Emit("SNAP.LAST_INSTRUMENT_SEQ_CONSISTENT_WITH_DELTAS", status, core.PortSnapshot, snapPortSeq, ch, instrID,
			fmt.Sprintf("instrument %d: SnapshotBegin LastInstrumentSeq=%d but delta tracker lastSeq=%d",
				instrID, lastInstrSeqK, *dt.lastInstrSeq), reason)
	}

	// If this is a recovery snapshot following an InstrumentReset, record K.
	// Only exact anchor match counts: a snapshot with anchorSeq != pendingResetAnchor
	// cannot be the recovery snapshot (it will be caught by
	// RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET at SnapshotEnd). Using >= here
	// would incorrectly seed recoveryK from a wrong-anchor recovery snapshot,
	// causing RESET.NO_DANGLING_DELTAS_AT_OR_BELOW_ANCHOR to incorrectly pass.
	if dt.pendingResetAnchorSet && anchorSeq == dt.pendingResetAnchor {
		dt.recoveryK = lastInstrSeqK
		dt.recoveryKSet = true
		dt.pendingResetAnchorSet = false
	}

	// Update snapshot tracker.
	ac := anchorSeq
	st.lastAnchorSeq = &ac
	sid := snapID
	st.lastSnapshotID = &sid
	sps := snapPortSeq
	st.lastSnapPortSeq = &sps
}

// --- Task 20: MBO referential-integrity checks ---

// checkMBORef dispatches per-message referential checks for OrderAdd, OrderCancel,
// OrderExecute and OrderReduce messages. gated is the pre-computed gateConsumer
// result (true = gapless history, anomalies are Violations; false =
// Unverifiable), and why is the reason gateConsumer gives when gated is
// false.
func (e *Engine) checkMBORef(ch uint8, instrID uint32, gated bool, why string, frameSeq uint64, m wire.Message) {
	bk := e.mbo.book.book(ch, instrID)

	switch m.Type {
	case wire.TypeOrderAdd:
		e.checkOrderAdd(ch, instrID, gated, frameSeq, m, bk)
	case wire.TypeOrderCancel:
		e.checkOrderCancel(ch, instrID, gated, frameSeq, m, bk)
	case wire.TypeOrderExecute:
		e.checkOrderExecute(ch, instrID, gated, frameSeq, m, bk)
	case wire.TypeOrderReduce:
		e.checkOrderReduce(ch, instrID, gated, why, frameSeq, m, bk)
	}

	// Price-bound checks: gated only on refdata ready (not per-instrument gapless).
	e.checkPriceBound(ch, instrID, frameSeq, m)
}

// statusFor returns Violation when gated==true, else Unverifiable.
func statusFor(gated bool) core.Status {
	if gated {
		return core.Violation
	}
	return core.Unverifiable
}

// checkOrderAdd processes REF.DUPLICATE_LIVE_ORDERADD and updates the live set.
func (e *Engine) checkOrderAdd(ch uint8, instrID uint32, gated bool, frameSeq uint64, m wire.Message, bk *instrBook) {
	orderID := orderAddOrderID(m)
	flags := orderAddOrderFlags(m)

	// Hidden orders (OrderFlags bit 2) share ID slots by spec.
	// Do not track hidden orders in the live set: they are exempt from duplicate
	// detection and their presence would cause false REF.DUPLICATE_LIVE_ORDERADD
	// for subsequent visible adds with the same ID.
	// applyOrderAddFull records the ID in hiddenIDs (via the isHidden branch) so
	// that execute/cancel messages for this ID are not falsely reported as dangling.
	if isHidden(flags) {
		_ = bk.applyDelta(m)
		return
	}

	if _, live := bk.live[orderID]; live {
		e.Emit("REF.DUPLICATE_LIVE_ORDERADD", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: OrderAdd reuses live order id %d", instrID, orderID))
		// Still insert: let the newer add replace the old entry so subsequent ops work.
	}

	// Insert into the live set via the book builder; clears any prior removed entry.
	_ = bk.applyDelta(m)
}

// checkOrderCancel processes REF.CANCEL_DANGLING_ORDER, REF.OPERATION_AFTER_REMOVAL,
// FIELD.SOURCE_ID_CONSISTENCY, and moves the order from live → removed.
func (e *Engine) checkOrderCancel(ch uint8, instrID uint32, gated bool, frameSeq uint64, m wire.Message, bk *instrBook) {
	orderID := orderCancelOrderID(m)
	sourceID := orderCancelSourceID(m)

	if lo, live := bk.live[orderID]; live {
		// FIELD.SOURCE_ID_CONSISTENCY: sourceID must not change across lifecycle.
		if sourceID != 0 && lo.sourceID != 0 && sourceID != lo.sourceID {
			e.Emit("FIELD.SOURCE_ID_CONSISTENCY", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: OrderCancel source id %d != OrderAdd source id %d (order %d)",
					instrID, sourceID, lo.sourceID, orderID))
		}
		// Move to removed set via book builder.
		_ = bk.applyDelta(m)
		return
	}

	// Not in live. Before checking removed/dangling, allow hidden-tainted IDs to
	// pass silently. Hidden orders share ID slots by spec; an ID slot can be reused
	// by a hidden order after a visible order with the same ID was removed, making
	// the ID appear in both hiddenIDs and removed. Checking hiddenIDs here (after
	// live) ensures visible live-order lifecycle is unaffected while preventing
	// false REF.OPERATION_AFTER_REMOVAL and REF.CANCEL_DANGLING_ORDER.
	if bk.hiddenIDs.has(orderID) {
		return
	}

	// An OrderReduce with New Quantity 0 took this order off the book
	// (zeroReduced), and FIELD.QTY_POSITIVE reported it. The publisher can keep
	// the order at zero until this cancel, so neither rule can decide, and the
	// defect is not reported again.
	if bk.zeroReduced.has(orderID) {
		bk.zeroReduced.remove(orderID)
		bk.removed.add(orderID)
		detail := fmt.Sprintf("instrument %d: OrderCancel for order id %d, which an OrderReduce with New Quantity 0 "+
			"took off the book (FIELD.QTY_POSITIVE reports it)", instrID, orderID)
		e.unverified("REF.CANCEL_DANGLING_ORDER", core.ReasonSuperseded, core.PortMktData, frameSeq, ch, instrID, detail)
		e.unverified("REF.OPERATION_AFTER_REMOVAL", core.ReasonSuperseded, core.PortMktData, frameSeq, ch, instrID, detail)
		return
	}

	// The seed dropped this order at zero remaining, because a snapshot cannot
	// carry it (seedDroppedZeros). The cancel can be the publisher's removal of it,
	// so neither rule can decide. The order is removed from here on.
	if _, dropped := bk.seedDroppedZeros[orderID]; dropped {
		delete(bk.seedDroppedZeros, orderID)
		bk.removed.add(orderID)
		detail := fmt.Sprintf("instrument %d: OrderCancel for order id %d, which an execute left at zero before "+
			"the snapshot that seeded the book; a SnapshotOrder cannot carry an order at zero", instrID, orderID)
		e.unverified("REF.CANCEL_DANGLING_ORDER", core.ReasonColdStart, core.PortMktData, frameSeq, ch, instrID, detail)
		e.unverified("REF.OPERATION_AFTER_REMOVAL", core.ReasonColdStart, core.PortMktData, frameSeq, ch, instrID, detail)
		return
	}

	// The ID can be in removed for a visible order and also belong to a later
	// hidden order that hiddenIDs evicted. The book then cannot tell an operation
	// on that hidden order from an operation after removal.
	if gated && bk.hiddenIDs.mayHaveEvicted(orderID) {
		e.unverifiedForgotten("REF.CANCEL_DANGLING_ORDER", "OrderCancel", ch, instrID, frameSeq, orderID)
		return
	}

	if bk.removed.has(orderID) {
		e.Emit("REF.OPERATION_AFTER_REMOVAL", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: OrderCancel on already-removed order id %d", instrID, orderID))
		return
	}

	if gated && bk.mayHaveForgotten(orderID) {
		e.unverifiedForgotten("REF.CANCEL_DANGLING_ORDER", "OrderCancel", ch, instrID, frameSeq, orderID)
		return
	}

	// Not in live, removed, or hidden: dangling.
	e.Emit("REF.CANCEL_DANGLING_ORDER", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
		fmt.Sprintf("instrument %d: OrderCancel for unknown order id %d", instrID, orderID))
}

// checkOrderExecute processes REF.EXEC_DANGLING_ORDER, REF.OPERATION_AFTER_REMOVAL,
// REF.SIDE_PRICE_CONSISTENCY, FIELD.SOURCE_ID_CONSISTENCY, and manages live/removed sets.
func (e *Engine) checkOrderExecute(ch uint8, instrID uint32, gated bool, frameSeq uint64, m wire.Message, bk *instrBook) {
	orderID := orderExecuteOrderID(m)
	aggressorSide := orderExecuteAggressorSide(m)
	sourceID := orderExecuteSourceID(m)
	tradeID := orderExecuteTradeID(m)

	// Record Trade ID in the exec set (for TRADE.EXEC_GROUPING cross-reference).
	if tradeID != 0 {
		bk.execTradeIDs.add(tradeID)
	}

	if lo, live := bk.live[orderID]; live {
		// FIELD.SOURCE_ID_CONSISTENCY: sourceID must not drift.
		if sourceID != 0 && lo.sourceID != 0 && sourceID != lo.sourceID {
			e.Emit("FIELD.SOURCE_ID_CONSISTENCY", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: OrderExecute source id %d != OrderAdd source id %d (order %d)",
					instrID, sourceID, lo.sourceID, orderID))
		}

		// REF.SIDE_PRICE_CONSISTENCY: aggressor side vs resting side.
		// Aggressor 0 = unknown → skip.
		// Buy aggressor (1) hits resting ask (side=1).
		// Sell aggressor (2) hits resting bid (side=0).
		if aggressorSide != 0 {
			restingSide := lo.side
			// mismatch: buy aggressor should hit side=1 (ask), sell should hit side=0 (bid).
			badSide := (aggressorSide == 1 && restingSide != 1) ||
				(aggressorSide == 2 && restingSide != 0)
			if badSide {
				e.Emit("REF.SIDE_PRICE_CONSISTENCY", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
					fmt.Sprintf("instrument %d: aggressor side %d vs resting side %d mismatch (order %d)",
						instrID, aggressorSide, restingSide, orderID))
			}
		}

		// Apply the book-builder mutation (quantity decrement + removal on full-fill).
		// Map typed errors to quantity-conservation findings.
		execQty := orderExecuteExecQuantity(m)
		err := bk.applyDelta(m)
		switch {
		case errors.Is(err, errOverfill):
			e.Emit("REF.EXEC_OVERFILL", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: OrderExecute qty %d exceeds remaining qty (order %d)",
					instrID, execQty, orderID))
		case errors.Is(err, errFullFillDisagree):
			e.Emit("REF.FULLFILL_FLAG_DISAGREEMENT", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: full-fill flag set but exec qty %d != remaining qty (order %d)",
					instrID, execQty, orderID))
		}
		return
	}

	// Not in live. Before checking removed/dangling, allow hidden-tainted IDs to
	// pass silently. Hidden orders share ID slots by spec; an ID slot can be reused
	// by a hidden order after a visible order with the same ID was removed, making
	// the ID appear in both hiddenIDs and removed. Checking hiddenIDs here (after
	// live) ensures visible live-order lifecycle is unaffected while preventing
	// false REF.OPERATION_AFTER_REMOVAL, REF.SIDE_PRICE_CONSISTENCY, and
	// REF.EXEC_DANGLING_ORDER for hidden-order IDs.
	if bk.hiddenIDs.has(orderID) {
		return
	}

	// An OrderReduce with New Quantity 0 took this order off the book
	// (zeroReduced), and FIELD.QTY_POSITIVE reported it. The publisher can keep
	// the order, so the defect is not reported again.
	if bk.zeroReduced.has(orderID) {
		e.unverified("REF.EXEC_DANGLING_ORDER", core.ReasonSuperseded, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: OrderExecute for order id %d, which an OrderReduce with New Quantity 0 "+
				"took off the book (FIELD.QTY_POSITIVE reports it)", instrID, orderID))
		return
	}

	// The ID can be in removed for a visible order and also belong to a later
	// hidden order that hiddenIDs evicted. The book then cannot tell an operation
	// on that hidden order from an operation after removal.
	if gated && bk.hiddenIDs.mayHaveEvicted(orderID) {
		e.unverifiedForgotten("REF.EXEC_DANGLING_ORDER", "OrderExecute", ch, instrID, frameSeq, orderID)
		return
	}

	if bk.removed.has(orderID) {
		e.Emit("REF.OPERATION_AFTER_REMOVAL", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: OrderExecute on already-removed order id %d", instrID, orderID))
		return
	}

	if gated && bk.mayHaveForgotten(orderID) {
		e.unverifiedForgotten("REF.EXEC_DANGLING_ORDER", "OrderExecute", ch, instrID, frameSeq, orderID)
		return
	}

	// Not in live, removed, or hidden: dangling.
	e.Emit("REF.EXEC_DANGLING_ORDER", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
		fmt.Sprintf("instrument %d: OrderExecute for unknown order id %d", instrID, orderID))
}

// checkOrderReduce processes REF.REDUCE_DANGLING_ORDER, REF.REDUCE_QTY_DECREASES,
// REF.OPERATION_AFTER_REMOVAL and FIELD.SOURCE_ID_CONSISTENCY for one
// OrderReduce, and applies it to the book.
//
// market-by-order/spec.md, 0x15 OrderReduce: a subscriber sets the remaining
// quantity to New Quantity. It discards an OrderReduce for an Order ID that it
// does not have, or with a New Quantity that is not less than the remaining
// quantity, because after a per-instrument gap these can occur. The book does
// the same (applyOrderReduce). The rules grade these cases as the dangling rules
// grade an execute or a cancel: a violation on a trusted, gapless history, and
// unverifiable otherwise.
//
// REF.REDUCE_QTY_DECREASES reports each OrderReduce once: pass, violation,
// unverifiable with the reason of the gate, unverifiable with reason superseded
// when the order is not in the book (another rule reports that), or na for a
// hidden order, whose Quantity is the visible tip only. New Quantity = 0 is
// FIELD.QTY_POSITIVE's, a Tier-1 rule, and this rule does not report it again.
func (e *Engine) checkOrderReduce(ch uint8, instrID uint32, gated bool, why string, frameSeq uint64, m wire.Message, bk *instrBook) {
	const qtyRule = "REF.REDUCE_QTY_DECREASES"
	orderID := orderReduceOrderID(m)
	sourceID := orderReduceSourceID(m)
	newQty := orderReduceNewQuantity(m)

	if lo, live := bk.live[orderID]; live {
		if sourceID != 0 && lo.sourceID != 0 && sourceID != lo.sourceID {
			e.Emit("FIELD.SOURCE_ID_CONSISTENCY", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: OrderReduce source id %d != OrderAdd source id %d (order %d)",
					instrID, sourceID, lo.sourceID, orderID), why)
		}
		err := bk.applyDelta(m)
		switch {
		case errors.Is(err, errReduceNotDecrease) && gated:
			e.Emit(qtyRule, core.Violation, core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: OrderReduce new quantity %d is not less than remaining quantity %d (order %d)",
					instrID, newQty, lo.remaining, orderID))
		case errors.Is(err, errReduceNotDecrease):
			e.unverified(qtyRule, why, core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: OrderReduce new quantity %d is not less than remaining quantity %d (order %d), "+
					"and the gate is closed (%s), so the book cannot decide", instrID, newQty, lo.remaining, orderID, why))
		case !gated:
			e.unverified(qtyRule, why, core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: OrderReduce new quantity %d is less than remaining quantity %d (order %d), "+
					"but the gate is closed (%s), so the book cannot decide", instrID, newQty, lo.remaining, orderID, why))
		default:
			e.passed(qtyRule, core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: OrderReduce new quantity %d is less than remaining quantity %d (order %d)",
					instrID, newQty, lo.remaining, orderID))
		}
		return
	}

	// Hidden orders share ID slots and are not in the live set: no rule can
	// decide. A hidden order's Quantity is only the visible tip, so the quantity
	// rule does not apply to it.
	if bk.hiddenIDs.has(orderID) {
		e.inapplicable(qtyRule, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: OrderReduce for hidden order id %d, whose Quantity is the visible tip only", instrID, orderID))
		return
	}

	// From here the order is not in the book. The rule that reports that decides
	// the opportunity, and the quantity rule has nothing to compare.
	superseded := func(what string) {
		e.unverified(qtyRule, core.ReasonSuperseded, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: OrderReduce for order id %d, which %s, so there is no remaining quantity to compare",
				instrID, orderID, what))
	}

	// An OrderReduce with New Quantity 0 took this order off the book
	// (zeroReduced), and FIELD.QTY_POSITIVE reported it. The publisher can keep
	// the order, so the defect is not reported again.
	if bk.zeroReduced.has(orderID) {
		e.unverified("REF.REDUCE_DANGLING_ORDER", core.ReasonSuperseded, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: OrderReduce for order id %d, which an OrderReduce with New Quantity 0 "+
				"took off the book (FIELD.QTY_POSITIVE reports it)", instrID, orderID))
		superseded("an OrderReduce with New Quantity 0 took off the book")
		return
	}

	// The seed dropped this order at zero remaining, because a snapshot cannot
	// carry it (seedDroppedZeros). The order can still be on the publisher's book,
	// so the dangling and removal rules cannot decide, as for a cancel. New
	// Quantity cannot be less than zero, so the quantity rule can.
	if _, dropped := bk.seedDroppedZeros[orderID]; dropped {
		detail := fmt.Sprintf("instrument %d: OrderReduce for order id %d, which an execute left at zero before "+
			"the snapshot that seeded the book; a SnapshotOrder cannot carry an order at zero", instrID, orderID)
		e.unverified("REF.REDUCE_DANGLING_ORDER", core.ReasonColdStart, core.PortMktData, frameSeq, ch, instrID, detail)
		e.unverified("REF.OPERATION_AFTER_REMOVAL", core.ReasonColdStart, core.PortMktData, frameSeq, ch, instrID, detail)
		e.Emit(qtyRule, statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: OrderReduce new quantity %d for order id %d, which an execute left at zero remaining",
				instrID, newQty, orderID), why)
		return
	}

	if gated && bk.hiddenIDs.mayHaveEvicted(orderID) {
		e.unverifiedForgotten("REF.REDUCE_DANGLING_ORDER", "OrderReduce", ch, instrID, frameSeq, orderID)
		superseded("the book can have evicted from its removed or hidden window")
		return
	}

	if bk.removed.has(orderID) {
		e.Emit("REF.OPERATION_AFTER_REMOVAL", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: OrderReduce on already-removed order id %d", instrID, orderID), why)
		superseded("left the book before it")
		return
	}

	if gated && bk.mayHaveForgotten(orderID) {
		e.unverifiedForgotten("REF.REDUCE_DANGLING_ORDER", "OrderReduce", ch, instrID, frameSeq, orderID)
		superseded("the book can have evicted from its removed or hidden window")
		return
	}

	e.Emit("REF.REDUCE_DANGLING_ORDER", statusFor(gated), core.PortMktData, frameSeq, ch, instrID,
		fmt.Sprintf("instrument %d: OrderReduce for unknown order id %d", instrID, orderID), why)
	superseded("is not in the book")
}

// unverifiedForgotten reports an execute, cancel or reduce on an order ID that is not
// live, not hidden and not removed, where the removed or hidden window possibly
// evicted the ID. The ID can be removed, hidden or never added, so neither
// REF.OPERATION_AFTER_REMOVAL nor the dangling rule can decide. Both rules
// report Unverifiable with ReasonOverflow.
func (e *Engine) unverifiedForgotten(danglingRule, msg string, ch uint8, instrID uint32, frameSeq uint64, orderID uint64) {
	detail := fmt.Sprintf("instrument %d: %s for order id %d, which is in the range of IDs "+
		"the book evicted from its removed or hidden window", instrID, msg, orderID)
	e.unverified("REF.OPERATION_AFTER_REMOVAL", core.ReasonOverflow, core.PortMktData, frameSeq, ch, instrID, detail)
	e.unverified(danglingRule, core.ReasonOverflow, core.PortMktData, frameSeq, ch, instrID, detail)
}

// checkTradeExecGrouping processes TRADE.EXEC_GROUPING: a Trade with non-zero TradeID
// must have at least one matching OrderExecute with that TradeID in execTradeIDs.
// TradeID==0 is exempt.
// gated is the pre-computed gateConsumer result (per-instrument gapless context).
func (e *Engine) checkTradeExecGrouping(ch uint8, instrID uint32, gated bool, frameSeq uint64, m wire.Message) {
	tradeID := tradeTradeID(m)
	if tradeID == 0 {
		return // TradeID==0 exempt
	}

	bk := e.mbo.book.book(ch, instrID)
	if !bk.execTradeIDs.has(tradeID) {
		if gated && bk.execTradeIDs.mayHaveEvicted(tradeID) {
			e.unverified("TRADE.EXEC_GROUPING", core.ReasonOverflow, core.PortMktData, frameSeq, ch, instrID,
				fmt.Sprintf("instrument %d: Trade id %d has no OrderExecute in the Trade ID window, "+
					"which evicted IDs in this range", instrID, tradeID))
			return
		}
		// No matching OrderExecute seen with this TradeID.
		st := core.Unverifiable
		if gated {
			st = core.Violation
		}
		e.Emit("TRADE.EXEC_GROUPING", st, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: Trade id %d has no matching OrderExecute in window", instrID, tradeID))
	}
}

// checkPriceBound implements FIELD.ORDERADD_PRICE_BOUND and REF.EXEC_PRICE_BOUND.
// Gated on refdata ready() (instrument's priceBound available).
//
// **The rule is resolved from the message type first**, before any gate runs, so
// that a message this rule *could* have judged is accounted for whichever gate
// stops it: one priced message is one opportunity, and the outcome is a pass, a
// violation, or a named reason it could not be decided (engine/denominator.go).
// Messages of any other type are not opportunities for either rule and report
// nothing.
func (e *Engine) checkPriceBound(ch uint8, instrID uint32, frameSeq uint64, m wire.Message) {
	// field names which price this is, so a finding still says whether the number came
	// from an OrderAdd or an execution — the two are different defects.
	var rule, field string
	var price int64
	switch m.Type {
	case wire.TypeOrderAdd:
		rule, field, price = "FIELD.ORDERADD_PRICE_BOUND", "OrderAdd price", orderAddPrice(m)
	case wire.TypeOrderExecute:
		rule, field, price = "REF.EXEC_PRICE_BOUND", "OrderExecute exec price", orderExecuteExecPrice(m)
	default:
		return
	}

	if e.refdata == nil {
		e.unverified(rule, core.ReasonColdStart, core.PortMktData, frameSeq, ch, instrID,
			"no reference data received yet, so no Price Bound to check against")
		return
	}
	di, ok := e.refdata.defInfoFor(ch, instrID)
	if !ok {
		e.unverified(rule, core.ReasonColdStart, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: reference data not ready or instrument unknown for channel %d", instrID, ch))
		return
	}
	// Only enforce known priceBound values (1=Bounded[0,1], 2=Non-negative).
	// Reserved or future values are ignored to avoid false positives — NA rather
	// than unverifiable: no further traffic makes an unconstrained instrument
	// bound-checkable, so this is inapplicability, not a missing precondition.
	if di.priceBound != 1 && di.priceBound != 2 {
		e.inapplicable(rule, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d declares Price Bound=%d, which constrains nothing", instrID, di.priceBound))
		return
	}

	// priceBound 1 (Bounded[0,1]) or 2 (Non-negative): flag price < 0.
	// Upper-bound check for priceBound==1 omitted (requires price exponent) to avoid
	// false positives.
	if price < 0 {
		e.Emit(rule, core.Violation, core.PortMktData, frameSeq, ch, instrID,
			fmt.Sprintf("instrument %d: %s %d < 0 violates Price Bound=%d", instrID, field, price, di.priceBound))
		return
	}
	e.passed(rule, core.PortMktData, frameSeq, ch, instrID,
		fmt.Sprintf("instrument %d: %s %d within Price Bound=%d", instrID, field, price, di.priceBound))
}
