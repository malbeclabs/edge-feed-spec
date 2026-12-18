package engine

// refdata.go — Reference-data set-state machine (Task 14 + Task 15).
//
// Implements the subscriber algorithm from the edge-feed-spec reference-data
// supplement v0.1.0, plus 9 structural detector rules (Task 14) and 4 timing
// rules (Task 15):
//
//   - REFDATA.MANIFEST_CADENCE          (config-gated, ExpectManifestCadence)
//   - REFDATA.DEFINITION_CYCLE_COVERAGE (config-gated, ExpectDefinitionCycle)
//   - REFDATA.NO_BURST_DEFINITIONS      (config-gated, ExpectDefinitionCycle)
//   - REFDATA.NEVER_REACHES_READY       (config-gated, per datagram,
//     ExpectManifestCadence + ExpectDefinitionCycle)
//
// Timing baseline: all timing checks use the frame-level SendTS field (uint64
// nanoseconds since epoch as written by the publisher).  This is deterministic
// in tests: callers set frame.Header.SendTS explicitly to control time without
// any real wall-clock dependency.
//
// State per channel instance (keyed by source IP address and Channel ID; see
// refdataKey):
//
//	valid            bool
//	latest_seq       u16
//	expected_count   u32
//	last_reset_count u8
//	defs             map[instrumentID]manifestSeq
//
// The modular u16 ordering for Manifest Seq is:
//
//	is_later(b, a) = ((b-a) mod 65536) != 0 && ((b-a) mod 65536) < 32768

import (
	"cmp"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"time"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
)

// isLaterSeq returns true if b is "later than" a in modular u16 ordering.
// Equivalent to the spec's is_later(b, a):
//
//	return ((b - a) mod 65536) != 0 and ((b - a) mod 65536) < 32768
//
// This is the same wraparound-safe comparison used by TCP (RFC 1323).
func isLaterSeq(b, a uint16) bool {
	d := uint16(b - a) // wraps modulo 65536 in Go's uint16 arithmetic
	return d != 0 && d < 32768
}

// defInfo holds per-instrument metadata extracted from InstrumentDefinition.
// defaultMethod and priceBound are extracted from the feed-specific definition
// layout and consumed by the Midpoint validator (Task 17).
// Stale-seq detection uses the manifestSeq argument directly (not stored here).
type defInfo struct {
	defaultMethod uint8
	priceBound    uint8
	// sourceID is the definition's Source ID. hasSource is false when the layout
	// has none (schema 1, and midpoint). SNAP.QUEUE_POSITION_MATCHES_DELTAS reads
	// it, because a snapshot group carries no Source ID.
	sourceID  uint16
	hasSource bool
}

// validZeroEvent is a ManifestSummary(Valid=0) seen with an established set, held
// until its verdict can be decided.
//
// A spec-mandated shutdown (supplement §4) and a mid-service Valid drop are the
// same message on this port; what tells them apart is EndOfSession, which every
// feed spec puts on mktdata. The two ports have independent reorder windows, so
// which is classified first is not a property of the publisher — deciding inline
// would be a race on the drain order.
type validZeroEvent struct {
	frameSeq uint64
	dirty    bool // the refdata window was gapped when the summary arrived
}

// strikeState is what the last accepted definition of an instrument showed
// about its strike. The two STRIKE continuity rules judge the next accepted
// definition against it, and then replace it. So one change is one finding: a
// publisher that drops a strike is reported at the drop, not on every cycle after.
type strikeState struct {
	present bool   // a StrikeInterval followed the definition
	fixed   bool   // and it was a fixed strike
	seq     uint16 // the Manifest Seq of the definition
	taints  uint64 // portTracker.taints when the definition arrived
	symbol  string // the raw Symbol bytes of the definition
}

// strikeObs is what one accepted InstrumentDefinition showed about its strike.
type strikeObs int

const (
	strikeAbsent     strikeObs = iota // no StrikeInterval follows the definition
	strikeIsPending                   // a pending StrikeInterval follows
	strikeIsFixed                     // a fixed StrikeInterval follows
	strikeUnreadable                  // a StrikeInterval follows, but a structural rule rejects it
)

// channelRefdataState is the per-channel reference-data subscriber state.
type channelRefdataState struct {
	// subscriber algorithm state (verbatim from the supplement)
	valid         bool
	latestSeq     uint16
	expectedCount uint32
	// defs maps instrumentID → defInfo for the current epoch.
	defs map[uint32]defInfo

	// strikes maps instrumentID → strikeState.
	//
	// **Not the supplement's `state.strikes`.** A subscriber discards its strikes
	// with its definitions on a Manifest Seq change. The validator keeps them
	// across one change, because a publisher that drops a strike at the same
	// moment as a set change still dropped it. An entry is discarded when its
	// instrument leaves a set that completes, on Valid=0, and on a reset. An
	// entry more than one Manifest Seq old is not compared: see onDefinitionStrike.
	strikes map[uint32]strikeState

	// seqEverSet is true once latestSeq has been set from a valid summary.
	// Used to detect the first summary vs. subsequent ones (for regress check).
	seqEverSet bool

	// prevSummaryCount is the count field from the last valid ManifestSummary
	// at latestSeq. Used to detect COUNT_CHANGE_NO_SEQ_BUMP.
	prevSummaryCount uint32
	prevSummarySeq   uint16 // the seq at which prevSummaryCount was recorded
	prevSummarySet   bool   // true once any valid summary has been processed

	// setSnapshot holds the frozen set of instrument IDs from when ready() first
	// became true at the current latestSeq.  Used to detect SET_CHANGE_NO_SEQ_BUMP
	// on subsequent def retransmissions.
	setSnapshot    map[uint32]struct{}
	setSnapshotSeq uint16
	setSnapshotSet bool

	// hadNonEmptySet is true once we reached ready() at any point.  Used for
	// REFDATA.VALID_FLAG_WHILE_SERVING.
	hadNonEmptySet bool

	// heldUnknown holds the undecided TOB.QUOTE.REFDATA_KNOWN verdicts for
	// Instrument IDs that were not in the ready set, in the order they were held.
	// See Engine.holdUnknown.
	heldUnknown []heldUnknown

	// pendingValidZero holds the undecided REFDATA.VALID_FLAG_WHILE_SERVING verdict.
	// At most one is outstanding: arming it requires hadNonEmptySet, which the same
	// Valid=0 clears, so the slot cannot be re-armed until the channel re-establishes.
	pendingValidZero *validZeroEvent

	// --- Task 15: timing/cadence state ---

	// lastManifestSendTS is the SendTS of the most recent ManifestSummary of any
	// kind, Valid=0 included: the MANIFEST_CADENCE anchor, and only that. The
	// cadence is measured between summaries, so it must not skip the ones a
	// publisher sends while invalid.
	lastManifestSendTS    uint64
	lastManifestSendTSSet bool

	// firstSendTS and lastServingSendTS bound the current serving period: the first
	// and most recent Valid=1 summary of it. NEVER_REACHES_READY measures its
	// observation window between them.
	//
	// lastServingSendTS is deliberately not lastManifestSendTS. Sharing one field
	// charges a serving period with the invalid stretch that follows it, so a
	// publisher that keeps its cadence while invalid turns a 2 s period into a
	// minute-long one and earns a violation on a must rule.
	firstSendTS          uint64
	firstSendTSSet       bool
	lastServingSendTS    uint64
	lastServingSendTSSet bool

	// lastRefdataSendTS is the most recent SendTS seen on this channel's refdata port,
	// whatever the datagram carried.
	//
	// **NEVER_REACHES_READY closes its window on this, not on the serving span alone.**
	// The span advances only on Valid=1 summaries, so a publisher that reaches the
	// deadline and then stops summarising — while still sending definitions, heartbeats
	// or invalid manifests — never closes its own window, and in a process that does not
	// exit the rule stays silent: #50's shape reached through silence instead of through
	// exit. A definition arriving after the deadline is proof the deadline passed, even
	// though it does not extend the serving period, and charging the period with it would
	// be the bug the two-field split above exists to avoid.
	//
	// **Period-scoped, like firstSendTS, and cleared wherever that is.** It is one end of
	// a span whose other end is the period's first summary, so a value from an earlier
	// period measures nothing: a publisher that served to t=100s and then reset is graded
	// on 100s of a window its new era never used, and the first summary of that era is an
	// instant Violation.
	lastRefdataSendTS    uint64
	lastRefdataSendTSSet bool

	// everReady is true once channelReady has ever been true for this channel.
	// Used by NEVER_REACHES_READY.
	everReady bool

	// readySendTS is the wire SendTS of the datagram at which channelReady first
	// became true in the current serving period. NEVER_REACHES_READY needs the
	// moment, not just the fact: the rule asks whether ready was reached *within*
	// manifest cadence + definition cycle, and everReady alone cannot answer that.
	// Without it a channel that reaches ready long after the window still passes
	// whenever no Valid=1 summary lands between the window closing and readiness,
	// because nothing ever measures a span past the window.
	readySendTS    uint64
	readySendTSSet bool

	// neverReadyDecided is true once REFDATA.NEVER_REACHES_READY has reported this
	// serving period, so the verdict is emitted exactly once whether it was reached
	// mid-run or at end of run. Cleared wherever a period is: a reset, and the start
	// of the Valid=1 period that replaces one a Valid=0 closed. Deliberately NOT
	// cleared by the Valid=0 itself — that summary does not close the period (the
	// next one's start does), so clearing there would let the same period report
	// twice.
	neverReadyDecided bool

	// cycleStartSendTS is the SendTS of the ManifestSummary that opened the
	// current retransmission cycle. A cycle spans from one ManifestSummary to
	// the next (same or newer seq). Reset when a new cycle starts.
	cycleStartSendTS    uint64
	cycleStartSendTSSet bool // true once the tumbling cycle has been opened

	// defsSeenThisCycle tracks which instrument IDs have been transmitted at
	// least once in the current cycle (keyed by instruID). Used for
	// DEFINITION_CYCLE_COVERAGE.
	defsSeenThisCycle map[uint32]struct{}

	// defFramesSeen is the number of distinct frame SendTS values that carried
	// at least one InstrumentDefinition in this cycle. Used to detect a burst
	// (all defs in a single SendTS → burst, not paced).
	defFramesSeen     int
	prevDefFrameTS    uint64 // SendTS of the last def frame
	prevDefFrameTSSet bool
}

func newChannelRefdataState() *channelRefdataState {
	return &channelRefdataState{
		defs:              make(map[uint32]defInfo),
		strikes:           make(map[uint32]strikeState),
		defsSeenThisCycle: make(map[uint32]struct{}),
	}
}

// refdataKey identifies the channel instance that owns one refdata set-state
// machine.
//
// A channel instance is `(source IP address, Channel ID, destination port)`
// (GLOSSARY.md). The destination port is not in the key because this state exists
// only for the refdata port: one engine reads one refdata port, so the port is the
// same for every entry. The source IP address is in the key. Two publishers can
// serve one Channel ID on one group and one port, and each one advances its own
// Manifest Seq and its own Reset Count ("Redundant Channel Instances" in
// market-by-price/spec.md).
//
// Keyed by Channel ID only, a replacement publisher that starts a new era at a
// lower Manifest Seq inherits the old publisher's latest_seq. Each of its summaries
// then reads as REFDATA.SEQ_MONOTONIC_NO_REGRESS and is discarded, and each of its
// definitions reads as REFDATA.STALE_SEQ_TAG_AFTER_BUMP, until its Manifest Seq
// passes the old one. A replacement instance must start cold.
type refdataKey struct {
	src netip.Addr
	ch  uint8
}

// compareRefdataKeys orders keys by Channel ID, then by source address.
func compareRefdataKeys(a, b refdataKey) int {
	if c := cmp.Compare(a.ch, b.ch); c != 0 {
		return c
	}
	return a.src.Compare(b.src)
}

// refdataState is the engine-level holder of per-instance refdata state.
type refdataState struct {
	e        *Engine
	channels map[refdataKey]*channelRefdataState
}

// newRefdataState creates a refdataState bound to the given engine.
func newRefdataState(e *Engine) *refdataState {
	return &refdataState{
		e:        e,
		channels: make(map[refdataKey]*channelRefdataState),
	}
}

func (rs *refdataState) channel(k refdataKey) *channelRefdataState {
	s, ok := rs.channels[k]
	if !ok {
		s = newChannelRefdataState()
		rs.channels[k] = s
	}
	return s
}

// forChannel returns the refdata state that a consumer on Channel ID ch reads.
//
// The consumers (the quote, midpoint, MBO and snapshot rules) judge an instrument
// on a channel, and the channel can have more than one refdata instance. The
// choice is:
//
//  1. The instance at the address of the datagram in front of the engine
//     (Engine.curSrc). A publisher sends its mktdata and its refdata from one
//     address, so this is the set that publisher declared. It is used even when
//     it is not ready: a replacement publisher that is still collecting its set
//     is not judged against the set of the publisher it replaced.
//  2. Otherwise, the instance whose refdata datagram ARRIVED most recently, read
//     from its tracker's arrival stamp (portTracker.lastSeen). An instance that
//     stopped stops being chosen as soon as another one sends, so a silent
//     instance does not hold the consumers on an old set. Arrival, not
//     classification: Flush drains in (channel, address) order, so the order of
//     classification can put a stopped instance last.
//
// It returns nil when the channel has no refdata instance, and when the address in
// front of the engine has a refdata tracker whose first datagram is still buffered.
func (rs *refdataState) forChannel(ch uint8) *channelRefdataState {
	_, s := rs.forChannelKey(ch)
	return s
}

// forChannelKey is forChannel, and it also returns the key of the instance it
// chose. The key is the zero key when the state is nil.
func (rs *refdataState) forChannelKey(ch uint8) (refdataKey, *channelRefdataState) {
	if src := rs.e.curSrc; src.IsValid() {
		k := refdataKey{src: src, ch: ch}
		if s, ok := rs.channels[k]; ok {
			return k, s
		}
		// The address has a refdata tracker but no state yet: its first refdata
		// datagram is still in the reorder buffer. That publisher is collecting its
		// set, so it is not judged against another instance's set either.
		if _, ok := rs.e.ports[instanceKey{src: src, port: core.PortRefData, ch: ch}]; ok {
			return refdataKey{}, nil
		}
	}
	var bestKey refdataKey
	var best *channelRefdataState
	var bestSeen uint64
	for k, s := range rs.channels {
		if k.ch != ch {
			continue
		}
		var seen uint64
		if pt, ok := rs.e.ports[instanceKey{src: k.src, port: core.PortRefData, ch: ch}]; ok {
			seen = pt.lastSeen
		}
		if best == nil || seen > bestSeen {
			bestKey, best, bestSeen = k, s, seen
		}
	}
	return bestKey, best
}

// keys returns the instance keys ordered by Channel ID then source IP address, so
// the callers that iterate every instance emit in a fixed order.
func (rs *refdataState) keys() []refdataKey {
	keys := make([]refdataKey, 0, len(rs.channels))
	for k := range rs.channels {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, compareRefdataKeys)
	return keys
}

// drop removes the state of one instance that the engine stops tracking (see
// Engine.evictOldestInstance). Without this, the refdata state of an instance
// would outlive its tracker, and an address change at each publisher replacement
// would add one set that is never released.
//
// The instance's observation ends here, so its open verdicts are decided now. The
// caller runs it while the instance's tracker still exists, so the verdict reads
// the tracker's loss state and its reorder buffer. **Eviction is not end of run.**
// The buffers are not drained, so a verdict that turns on the absence of a
// datagram cannot be a Violation:
//
//   - A held Valid=0 verdict passes when an EndOfSession is already recorded. If
//     not, the EndOfSession can still be in a mktdata reorder buffer, so it is
//     Unverifiable.
//   - REFDATA.NEVER_REACHES_READY treats every in-window datagram still in the
//     instance's buffer as stranded: eviction discards it, and it could have
//     completed the set.
func (rs *refdataState) drop(k refdataKey) {
	s, ok := rs.channels[k]
	if !ok {
		return
	}
	if ev := s.pendingValidZero; ev != nil {
		if rs.e.sessionEnded(k) {
			rs.resolveValidZero(k, ev, false)
		} else {
			rs.e.unverified("REFDATA.VALID_FLAG_WHILE_SERVING", core.ReasonTruncated, core.PortRefData, ev.frameSeq, k.ch, 0,
				"ManifestSummary Valid=0 on an instance the tracker map evicted, before an EndOfSession still in a reorder buffer could be read")
		}
		s.pendingValidZero = nil
	}
	rs.e.decideNeverReachesReady(k, s, 0, true, true)
	rs.e.dropUnknown(s)
	rs.e.snapCycleDropSet(k)
	delete(rs.channels, k)
	delete(rs.e.sessionEnd, k)
}

// notifyMBO passes a newly frozen definition set to the MBO per-instrument states
// that read it, which prune the trackers of instruments that left the set and
// discard an open snapshot group whose instrument left it.
//
//   - The MBO state of the same instance always reads it.
//   - An MBO state at an address with no refdata instance of its own reads the set
//     of another instance through forChannel: the one whose refdata arrived most
//     recently, which is this one while it freezes. It gets the set only when the
//     set differs from the one it reads (fallbackSet: the set it read when it was
//     created, then the last set it got). Two paths that serve one channel freeze
//     the same set, and the second freeze is not a change, so there is nothing to
//     prune.
//   - An MBO state at an address with its own refdata instance reads only that, so
//     another instance's set does not touch it.
func (rs *refdataState) notifyMBO(k refdataKey, set map[uint32]struct{}) {
	for mk, s := range rs.e.mbos {
		if mk.ch != k.ch {
			continue
		}
		if mk != k {
			if rs.hasInstance(mk) || maps.Equal(s.fallbackSet, set) {
				continue
			}
			s.fallbackSet = set
		}
		s.onManifestBump(k.ch, set)
	}
}

// hasInstance reports whether the address of k has a refdata instance of its own
// on the channel: a refdata state, or a refdata tracker whose first datagram is
// still buffered. forChannel reads the same two.
func (rs *refdataState) hasInstance(k refdataKey) bool {
	if _, ok := rs.channels[k]; ok {
		return true
	}
	_, ok := rs.e.ports[instanceKey{src: k.src, port: core.PortRefData, ch: k.ch}]
	return ok
}

// setDefSource records the Source ID of the definition that onInstrumentDef
// accepted last for instrID.
func (rs *refdataState) setDefSource(k refdataKey, instrID uint32, src uint16) {
	s := rs.channel(k)
	if di, ok := s.defs[instrID]; ok {
		di.sourceID, di.hasSource = src, true
		s.defs[instrID] = di
	}
}

// defInfoFor returns the defInfo for an instrument on a channel, plus ok=true
// when the channel is ready() and the instrument is in the def set. The instance
// that answers is the one forChannel chooses.
// Used by the Midpoint validator to gate refdata-consumer rules.
func (rs *refdataState) defInfoFor(ch uint8, instrID uint32) (defInfo, bool) {
	s := rs.forChannel(ch)
	if s == nil || !channelReady(s) {
		return defInfo{}, false
	}
	di, ok := s.defs[instrID]
	return di, ok
}

// ready returns true if any channel instance's state satisfies ready().
// Exposed as a method on refdataState for Task 15 hooks.
func (rs *refdataState) ready() bool {
	for _, s := range rs.channels {
		if channelReady(s) {
			return true
		}
	}
	return false
}

// channelReady is the per-channel readiness predicate, verbatim from the supplement:
//
//	ready() = valid AND len(defs) == expected_count
func channelReady(s *channelRefdataState) bool {
	return s != nil && s.valid && uint32(len(s.defs)) == s.expectedCount
}

// onResetChannel handles a Reset Count change on ONE channel instance. That
// instance's state is discarded per the supplement: "subscribers detect the reset
// by comparing Reset Count against their last-seen value and discard all cached
// state."
//
// **Only that instance.** Reset Count belongs to the channel instance, not to the
// port or to the Channel ID: two publishers serving one group and one port advance
// independent Reset Counts, so a wider reset lets either path erase the other's
// established set on every alternation.
func (rs *refdataState) onResetChannel(only refdataKey) {
	for k, s := range rs.channels {
		if k != only {
			continue
		}
		s.valid = false
		s.latestSeq = 0
		s.expectedCount = 0
		s.defs = make(map[uint32]defInfo)
		s.strikes = make(map[uint32]strikeState)
		s.seqEverSet = false
		s.prevSummarySet = false
		s.setSnapshotSet = false
		s.hadNonEmptySet = false
		// Task 15: clear timing state on reset.
		s.lastManifestSendTS = 0
		s.lastManifestSendTSSet = false
		s.firstSendTS = 0
		s.firstSendTSSet = false
		s.lastServingSendTS = 0
		s.lastServingSendTSSet = false
		s.lastRefdataSendTS = 0
		s.lastRefdataSendTSSet = false
		s.everReady = false
		s.readySendTS = 0
		s.readySendTSSet = false
		s.neverReadyDecided = false
		s.cycleStartSendTS = 0
		s.cycleStartSendTSSet = false
		s.defsSeenThisCycle = make(map[uint32]struct{})
		s.defFramesSeen = 0
		s.prevDefFrameTS = 0
		s.prevDefFrameTSSet = false
	}
}

// onManifestSummary processes a ManifestSummary message.
//
// sendTS is the frame-level SendTS (nanoseconds) used for cadence checks.
// dirty is true when the refdata port had a gap in the reorder window: checks
// that cannot be proven on gapped data downgrade to Unverifiable.
func (rs *refdataState) onManifestSummary(k refdataKey, valid uint8, seq uint16, count uint32, sendTS uint64, dirty bool, frameSeq uint64) {
	ch := k.ch
	s := rs.channel(k)

	// REFDATA.MANIFEST_SEQ_NONZERO_WHEN_VALID: a Valid=1 summary must have both
	// Manifest Seq > 0 and Instrument Count > 0.
	//
	// seq==0: incoherent on a cold start / non-wrap (no publisher epoch starts at
	// seq=0). But the spec supports u16 wraparound, so a legitimate 65535→0 bump
	// (valid=1, prior state established) is a normal modular increment, NOT an epoch
	// start — it must flow into the seq-advance + SEQ_BUMP_NOT_BY_ONE checks below
	// rather than be discarded here.
	//
	// count==0: incoherent when the summary would advance or seed subscriber state
	// (i.e., cold start or a bumped seq). A count drop at the current established
	// seq is caught by MANIFEST.STATE_MACHINE below instead, so that the correct
	// rule fires for each context.
	//
	// Discard after emitting: incoherent summaries must not seed subscriber state.
	wouldAdvance := !s.valid || isLaterSeq(seq, s.latestSeq)
	isWrapToZero := s.seqEverSet && s.latestSeq == 0xFFFF // 65535 → 0 modular increment
	if valid == 1 && ((seq == 0 && !isWrapToZero) || (count == 0 && wouldAdvance)) {
		st := core.Violation
		if dirty {
			st = core.Unverifiable
		}
		detail := "ManifestSummary valid=1 but Manifest Seq=0"
		if count == 0 {
			detail = fmt.Sprintf("ManifestSummary valid=1 but Instrument Count=0 (seq=%d)", seq)
		}
		rs.e.Emit("REFDATA.MANIFEST_SEQ_NONZERO_WHEN_VALID", st, core.PortRefData, frameSeq, ch, 0, detail)
		// Do not seed subscriber state from an incoherent summary.
		return
	}
	// The snapshot cycle rules date a set change from its first summary.
	if valid == 1 {
		rs.e.snapCycleSummary(k, seq, sendTS)
	}

	// REFDATA.VALID_FLAG_WHILE_SERVING: after an established non-empty set, Valid
	// must remain 1 — unless the publisher is ending the session, which the spec
	// requires it to announce exactly this way. Hold the verdict; resolveValidZero
	// decides it once the cross-port signal is in.
	if valid == 0 && s.hadNonEmptySet {
		s.pendingValidZero = &validZeroEvent{frameSeq: frameSeq, dirty: dirty}
	}

	// REFDATA.SEQ_MONOTONIC_NO_REGRESS: seq must be modular-non-decreasing within
	// an era.  A regress is when a is later than b (b comes in, a is the current).
	// Discard regressed summaries after emitting: they must not overwrite tracking
	// state (prevSummarySeq/Count) and thereby mask subsequent COUNT_CHANGE_NO_SEQ_BUMP.
	if s.seqEverSet && valid == 1 {
		if isLaterSeq(s.latestSeq, seq) {
			// s.latestSeq is later than incoming seq → regress.
			st := core.Violation
			if dirty {
				st = core.Unverifiable
			}
			rs.e.Emit("REFDATA.SEQ_MONOTONIC_NO_REGRESS", st, core.PortRefData, frameSeq, ch, 0,
				fmt.Sprintf("Manifest Seq regressed: last=%d incoming=%d", s.latestSeq, seq))
			return // stale summary: do not update any tracking state
		}
	}

	// REFDATA.SEQ_BUMP_NOT_BY_ONE: when the seq advances (active-set change),
	// it must increment by exactly 1 modulo 65536.
	// A bump occurs when the incoming seq is later than latestSeq.
	if s.seqEverSet && valid == 1 && isLaterSeq(seq, s.latestSeq) {
		expectedNext := uint16(s.latestSeq + 1) // wraps modulo 65536 via uint16 arithmetic
		if seq != expectedNext {
			st := core.Violation
			if dirty {
				st = core.Unverifiable
			}
			rs.e.Emit("REFDATA.SEQ_BUMP_NOT_BY_ONE", st, core.PortRefData, frameSeq, ch, 0,
				fmt.Sprintf("Manifest Seq bumped from %d to %d (expected %d)",
					s.latestSeq, seq, expectedNext))
		}
	}

	// REFDATA.COUNT_CHANGE_NO_SEQ_BUMP: if the seq is the same as previously
	// seen but the count changed, that is a violation.
	if s.prevSummarySet && valid == 1 && seq == s.prevSummarySeq && count != s.prevSummaryCount {
		st := core.Violation
		if dirty {
			st = core.Unverifiable
		}
		rs.e.Emit("REFDATA.COUNT_CHANGE_NO_SEQ_BUMP", st, core.PortRefData, frameSeq, ch, 0,
			fmt.Sprintf("Instrument Count changed (%d→%d) without Manifest Seq change (seq=%d)",
				s.prevSummaryCount, count, seq))
	}

	// MANIFEST.STATE_MACHINE: overall coherence check.
	// (a) Valid must be 0 or 1; any other value is incoherent — discard after emitting.
	// (b) A Valid=1 summary with count=0 while we had a non-empty set at this seq
	//     is incoherent (count can only go to zero via a seq bump).
	if valid > 1 {
		st := core.Violation
		if dirty {
			st = core.Unverifiable
		}
		rs.e.Emit("MANIFEST.STATE_MACHINE", st, core.PortRefData, frameSeq, ch, 0,
			fmt.Sprintf("ManifestSummary valid=%d not in {0,1}", valid))
		// Discard: an out-of-range Valid value must not mutate subscriber state.
		return
	} else if valid == 1 && count == 0 && s.hadNonEmptySet && seq == s.latestSeq {
		st := core.Violation
		if dirty {
			st = core.Unverifiable
		}
		rs.e.Emit("MANIFEST.STATE_MACHINE", st, core.PortRefData, frameSeq, ch, 0,
			fmt.Sprintf("Manifest Seq %d: count dropped to 0 without a seq bump (was non-empty)", seq))
	}

	// --- State transitions (verbatim from the supplement) ---

	if valid == 0 {
		// on ManifestSummary(valid=0): clear all state including tracking flags.
		// Clearing seqEverSet/hadNonEmptySet/setSnapshotSet ensures the next
		// valid=1 summary starts fresh without false positives from stale history.
		s.valid = false
		s.latestSeq = 0
		s.expectedCount = 0
		s.defs = make(map[uint32]defInfo)
		s.strikes = make(map[uint32]strikeState)
		s.prevSummarySet = false
		s.seqEverSet = false
		s.hadNonEmptySet = false
		s.setSnapshotSet = false
		// The cadence is between ManifestSummary messages (supplement §3), and a
		// Valid=0 summary is one — so the anchor advances here rather than being
		// cleared. Leaving it at the last Valid=1 measures a publisher's whole
		// invalid period as one gap the moment it resumes.
		s.lastManifestSendTS = sendTS
		s.lastManifestSendTSSet = true
		// everReady and firstSendTS are what this tool observed, not what the
		// publisher published, so a publisher flag does not erase them. The serving
		// period they describe is closed at the *start* of the next one, below.
		//
		// The definition cycle is about the active set, which is now gone.
		s.cycleStartSendTS = 0
		s.cycleStartSendTSSet = false
		s.defsSeenThisCycle = make(map[uint32]struct{})
		s.defFramesSeen = 0
		s.prevDefFrameTS = 0
		s.prevDefFrameTSSet = false
		return
	}

	// valid == 1 below.

	// A Valid=1 summary means the publisher is serving, so any session it ended is
	// over and cannot excuse a later Valid=0. Clear on EVERY Valid=1, not only one
	// that seeds or advances state: in steady state a summary does neither.
	//
	// Reaching here with a verdict outstanding means the instance went invalid and
	// came back, which settles it without waiting for end-of-run.
	if s.pendingValidZero != nil {
		rs.resolveValidZero(k, s.pendingValidZero, true)
		s.pendingValidZero = nil
	}
	// The mark and the verdicts are both keyed by instance, so another path's
	// Valid=1 does not clear this path's mark, and this path's mark does not excuse
	// another path's Valid=0.
	delete(rs.e.sessionEnd, k)
	// The channel-wide mark (see observeSessionEnd) is not this instance's alone.
	// It stays while another instance of the channel holds a verdict, so that
	// instance's shutdown is still decided on it.
	if !rs.validZeroPendingOn(ch) {
		delete(rs.e.sessionEnd, refdataKey{ch: ch})
	}

	// --- Task 15: REFDATA.MANIFEST_CADENCE ---
	// Check cadence between successive ManifestSummary messages.
	// Gate: only when ExpectManifestCadence is configured AND a prior summary was seen.
	if rs.e.cfg.ExpectManifestCadence > 0 && s.lastManifestSendTSSet && sendTS >= s.lastManifestSendTS {
		gap := time.Duration(sendTS-s.lastManifestSendTS) * time.Nanosecond
		if gap > rs.e.cfg.ExpectManifestCadence {
			st := core.Violation
			if dirty {
				st = core.Unverifiable
			}
			rs.e.Emit("REFDATA.MANIFEST_CADENCE", st, core.PortRefData, frameSeq, ch, 0,
				fmt.Sprintf("ManifestSummary gap %v exceeds --expect-manifest-cadence %v",
					gap, rs.e.cfg.ExpectManifestCadence))
		}
	}

	// --- REFDATA.DEFINITION_CYCLE_COVERAGE + REFDATA.NO_BURST_DEFINITIONS ---
	// The retransmission cycle is a TUMBLING window of ExpectDefinitionCycle
	// wall-time, decoupled from manifest arrival: it is closed only once a full
	// cycle has actually elapsed since it opened, then immediately reopened.
	// (Previously the cycle was reset on every ManifestSummary, so the window was
	// the inter-manifest gap; at spec cadence — manifests far more frequent than
	// the cycle — that gap never reached ExpectDefinitionCycle and the coverage
	// check was structurally dead. Manifests now only sample the elapsed time.)
	//
	// At close, every instrument in the frozen active set must have been
	// retransmitted at least once during the window. Gate on dirty.
	if rs.e.cfg.ExpectDefinitionCycle > 0 && s.cycleStartSendTSSet && sendTS >= s.cycleStartSendTS &&
		time.Duration(sendTS-s.cycleStartSendTS)*time.Nanosecond >= rs.e.cfg.ExpectDefinitionCycle {
		// Coverage/burst apply only once the active set is established; before that
		// this is the bootstrap window, not subject to pacing requirements.
		//
		// A closed cycle is one opportunity for each of these two rules, and both
		// account for it — including the bootstrap and complete-coverage cases, which
		// were silent and so left "the publisher paced every definition correctly"
		// looking identical to "the window never closed on an established set". See
		// engine/denominator.go.
		if !s.setSnapshotSet {
			for _, rule := range []string{"REFDATA.DEFINITION_CYCLE_COVERAGE", "REFDATA.NO_BURST_DEFINITIONS"} {
				rs.e.unverified(rule, core.ReasonColdStart, core.PortRefData, frameSeq, ch, 0,
					"cycle closed before the active definition set was established (bootstrap window)")
			}
		} else {
			// Coverage: every active def (from the frozen set snapshot) must have
			// been retransmitted at least once this cycle.  Using setSnapshot (not
			// just cardinality) detects the publisher retransmitting the right
			// count but the wrong instruments.
			coverageOK := false
			missing := 0
			for id := range s.setSnapshot {
				if _, seen := s.defsSeenThisCycle[id]; !seen {
					missing++
				}
			}
			if missing > 0 {
				st, reason := core.Violation, ""
				if dirty {
					st, reason = core.Unverifiable, core.ReasonLoss
				}
				rs.e.Emit("REFDATA.DEFINITION_CYCLE_COVERAGE", st, core.PortRefData, frameSeq, ch, 0,
					fmt.Sprintf("cycle window %v: %d/%d definitions not retransmitted",
						rs.e.cfg.ExpectDefinitionCycle, missing, len(s.setSnapshot)), reason)
			} else {
				coverageOK = true
				rs.e.passed("REFDATA.DEFINITION_CYCLE_COVERAGE", core.PortRefData, frameSeq, ch, 0,
					fmt.Sprintf("cycle window %v: all %d definitions retransmitted",
						rs.e.cfg.ExpectDefinitionCycle, len(s.setSnapshot)))
			}
			// Burst: only evaluated when coverage was complete this cycle; otherwise
			// the primary finding is coverage, not burst.
			switch {
			case !coverageOK:
				rs.e.unverified("REFDATA.NO_BURST_DEFINITIONS", core.ReasonSuperseded, core.PortRefData, frameSeq, ch, 0,
					"coverage was incomplete this cycle, which is the finding that matters; pacing is not judged on top of it")
			case s.expectedCount <= 1:
				rs.e.inapplicable("REFDATA.NO_BURST_DEFINITIONS", core.PortRefData, frameSeq, ch, 0,
					fmt.Sprintf("%d definition(s) in the active set: a single definition cannot be bursted", s.expectedCount))
			case s.defFramesSeen == 1:
				st, reason := core.Violation, ""
				if dirty {
					st, reason = core.Unverifiable, core.ReasonLoss
				}
				rs.e.Emit("REFDATA.NO_BURST_DEFINITIONS", st, core.PortRefData, frameSeq, ch, 0,
					fmt.Sprintf("all %d definitions emitted in a single frame (burst, not paced)",
						s.expectedCount), reason)
			default:
				rs.e.passed("REFDATA.NO_BURST_DEFINITIONS", core.PortRefData, frameSeq, ch, 0,
					fmt.Sprintf("%d definitions paced across %d frame(s)", s.expectedCount, s.defFramesSeen))
			}
		}
		// Reopen the next tumbling window starting now.
		s.cycleStartSendTS = sendTS
		s.defsSeenThisCycle = make(map[uint32]struct{})
		s.defFramesSeen = 0
		s.prevDefFrameTS = 0
		s.prevDefFrameTSSet = false
	}

	// A Valid=1 on an invalid channel that has already been observed opens a NEW
	// serving period. Judge the one that just ended and start a fresh observation
	// window, or the next period inherits the previous one's readiness and is
	// credited with the wall-clock time the channel spent invalid.
	if !s.valid && s.firstSendTSSet {
		rs.e.decideNeverReachesReady(k, s, frameSeq, true, false)
		s.everReady = false
		s.readySendTS = 0
		s.readySendTSSet = false
		s.firstSendTSSet = false
		s.lastServingSendTSSet = false
		s.lastRefdataSendTS = 0
		s.lastRefdataSendTSSet = false
		// The period that just decided is closed; the one opening here is a fresh
		// subscriber and gets its own window to reach ready.
		s.neverReadyDecided = false
	}

	// Update previous-summary tracking (for COUNT_CHANGE_NO_SEQ_BUMP).
	s.prevSummarySeq = seq
	s.prevSummaryCount = count
	s.prevSummarySet = true
	s.seqEverSet = true

	seqAdvanced := s.valid && isLaterSeq(seq, s.latestSeq)
	if !s.valid || isLaterSeq(seq, s.latestSeq) {
		// New or advancing seq: reset defs and update state.
		s.valid = true
		s.latestSeq = seq
		s.expectedCount = count
		s.defs = make(map[uint32]defInfo)
		// A seq bump also resets the set snapshot; new cycle may have a different set.
		s.setSnapshotSet = false
	}
	// If seq == latestSeq and state was already valid: no-op on state (idempotent).

	// --- timing trackers ---
	if !s.firstSendTSSet {
		s.firstSendTS = sendTS
		s.firstSendTSSet = true
	} else if seqAdvanced {
		// **A new Manifest Seq is a new serving period, so it gets a new deadline.**
		// The block above cleared `defs`, which restarts the collection; leaving
		// firstSendTS anchored at the period's first Valid=1 summary charged that fresh
		// collection to the original window, so a publisher that added an instrument
		// while the subscriber was still collecting was graded non-conformant on a must
		// rule. Repro that used to fail: window 2 s, seq bump at t=1.5 s, set complete
		// at t=2.5 s.
		//
		// Readiness resets with it: the channel is not ready for THIS period until the
		// new set completes, and the verdict is re-decided because the period it latched
		// is over.
		s.firstSendTS = sendTS
		s.lastRefdataSendTS = 0
		s.lastRefdataSendTSSet = false
		s.everReady = false
		s.readySendTS = 0
		s.readySendTSSet = false
		s.neverReadyDecided = false
	}
	s.lastManifestSendTS = sendTS
	s.lastManifestSendTSSet = true
	s.lastServingSendTS = sendTS
	s.lastServingSendTSSet = true
	// Open the (single) retransmission cycle on the first valid manifest. It then
	// tumbles every ExpectDefinitionCycle (closed/reopened in the block above),
	// rather than resetting on every manifest.
	if rs.e.cfg.ExpectDefinitionCycle > 0 && !s.cycleStartSendTSSet {
		s.cycleStartSendTS = sendTS
		s.cycleStartSendTSSet = true
		s.defsSeenThisCycle = make(map[uint32]struct{})
		s.defFramesSeen = 0
		s.prevDefFrameTS = 0
		s.prevDefFrameTSSet = false
	}
}

// validZeroPendingOn reports whether any instance of Channel ID ch holds an
// undecided REFDATA.VALID_FLAG_WHILE_SERVING verdict.
func (rs *refdataState) validZeroPendingOn(ch uint8) bool {
	for k, s := range rs.channels {
		if k.ch == ch && s.pendingValidZero != nil {
			return true
		}
	}
	return false
}

// resolveShutdownVerdicts decides every held Valid=0 verdict at end of run.
//
// It must run after Flush: a publisher emits EndOfSession and then stops, so
// nothing follows to push that last frame out of the reorder window, and before
// the drain the signal reads as absent rather than buffered.
func (rs *refdataState) resolveShutdownVerdicts() {
	for _, k := range rs.keys() {
		s := rs.channels[k]
		if s.pendingValidZero == nil {
			continue
		}
		rs.resolveValidZero(k, s.pendingValidZero, false)
		s.pendingValidZero = nil
	}
}

// resolveValidZero emits the REFDATA.VALID_FLAG_WHILE_SERVING verdict for one held
// Valid=0 summary. resumed is true when the publisher has since declared the
// channel valid again, which proves the drop was not the end of a session.
//
// Order matters. A witnessed EndOfSession settles it outright; everything below
// turns on the *absence* of one, which loss or an unwatched mktdata port can
// equally explain.
//
// The mark deliberately outranks resumed. Both are read on one instance, so
// "EndOfSession, Valid=0, Valid=1" is a publisher that ended its session and then
// started a new one, which the spec allows. Another path on the same Channel ID
// has its own mark and its own verdict, so its shutdown cannot excuse this
// instance's drop.
func (rs *refdataState) resolveValidZero(k refdataKey, ev *validZeroEvent, resumed bool) {
	const rule = "REFDATA.VALID_FLAG_WHILE_SERVING"
	ch := k.ch
	if rs.e.sessionEnded(k) {
		rs.e.passed(rule, core.PortRefData, ev.frameSeq, ch, 0,
			"ManifestSummary Valid=0 paired with EndOfSession on mktdata: the shutdown the spec mandates")
		return
	}
	if ev.dirty {
		rs.e.unverified(rule, core.ReasonLoss, core.PortRefData, ev.frameSeq, ch, 0,
			"ManifestSummary Valid=0 on a gapped refdata window")
		return
	}
	if resumed {
		rs.e.Emit(rule, core.Violation, core.PortRefData, ev.frameSeq, ch, 0,
			"ManifestSummary Valid=0 while subscriber has an established set, then Valid=1 again: service resumed, so this was not a session end")
		return
	}
	if !rs.e.mktdataObserved(ch) {
		rs.e.unverified(rule, core.ReasonBoundSubset, core.PortRefData, ev.frameSeq, ch, 0,
			"ManifestSummary Valid=0 with no mktdata observed on this channel, so a session end cannot be told from a mid-service drop")
		return
	}
	if rs.e.dirtyOn(core.PortMktData, ch) {
		rs.e.unverified(rule, core.ReasonLoss, core.PortRefData, ev.frameSeq, ch, 0,
			"ManifestSummary Valid=0 and no EndOfSession, but the mktdata window was gapped and could have carried it")
		return
	}
	rs.e.Emit(rule, core.Violation, core.PortRefData, ev.frameSeq, ch, 0,
		"ManifestSummary Valid=0 while subscriber has an established set, with no EndOfSession on mktdata")
}

// onInstrumentDef processes an InstrumentDefinition message.
//
// sendTS is the frame-level SendTS used for cycle tracking.
// dirty is true when the refdata port had a gap.
// defaultMethod and priceBound are feed-specific fields extracted by the caller;
// they are stored in defInfo for consumption by feed validators (e.g. Task 17).
//
// It reports whether the definition was accepted into the set. A definition that
// was discarded gives no opportunity to the rules that judge accepted definitions.
func (rs *refdataState) onInstrumentDef(k refdataKey, instrID uint32, manifestSeq uint16, defaultMethod, priceBound uint8, sendTS uint64, dirty bool, frameSeq uint64) bool {
	ch := k.ch
	s := rs.channel(k)

	if !s.valid {
		// No established state: silently discard.
		return false
	}

	// REFDATA.STALE_SEQ_TAG_AFTER_BUMP: after a bump, defs must carry the new seq.
	// A def tagged with any seq other than latestSeq is stale.
	if manifestSeq != s.latestSeq {
		st := core.Violation
		if dirty {
			st = core.Unverifiable
		}
		rs.e.Emit("REFDATA.STALE_SEQ_TAG_AFTER_BUMP", st, core.PortRefData, frameSeq, ch, instrID,
			fmt.Sprintf("InstrumentDef instrument=%d tagged with seq=%d, current seq=%d",
				instrID, manifestSeq, s.latestSeq))
		// Discard per the supplement: "definitions tagged with any other seq are discarded".
		return false
	}

	// REFDATA.SET_CHANGE_NO_SEQ_BUMP: if the set is frozen (ready() was true at
	// this seq) and a new instrument ID appears under the same seq, that is a
	// set membership change without a seq bump.
	if s.setSnapshotSet && s.setSnapshotSeq == manifestSeq {
		if _, known := s.setSnapshot[instrID]; !known {
			st := core.Violation
			if dirty {
				st = core.Unverifiable
			}
			rs.e.Emit("REFDATA.SET_CHANGE_NO_SEQ_BUMP", st, core.PortRefData, frameSeq, ch, instrID,
				fmt.Sprintf("InstrumentDef instrument=%d is new under seq=%d after set was established",
					instrID, manifestSeq))
		}
	}

	// State transition: accept the def (with per-instrument metadata).
	s.defs[instrID] = defInfo{
		defaultMethod: defaultMethod,
		priceBound:    priceBound,
	}

	// REFDATA.COUNT_VS_DISTINCT_DEFS: the number of distinct instrument IDs must
	// not exceed expected_count.  (Too many defs at this seq.)
	if uint32(len(s.defs)) > s.expectedCount {
		st := core.Violation
		if dirty {
			st = core.Unverifiable
		}
		rs.e.Emit("REFDATA.COUNT_VS_DISTINCT_DEFS", st, core.PortRefData, frameSeq, ch, instrID,
			fmt.Sprintf("distinct defs (%d) exceeds expected count (%d) at seq=%d",
				len(s.defs), s.expectedCount, manifestSeq))
	}

	// Freeze the set snapshot the first time ready() becomes true at this seq.
	if !s.setSnapshotSet && channelReady(s) {
		s.hadNonEmptySet = true
		s.setSnapshot = make(map[uint32]struct{}, len(s.defs))
		for id := range s.defs {
			s.setSnapshot[id] = struct{}{}
		}
		s.setSnapshotSeq = s.latestSeq
		s.setSnapshotSet = true
		// An instrument that left the published set takes its strike with it. A
		// later instrument that reuses the Instrument ID starts with no history.
		for id := range s.strikes {
			if _, in := s.defs[id]; !in {
				delete(s.strikes, id)
			}
		}
		// Task 15: record that this channel has ever become ready, and when — the
		// window NEVER_REACHES_READY grades is a deadline, so the moment is the
		// half that decides pass from violation.
		s.everReady = true
		if !s.readySendTSSet {
			s.readySendTS = sendTS
			s.readySendTSSet = true
		}
		// Task 18: notify the MBO per-instrument tracker gate of the new survivor
		// set so it can drop trackers for instruments removed by the seq bump.
		// Only trackers for this refdata channel are pruned.
		rs.notifyMBO(k, s.setSnapshot)
		// The snapshot cycle rules read the same set, and the moment each
		// instrument entered it.
		rs.e.snapCycleManifest(k, s.setSnapshot, s.setSnapshotSeq, sendTS)
	}

	// Task 15: track def retransmissions for DEFINITION_CYCLE_COVERAGE and
	// NO_BURST_DEFINITIONS.  Only track when a cycle is open and
	// ExpectDefinitionCycle is configured.
	if rs.e.cfg.ExpectDefinitionCycle > 0 && s.cycleStartSendTSSet {
		s.defsSeenThisCycle[instrID] = struct{}{}
		// Count distinct frame SendTS values carrying defs within this cycle.
		if !s.prevDefFrameTSSet || sendTS != s.prevDefFrameTS {
			s.defFramesSeen++
			s.prevDefFrameTS = sendTS
			s.prevDefFrameTSSet = true
		}
	}
	return true
}

// strikeAfter classifies what follows the InstrumentDefinition at msgs[i].
//
// A StrikeInterval that a structural rule rejects is strikeUnreadable, not
// strikeAbsent and not a strike: a wrong length (MSG.LENGTH_PER_TYPE), a
// different Instrument ID (STRIKE.FOLLOWS_DEFINITION), or any defect of
// STRIKE.FIELDS or STRIKE.INTERVAL_NOT_EMPTY. Read as "no strike", it reports the
// same defect a second time as a dropped strike. Read as a strike, it replaces the
// last valid state with one the publisher did not validly send.
func strikeAfter(feed core.Feed, schema uint8, msgs []wire.Message, i int, instrID uint32, wantLen uint8) strikeObs {
	if i+1 >= len(msgs) || msgs[i+1].Type != wire.TypeStrikeInterval {
		return strikeAbsent
	}
	next := msgs[i+1]
	if next.Length != wantLen || strikeInstrumentID(next) != instrID ||
		len(strikeDefects(feed, schema, next, &msgs[i])) > 0 {
		return strikeUnreadable
	}
	if strikePending(strikeBoundFlags(next)) {
		return strikeIsPending
	}
	return strikeIsFixed
}

// onDefinitionStrike judges the two strike continuity rules for one accepted
// InstrumentDefinition, and then records what it showed.
//
// Each accepted definition is one opportunity for each rule, and each rule
// reports exactly one finding for it (engine/denominator.go).
//
// The definition is compared with the last accepted definition of the same
// instrument only when that one carried the current Manifest Seq or the one
// before it. An instrument is in two successive sets only if the publisher kept
// it, so those two definitions describe one instrument. Across a wider distance
// the instrument can have left the set and its Instrument ID can name a new
// instrument: the set between them never completed, so nothing here saw it leave.
//
// A publisher can also remove an instrument and give its Instrument ID to a new
// instrument in one Manifest Seq change. No spec forbids that, and the ID is then
// in two successive sets. Symbol tells the two instruments apart: a definition
// with a different Symbol starts a new instrument, with no history.
func (rs *refdataState) onDefinitionStrike(k refdataKey, instrID uint32, symbol string, obs strikeObs, taints uint64, frameSeq uint64) {
	const (
		presence   = "STRIKE.PRESENCE_STABLE"
		staysFixed = "STRIKE.FIXED_STAYS_FIXED"
	)
	ch := k.ch
	s := rs.channel(k)
	prev, had := s.strikes[instrID]
	reused := had && prev.symbol != symbol
	if reused {
		had = false
	}

	if obs == strikeUnreadable {
		for _, rule := range []string{presence, staysFixed} {
			rs.e.unverified(rule, core.ReasonSuperseded, core.PortRefData, frameSeq, ch, instrID,
				"the StrikeInterval after this definition was already rejected by a structural rule")
		}
		return
	}
	present := obs != strikeAbsent
	comparable := had && (prev.seq == s.latestSeq || prev.seq == s.latestSeq-1)
	// A gap between the two definitions decides neither rule. It can hide a change
	// and its reversal, so equal ends do not prove a pass. It can hide the removal
	// of the instrument and the reuse of its ID, so different ends do not prove a
	// violation. Only a gap between them counts: an older gap was before the first
	// definition, and the comparison starts after it.
	gapped := comparable && prev.taints != taints

	violation := func(rule, detail string) {
		rs.e.Emit(rule, core.Violation, core.PortRefData, frameSeq, ch, instrID, detail)
	}
	lost := func(rule string) {
		rs.e.unverified(rule, core.ReasonLoss, core.PortRefData, frameSeq, ch, instrID,
			"a refdata datagram was lost between this definition and the last one of this instrument")
	}
	stale := func(rule string) {
		rs.e.unverified(rule, core.ReasonTransition, core.PortRefData, frameSeq, ch, instrID,
			fmt.Sprintf("last definition of this instrument was at Manifest Seq %d, now %d: the instrument may have left the set between them",
				prev.seq, s.latestSeq))
	}

	// STRIKE.PRESENCE_STABLE
	switch {
	case reused:
		rs.e.unverified(presence, core.ReasonColdStart, core.PortRefData, frameSeq, ch, instrID,
			"the Symbol differs from the last definition with this Instrument ID: a new instrument, nothing earlier to compare")
	case !had:
		rs.e.unverified(presence, core.ReasonColdStart, core.PortRefData, frameSeq, ch, instrID,
			"first definition seen for this instrument: adopted, nothing earlier to compare")
	case !comparable:
		stale(presence)
	case gapped:
		lost(presence)
	case prev.present == present:
		rs.e.passed(presence, core.PortRefData, frameSeq, ch, instrID,
			"the definition agrees with the one before it on whether a StrikeInterval follows")
	case prev.present:
		violation(presence, fmt.Sprintf(
			"InstrumentDef instrument=%d has no StrikeInterval after it, but its last definition carried one", instrID))
	default:
		violation(presence, fmt.Sprintf(
			"InstrumentDef instrument=%d carries a StrikeInterval, but its last definition carried none", instrID))
	}

	// STRIKE.FIXED_STAYS_FIXED
	switch {
	case !had || !prev.present || !prev.fixed:
		rs.e.inapplicable(staysFixed, core.PortRefData, frameSeq, ch, instrID,
			"the last definition of this instrument did not carry a fixed strike")
	case !comparable:
		stale(staysFixed)
	case gapped:
		lost(staysFixed)
	case !present:
		rs.e.unverified(staysFixed, core.ReasonSuperseded, core.PortRefData, frameSeq, ch, instrID,
			"the definition carries no StrikeInterval, which STRIKE.PRESENCE_STABLE reports")
	case obs == strikeIsFixed:
		rs.e.passed(staysFixed, core.PortRefData, frameSeq, ch, instrID, "the strike is still fixed")
	default:
		violation(staysFixed, fmt.Sprintf(
			"StrikeInterval instrument=%d is pending, but the one before it was fixed", instrID))
	}

	s.strikes[instrID] = strikeState{present: present, fixed: obs == strikeIsFixed, seq: s.latestSeq, taints: taints, symbol: symbol}
}

// --- Engine integration ---

// processRefdataFrame is called from Engine.classify for frames arriving on
// PortRefData.  It handles the reset-era detection, then routes ManifestSummary
// (0x07) and InstrumentDefinition (0x02) messages to the state machine.
func (e *Engine) processRefdataFrame(f *wire.Frame, pt *portTracker) {
	if e.refdata == nil {
		e.refdata = newRefdataState(e)
	}

	// Detect an era change (Reset Count change → discard that channel's state).
	// Reset Count belongs to the channel instance — (source address, Channel ID,
	// destination port) — so it is tracked on that instance's tracker and resets
	// only its own channel. Tracked per port instead, two publishers on one port
	// read as an era flip on every alternation, and each flip erases both paths'
	// definition sets: the sets never survive to ready(), and the discard is
	// silent because onInstrumentDef drops definitions on an invalid channel
	// without a finding.
	ch := f.Header.ChannelID
	k := refdataKey{src: pt.src, ch: ch}
	if !pt.refdataEraSeeded {
		// Seed on this instance's first refdata datagram (any Reset Count is valid).
		pt.refdataEra = f.Header.ResetCount
		pt.refdataEraSeeded = true
	} else if f.Header.ResetCount != pt.refdataEra {
		pt.refdataEra = f.Header.ResetCount
		e.refdata.onResetChannel(k)
	}

	dirty := pt.dirtyWindow
	sendTS := f.Header.SendTS
	frameSeq := f.Header.Sequence

	for i, m := range f.Messages {
		switch m.Type {
		case wire.TypeManifest:
			valid, seq, count := manifestFields(m)
			e.refdata.onManifestSummary(k, valid, seq, count, sendTS, dirty, frameSeq)

		case wire.TypeInstrumentDef:
			instrID, manifestSeq, defaultMethod, priceBound, ok := instrDefAllFields(e.cfg.Feed, f.Header.SchemaVersion, m)
			if !ok {
				// No layout for this (feed, schema), or the body is short. The frame
				// already raised FRAME.SCHEMA_VERSION or MSG.LENGTH_PER_TYPE; reading
				// on would grade zero values as published data.
				continue
			}
			accepted := e.refdata.onInstrumentDef(k, instrID, manifestSeq, defaultMethod, priceBound, sendTS, dirty, frameSeq)
			if accepted {
				if src, ok := instrDefSourceID(e.cfg.Feed, f.Header.SchemaVersion, m); ok {
					e.refdata.setDefSource(k, instrID, src)
				}
			}
			// StrikeInterval has no case of its own: the supplement reads it only as
			// the message after an accepted definition.
			if accepted && carriesStrikeInterval(e.cfg.Feed, f.Header.SchemaVersion) {
				wantLen := expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, wire.TypeStrikeInterval)
				obs := strikeAfter(e.cfg.Feed, f.Header.SchemaVersion, f.Messages, i, instrID, wantLen)
				// ok discarded: instrDefAllFields above already proved the layout and
				// the canonical length, which is all instrDefSymbol checks.
				symbol, _ := instrDefSymbol(e.cfg.Feed, f.Header.SchemaVersion, m)
				e.refdata.onDefinitionStrike(k, instrID, symbol, obs, pt.taints, frameSeq)
			}
		}
	}

	// REFDATA.NEVER_REACHES_READY decides here rather than only at EndRun, so the
	// rule is reachable in a process that never exits (#50). Terminal verdicts only;
	// see decideNeverReachesReady.
	//
	// Look the channel up rather than channel(ch), which creates the entry: a refdata
	// datagram carrying neither a ManifestSummary nor an InstrumentDefinition would
	// otherwise materialize state for a channel that has no reference data at all —
	// a runt decoding to the all-zero header, or a Heartbeat — and EndRun would then
	// report a cold-start Unverified for it.
	if s, ok := e.refdata.channels[k]; ok {
		// Advances the clock the window closes on — see lastRefdataSendTS — but only
		// while the channel is SERVING. A definition or a heartbeat past the deadline is
		// proof the deadline passed; a datagram sent while `Valid = 0` is not, because
		// the serving period ended at the last Valid=1 summary and charging it with the
		// invalid stretch is the bug the firstSendTS/lastServingSendTS split exists to
		// avoid — a publisher that keeps its cadence while invalid would turn a 2 s
		// period into a minute-long one and earn a violation on a must rule.
		if s.valid && (!s.lastRefdataSendTSSet || f.Header.SendTS > s.lastRefdataSendTS) {
			s.lastRefdataSendTS = f.Header.SendTS
			s.lastRefdataSendTSSet = true
		}
		e.decideNeverReachesReady(k, s, f.Header.Sequence, false, false)
	}
}
