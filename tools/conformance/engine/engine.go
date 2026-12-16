package engine

import (
	"fmt"
	"maps"
	"math"
	"net/netip"
	"slices"
	"time"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/report"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
)

// envelopeRules keep their severity even under an unknown (unsupported) schema
// version, because the spec guarantees their layout is schema-stable.
var envelopeRules = map[string]bool{
	"FRAME.MAGIC_MISMATCH":     true,
	"FRAME.SCHEMA_VERSION":     true,
	"FRAME.MSG_COUNT_RANGE":    true,
	"FRAME.LENGTH_CONSISTENCY": true,
}

// Engine drives per-frame conformance checking. Construct with New; call Process
// for each decoded frame; call Flush then EndRun before reading results.
type Engine struct {
	cfg              Config
	rep              report.Reporter
	curUnknownSchema bool
	// curSrc is the publisher whose datagram is in front of the engine, read by emit for
	// instance-scoped rules. It follows curUnknownSchema's shape deliberately: the
	// alternative is threading an address through ~140 Emit call sites, nearly all
	// of which are rules that must NOT carry one.
	//
	// Written in two places, and both are needed. Process sets it on entry, because it
	// emits before the datagram is classified. classify sets it from the tracker it is
	// handed, because Flush drains buffers with no caller holding an address at all.
	//
	// Cleared by EndRun, whose checks have no datagram in front of them. The
	// market-by-order checks among them visit each (source IP address, Channel ID)
	// and set curSrc to its address while they emit (eachMBOInstance), because their
	// rules judge one publisher. The other EndRun checks run over channel state and
	// emit channel-scoped rules; clearing curSrc means a rule that later moves into
	// those paths reads no address rather than the last one classify left behind.
	curSrc netip.Addr
	// noEvidence is true while a verdict that no single datagram decided is emitted
	// (withoutEvidence). Its findings carry no era, so the rule report places them
	// on their publisher with no sequence range.
	noEvidence bool
	// curEraOrderID and curEraPos name the era of the datagram that classify is
	// handling: the era order of its channel instance and the ordinal of the era in
	// it. classify sets them from the tracker, which holds the old era while it
	// drains old-era datagrams. See mboStraggler.
	curEraOrderID uint64
	curEraPos     uint64
	// mbpStale is true while classify handles a market-by-price datagram of an
	// era that its channel instance has already left (mbpObserveEra sets it).
	// mbpStragglers holds, per channel, the straggler state those datagrams are
	// graded against. See withMBPEra.
	mbpStale      bool
	mbpStragglers map[uint8]*mbpStraggler
	// mbpHeld holds the market-by-price reconstruction mismatches that wait for
	// the mktdata series to reach their Anchor Seq. See mbpHeldMismatch.
	mbpHeld []mbpHeldMismatch
	now     func() time.Time
	// reorder buffers and seq trackers, one per channel instance — per (source
	// address, port, channel). Sequencing keys on the instance and never on the
	// channel (GLOSSARY.md): two publishers may serve one channel on one group and
	// one port, each advancing its own sequence space, and merging their series
	// reads as continuous loss on every alternation.
	ports map[instanceKey]*portTracker
	// seenCounter stamps trackers for eviction order; see instanceTrack.
	seenCounter uint64
	// refdata holds the reference-data set-state machine (Task 14 + 15).
	// Lazily initialized on the first PortRefData frame.
	refdata *refdataState
	// mbos holds the market-by-order state of each channel instance, keyed like the
	// refdata state: (source IP address, Channel ID). Each instance mints its own
	// Per-Instrument Seq, Snapshot ID, Anchor Seq and Reset Count, and its order
	// flow is its own, so a subscriber MUST NOT apply two instances' messages to one
	// state (market-by-order/spec.md, "Redundant Channel Instances"). selectMBO
	// creates an entry on the first MBO datagram of the instance.
	mbos map[refdataKey]*mboState
	// mbo is the state of the instance in front of the engine. It is per-datagram
	// context, like curSrc: selectMBO sets it for each MBO datagram, and the end-of-run
	// checks set it for each instance they visit (eachMBOInstance).
	mbo *mboState
	// Market-by-price consumer state; lazily initialised by ensureMBP.
	mbp *mbpState
	// sessionEnd holds the channel instances that have announced EndOfSession on
	// mktdata, keyed like the refdata state: (source IP address, Channel ID). The
	// refdata state machine reads it to tell the shutdown ManifestSummary the spec
	// mandates from a mid-service Valid drop; see resolveValidZero.
	sessionEnd map[refdataKey]struct{}
	// captureLossEpoch counts the admissions ObserveCaptureLoss has taken. A
	// series that carries a stale value has had a drop admitted since its last
	// message and so has one gap the drop can account for; one that carries the
	// current value has already been given it. It is a counter rather than a flag
	// because the excuse is per series and the series are not enumerable when the
	// admission arrives — see ObserveCaptureLoss.
	captureLossEpoch uint64
	// curCaptureEpoch is the frame-being-classified's stamped epoch, the same
	// per-frame context curUnknownSchema is. The per-instrument rules read it
	// rather than captureLossEpoch: they run inside classify, where the engine's
	// own counter may already have moved on for frames still in the buffer.
	curCaptureEpoch uint64
	// mktdataGaps counts, per channel, the market-data datagrams of any instance
	// of the channel found missing or damaged as they are classified: a forward
	// gap in the Sequence Number series, and a datagram truncated in transit,
	// which keeps its Sequence Number but loses deltas. It advances in
	// classification order.
	//
	// mktdataDropped counts, per channel, the market-data datagrams dropped at
	// arrival: buffered datagrams lost with an evicted instance.
	// mktdataDroppedAny counts the datagrams too short to name their channel,
	// which may belong to any channel, as taintPortWide treats them. Both advance
	// at arrival, so each datagram carries their sum as it stood when it arrived
	// (intakeTuple.mktdataDropped) and is judged against that, the way
	// captureEpoch is. curMktdataDropped is that value for the datagram in front
	// of the engine.
	//
	// The market-by-price density rule reads these loss counters to tell
	// transport loss from a publisher's skip; see mbpDensityStatus.
	mktdataGaps       map[uint8]uint64
	mktdataDropped    map[uint8]uint64
	mktdataDroppedAny uint64
	curMktdataDropped uint64
	// eraCounts numbers the eras of each channel instance, for Finding.EraIndex.
	// It is apart from the trackers on purpose: a tracker that is evicted and
	// comes back starts a fresh series, and its era ordinal (eraPos) restarts and
	// is shared with the other ports of the source IP address and Channel ID. A
	// reader that counts the eras of one instance needs a count that does
	// neither. Bounded by maxEraCounts; see noteEra.
	eraCounts map[instanceKey]*eraCount
	// snapCycleSets holds the published set that the snapshot cycle rules read,
	// for each refdata instance (source IP address, Channel ID), as the
	// reference-data state keys it. snapCycleLatest names, per channel, the
	// instance that froze a set last: an address that sends no refdata reads it.
	// See snapCycleManifest and snapCycleSetFor.
	snapCycleSets   map[refdataKey]*snapCycleSetState
	snapCycleLatest map[uint8]refdataKey
	// snapClocks holds, per publisher (source IP address, Channel ID), the Send
	// Timestamp range of its datagrams on all ports in each era. It is the
	// window of the snapshot cycle rules. See snapCycleTouch.
	snapClocks map[refdataKey]*snapClock
	// snapResets holds, per publisher (source IP address, Channel ID), the
	// InstrumentResets of its current era whose recovery snapshot has not been
	// judged. See snapCycleReset.
	snapResets map[refdataKey]*snapResetState
	// snapPass holds the observed pass time of each snapshot-port channel
	// instance, for the rule report. See SnapshotPasses.
	snapPass map[instanceKey]*passSampler
}

// eraCount is the era count of one channel instance: the era it last saw, by
// Reset Count and by the tracker's own ordinal, and the count of that era.
type eraCount struct {
	resetCount uint8
	orderID    uint64 // the eraOrder that pos is an ordinal of
	pos        uint64
	index      uint64
}

// maxEraCounts bounds eraCounts. Past it, an instance the engine has not counted
// yet gets no era index, and its findings say so (EraIndex 0) rather than carry
// a number that does not count its eras.
const maxEraCounts = 16384

// New constructs an Engine with the given config and reporter.
func New(cfg Config, rep report.Reporter) *Engine {
	if cfg.ReorderWindow <= 0 {
		cfg.ReorderWindow = 8
	}
	return &Engine{
		cfg:            cfg,
		rep:            rep,
		now:            time.Now,
		ports:          make(map[instanceKey]*portTracker),
		sessionEnd:     make(map[refdataKey]struct{}),
		eraCounts:      make(map[instanceKey]*eraCount),
		mktdataGaps:    make(map[uint8]uint64),
		mktdataDropped: make(map[uint8]uint64),
	}
}

// MagicFor returns the expected frame magic for the given feed.
func MagicFor(feed core.Feed) uint16 {
	switch feed {
	case core.FeedTOB:
		return wire.MagicTOB
	case core.FeedMidpoint:
		return wire.MagicMid
	case core.FeedMBP:
		return wire.MagicMBP
	default: // FeedMBO
		return wire.MagicMBO
	}
}

// beginFrame marks whether this frame's schema is one we implement, which gates
// the downgrade of version-specific rules in Emit.
//
// The test is membership in wire.SupportedSchemas, not an ordering comparison.
// Ordering used to stand in for "can we decode this", back when this validator
// implemented exactly one schema per feed and any higher one was necessarily
// unimplemented. Multi-schema decode support answers that question directly, so
// membership is the right test now, and ordering never really was — it just
// happened to agree with membership for a single-element set.
//
// Schema 1 is in the supported set for every feed, so it is no longer unknown:
// nothing downgrades for it, the same outcome as before this feature, but
// because we decode it, not as a side effect of a numeric comparison. Schema 2
// is unsupported but not numerically higher than 3, so the old > test would
// have graded a schema-2 stream at full severity through schema-3 offsets it
// does not match — exactly the false-alarm failure mode a fleet validator must
// not introduce. Membership downgrades it like any other unsupported version.
// FRAME.SCHEMA_VERSION is an envelope rule, so the actionable finding for an
// unsupported schema is present at full severity either way.
func (e *Engine) beginFrame(schemaVersion uint8) {
	e.curUnknownSchema = !wire.SchemaSupported(MagicFor(e.cfg.Feed), schemaVersion)
}

// Emit resolves severity from the registry, applying two downgrades:
//   - Conditional must* rules downgrade unless their --expect-* config is set.
//   - Under an unknown (unsupported) schema version, non-envelope checks downgrade.
//
// port and seq are the logical port and frame sequence number of the frame being
// classified; they are recorded on the Finding for logging and debugging.
// reason is an optional core.Reason* value used for the unverifiable_total
// Prometheus label; at most one is used. Prefer the passed/unverified/inapplicable
// helpers in denominator.go, which pick the status and reason together.
func (e *Engine) Emit(ruleID string, st core.Status, port core.Port, seq uint64, ch uint8, inst uint32, detail string, reason ...string) {
	e.emit(ruleID, st, port, seq, ch, inst, false, detail, reason...)
}

// emitNoInstrument is Emit for a finding whose subject carries no Instrument ID —
// see core.Finding.NoInstrumentID.
func (e *Engine) emitNoInstrument(ruleID string, st core.Status, port core.Port, seq uint64, ch uint8, detail string, reason ...string) {
	e.emit(ruleID, st, port, seq, ch, 0, true, detail, reason...)
}

func (e *Engine) emit(ruleID string, st core.Status, port core.Port, seq uint64, ch uint8, inst uint32, noInst bool, detail string, reason ...string) {
	var rsn string
	if len(reason) > 0 {
		rsn = reason[0]
	}
	e.emitReason(ruleID, st, port, seq, ch, inst, noInst, detail, rsn, false)
}

// emitOwnReason emits a finding whose reason the rule has already resolved, so
// emit does not rename its `loss` to `capture_loss`. The market-by-price density
// rule tells the two apart per instrument (mbpDensityStatus). The channel-wide
// captureDirty flag can still be set by another instance of the channel, and
// would point an operator at the recorder for loss the network caused.
func (e *Engine) emitOwnReason(ruleID string, st core.Status, port core.Port, seq uint64, ch uint8, inst uint32, detail, reason string) {
	e.emitReason(ruleID, st, port, seq, ch, inst, false, detail, reason, true)
}

func (e *Engine) emitReason(ruleID string, st core.Status, port core.Port, seq uint64, ch uint8, inst uint32, noInst bool, detail, rsn string, ownReason bool) {
	meta, ok := core.Lookup(ruleID)
	if !ok {
		panic("unknown rule id: " + ruleID)
	}
	sev := meta.Severity
	downgrade := func() {
		sev = core.Info
		if st == core.Violation {
			st = core.NA
		}
	}
	if meta.Conditional && !e.cfg.Configured(ruleID) {
		downgrade()
	}
	if e.curUnknownSchema && !envelopeRules[ruleID] {
		downgrade()
	}
	// Name the owner of the loss. Every gated rule reports ReasonLoss for "a
	// datagram that could have carried what I needed is missing", and on a replay
	// that datagram may be one the recorder admits it never wrote (see
	// ObserveCaptureLoss). The distinction is not cosmetic: `loss` sends an
	// operator to the network and `capture_loss` sends them to the recorder, and
	// the rules cannot each make the call — the taint is on the window, not on the
	// individual gap. Substituting here, at the one point every finding passes
	// through, keeps that knowledge in one place.
	if !ownReason && st == core.Unverifiable && rsn == core.ReasonLoss && e.captureDirtyOn(port, ch) {
		rsn = core.ReasonCaptureLoss
	}
	// The address travels only for rules whose subject IS one path's view of the
	// channel. meta is the catalog's own answer, so a rule changes scope by moving
	// in the registry and not by being emitted from somewhere new.
	var src netip.Addr
	if meta.State.InstanceScoped() {
		src = e.curSrc
	}
	// The engine reads the era of seq from the tracker of the instance the finding
	// names, at the moment it is emitted. It does not read the era from the
	// datagram in front of the engine: Process classifies the old era's buffered
	// items before it advances the era, and it emits FRAME.MKTDATA_SEQ_START after
	// the advance. In both cases the tracker holds the era that seq belongs to.
	var era uint8
	var eraIndex uint64
	var eraKnown bool
	if src.IsValid() && !e.noEvidence {
		key := instanceKey{src: src, port: port, ch: ch}
		if pt, ok := e.ports[key]; ok && pt.eraInitialized {
			era, eraKnown = pt.era, true
			eraIndex = e.noteEra(key, pt)
		}
	}
	e.rep.Record(core.Finding{RuleID: ruleID, Severity: sev, Status: st, Feed: e.cfg.Feed,
		Port: port, SourceAddr: src, Seq: seq, ResetCount: era, ResetCountKnown: eraKnown, EraIndex: eraIndex,
		ChannelID: ch, InstrumentID: inst, NoInstrumentID: noInst, Detail: detail, Reason: rsn,
		At: e.now()})
}

// maxChannelInstances bounds the tracker map. The source address is part of the
// key and is not under our control: an any-source join accepts datagrams from
// any sender, and a publisher's address is a tunnel lease that gets reassigned
// under a live host. The cap is far above any real deployment (two arms × three
// ports × the 256 channels a u8 allows is 1,536) so only a pathological sender
// reaches it.
//
// Reaching it is not free. dirtyOn scans the map and the channel gates consult it
// several times per message, so a sender that fills the map makes every message
// pay a handful of 4,096-entry scans and every new instance one eviction scan:
// throughput degrades linearly with the flood, while no result changes. A dirty
// count keyed (port, channel) would keep the scans flat and is deliberately not
// here — it denormalises the one flag whose bookkeeping both false-Must bugs above
// came from, and a stale count is either a stuck gate (everything Unverifiable) or
// a cleared one (a Must the publisher never earned). Worth building when a real
// deployment approaches the cap, with the count as the state itself rather than a
// cache of it.
const maxChannelInstances = 4096

// instanceTrack returns (or lazily creates) the tracker for one channel instance.
//
// A first datagram from an unseen source opens a fresh series: no last sequence,
// no era, a clean window. That is the point — an address change (a reassigned
// lease, a redeployed publisher) must read as a new instance and stay silent,
// never as a gap or a backward jump in the old one.
func (e *Engine) instanceTrack(src netip.Addr, port core.Port, ch uint8) *portTracker {
	key := instanceKey{src: src, port: port, ch: ch}
	pt, ok := e.ports[key]
	if !ok {
		if len(e.ports) >= maxChannelInstances {
			e.evictOldestInstance()
		}
		pt = newPortTracker(e.cfg.ReorderWindow)
		pt.src = src
		// The Reset Count is shared across the three ports of the channel, so the
		// arrival order of its eras is too. A port that opens after its siblings
		// takes theirs.
		for _, p := range []core.Port{core.PortMktData, core.PortRefData, core.PortSnapshot} {
			if sib, ok := e.ports[instanceKey{src: src, port: p, ch: ch}]; ok {
				pt.order = sib.order
				break
			}
		}
		e.ports[key] = pt
	}
	e.seenCounter++
	pt.lastSeen = e.seenCounter
	return pt
}

// evictOldestInstance drops the least-recently-seen instance to keep the map at
// its cap. Anything still buffered for it is accounted as transport loss rather
// than dropped quietly, the same as a quarantined straggler: it was received and
// never judged. If the instance returns it starts a fresh series, silently.
func (e *Engine) evictOldestInstance() {
	var oldest instanceKey
	var oldestPT *portTracker
	for k, pt := range e.ports {
		if oldestPT == nil || pt.lastSeen < oldestPT.lastSeen {
			oldest, oldestPT = k, pt
		}
	}
	if oldestPT == nil {
		return
	}
	// The refdata set-state machine of the instance goes with its tracker, so that
	// the cap bounds it too. It goes first, while the tracker's loss state and
	// buffer still exist for the verdicts it decides.
	if oldest.port == core.PortRefData && e.refdata != nil {
		e.refdata.drop(refdataKey{src: oldest.src, ch: oldest.ch})
	}
	// The snapshot cycle state goes with the tracker too. Its open tails are
	// reported now, as unverifiable: the buffer is discarded, not classified.
	if oldest.port == core.PortSnapshot && oldestPT.snapCycle != nil {
		prev := e.curSrc
		e.curSrc = oldest.src
		e.snapCycleClose(oldestPT, oldest.ch, true)
		e.curSrc = prev
	}
	dropped := false
	for range oldestPT.drainAll() {
		e.rep.TransportLoss(oldest.port, oldest.src, 0)
		dropped = true
	}
	if dropped && oldest.port == core.PortMktData {
		e.mktdataDropped[oldest.ch]++
	}
	delete(e.ports, oldest)
	// The MBO state of the instance spans its three ports, so it goes with the last
	// of them. The cap then bounds it too.
	for _, p := range []core.Port{core.PortMktData, core.PortRefData, core.PortSnapshot} {
		if _, ok := e.ports[instanceKey{src: oldest.src, port: p, ch: oldest.ch}]; ok {
			return
		}
	}
	e.dropMBO(refdataKey{src: oldest.src, ch: oldest.ch})
}

// dropMBO removes the MBO state of an instance that the engine stops tracking (see
// evictOldestInstance). **Eviction is not end of run.** The instance can still be
// sending, and its reorder buffers were discarded, so a verdict that turns on the
// absence of a datagram cannot be a Violation. The open snapshot groups and the
// awaited recovery snapshots of the instance are reported Unverifiable, reason
// truncated, so that their opportunities are not lost. refdataState.drop does the
// same for the refdata verdicts.
func (e *Engine) dropMBO(k refdataKey) {
	s, ok := e.mbos[k]
	if !ok {
		return
	}
	prevSrc, prevMBO := e.curSrc, e.mbo
	e.curSrc = k.src
	// The instance's state and, if it has one, the state of its stragglers. The
	// verdicts carry no evidence: dropMBO runs after the last tracker of the
	// instance is gone, so no era is known, and the rule report places them on
	// their publisher with no sequence range. Their Sequence Number is still the
	// datagram they are about, for the log.
	for _, st := range []*mboState{s, s.straggler} {
		if st == nil {
			continue
		}
		e.mbo = st
		for _, ch := range slices.Sorted(maps.Keys(st.openSnaps)) {
			if open := st.openSnaps[ch]; open != nil {
				e.unverified("SNAP.BEGIN_ORDER_END_GROUPING", core.ReasonTruncated, core.PortSnapshot, open.lastSnapPortSeq, ch, open.instrID,
					fmt.Sprintf("instrument %d: snapshot id %d was still open when the tracker map evicted the instance",
						open.instrID, open.snapshotID))
			}
		}
		for _, key := range sortedTrackerKeys(st.trackers) {
			if dt := st.trackers[key]; dt.awaitingRecovery {
				e.unverified("RESET.SNAPSHOT_FOLLOWS", core.ReasonTruncated, core.PortMktData, dt.resetFrameSeq, key.channelID, key.instrumentID,
					fmt.Sprintf("instrument %d: the tracker map evicted the instance before a recovery snapshot for the InstrumentReset (anchor seq %d)",
						key.instrumentID, dt.awaitingRecoveryAnchor))
			}
		}
	}
	if prevMBO == s || (prevMBO != nil && prevMBO == s.straggler) {
		prevMBO = nil
	}
	e.curSrc, e.mbo = prevSrc, prevMBO
	delete(e.mbos, k)
}

// instancesOn lists the instances observed on a port, ordered by channel then
// source, so the callers that iterate a whole port do so deterministically (F3).
func (e *Engine) instancesOn(port core.Port) []instanceKey {
	var keys []instanceKey
	for k := range e.ports {
		if k.port == port {
			keys = append(keys, k)
		}
	}
	slices.SortFunc(keys, func(a, b instanceKey) int {
		if a.ch != b.ch {
			return int(a.ch) - int(b.ch)
		}
		return a.src.Compare(b.src)
	})
	return keys
}

// dirtyOn reports whether any instance of this (port, channel) has a tainted
// verifiability window.
//
// The OR across instances is deliberate and is the counterpart of what is NOT
// rescoped: the market-by-price per-instrument and book state stay keyed by
// channel, so the state a gated rule judges is fed by every instance of that
// channel and any one of them losing datagrams can explain an anomaly in it. (The
// reference-data and market-by-order state is keyed by instance, and those rules
// read their own instance's window: see refdataDirty and instanceGapless.)
// Gating per instance there would report a Violation the loss could account for.
// HEARTBEAT.CADENCE is the exception and gates on its own instance's window,
// because its baseline is per instance too.
func (e *Engine) dirtyOn(port core.Port, ch uint8) bool {
	for k, pt := range e.ports {
		if k.port == port && k.ch == ch && pt.dirtyWindow {
			return true
		}
	}
	return false
}

// taintOn marks every instance of one channel on one port unverifiable for the
// rest of its era. It is the write counterpart of dirtyOn and has to match it:
// every reader ORs across the channel's instances, so a taint written under one
// exact source address is a taint no reader is looking for when the channel's
// series sits under another one — and nothing about a channel keeps its ports on
// one address. The lease this keying exists for is enough on its own: the mktdata
// series moves to a reassigned address while the lower-rate snapshot series is
// still keyed under the old one (F2).
func (e *Engine) taintOn(port core.Port, ch uint8) {
	for k, pt := range e.ports {
		if k.port == port && k.ch == ch {
			pt.taint()
		}
	}
}

// taintPortWide marks every instance on a port unverifiable for the rest of its
// era. It is what a transport finding calls for, because a transport finding is
// the one case where the channel the datagram belonged to is unknowable:
// wire.Decode returns an all-zero header for a datagram shorter than the frame
// header (wire/decode.go), so the frame carrying the finding names channel 0 and
// in truth names no channel at all. Tainting that frame's own instance writes the
// taint on a phantom instance while dirtyOn — which ORs across the real channel —
// stays clean, and the truncated snapshot that dropped trailing SnapshotOrders is
// then graded as a publisher Violation on two Must rules (F1).
//
// Port-wide is what the one-tracker-per-port state did before frame state was
// keyed per instance, and it is the safe direction: the cost of tainting an
// instance the corruption did not touch is a rule that grades Unverifiable
// instead of pass, never a violation the publisher did not commit.
func (e *Engine) taintPortWide(port core.Port) {
	for k, pt := range e.ports {
		if k.port == port {
			pt.taint()
		}
	}
}

// ObserveCaptureLoss records datagrams the *capture* admits it failed to record
// before the datagram about to be processed — pcapng's epb_dropcount, which is
// the only place an archive says what it is missing.
//
// **Why it taints everything.** The recorder drops at its interface: what it
// lost was never parsed, so its channel, its source address and even its
// destination port are unknowable. Marking only the instance whose datagram
// carried the admission would leave every other series reading a
// capture-inflicted gap as the publisher's, which is precisely the error the
// archive format was chosen to prevent — one lost datagram breaks the
// per-instrument sequence chain of every instrument it carried, so the
// misattribution amplifies rather than staying proportional. The direction is
// the safe one taintPortWide already takes: the cost of tainting a series the
// drop did not touch is a rule that grades Unverifiable instead of pass, never a
// Violation the publisher did not commit.
//
// An instance first seen *after* the drop is deliberately not tainted. It seeds
// its own sequence baseline from its first datagram, so loss that precedes it
// declares no gap and is already reported as a mid-stream join (cold_start).
//
// **What it does not do is last.** A drop can account for the first gap each
// series shows after it and for nothing beyond that, so the two things it sets
// have bounded lifetimes rather than running to the end of the era:
// captureDirty, which names the owner of a gap, is spent on the next frame
// classified on its series (classify), and captureLossEpoch, which is what the
// per-instrument density rule consults, is spent per instrument on that
// instrument's next observed step (checkMBPSeq). Without those bounds one
// admitted drop silences a MUST rule for the rest of the segment and relabels
// every later network gap as the recorder's, which sends an operator to the
// wrong machine.
func (e *Engine) ObserveCaptureLoss(n uint64) {
	if n == 0 {
		return
	}
	e.captureLossEpoch++
	for _, pt := range e.ports {
		pt.taint()
		pt.captureDirty = true
	}
	// A snapshot group in flight is not touched here, and cannot be: the reorder
	// buffer means the group may not have been opened yet when its own loss is
	// admitted. It reads the counter above against the epoch it opened at
	// instead — see captureLossSince.
}

// captureLossSince reports whether the capture has admitted a drop since a
// window opened at the given epoch.
//
// The counterpart of the per-frame comparison in classify, for a window that is
// not a frame: an unclosed snapshot group at end of run has no next frame to be
// judged against, and the drop that cost it its SnapshotEnd may have been
// admitted after the last datagram the run yielded. Comparing epochs at the
// point of judgement rather than tainting the group when the drop arrives is
// what makes it work through the reorder buffer, which can open the group after
// the admission that concerns it.
func (e *Engine) captureLossSince(epoch uint64) bool {
	return e.captureLossEpoch != epoch
}

// captureDirtyOn reports whether any instance of this (port, channel) has a
// window that admitted capture loss. It ORs across the channel's instances for
// the same reason dirtyOn does, and is read only to label a finding's cause.
func (e *Engine) captureDirtyOn(port core.Port, ch uint8) bool {
	for k, pt := range e.ports {
		if k.port == port && k.ch == ch && pt.captureDirty {
			return true
		}
	}
	return false
}

// mktdataPending reports whether the mktdata reorder buffer of the channel instance in
// front of the engine still holds unclassified datagrams. Cross-port snapshot checks that
// compare a snapshot against mktdata-derived state (SNAP.ANCHOR_IS_MKTDATA_SEQ,
// SNAP.LAST_INSTRUMENT_SEQ_CONSISTENT_WITH_DELTAS) must downgrade to Unverifiable when
// this is true, even on a gapless channel: a still-buffered mktdata datagram could carry
// the anchor seq or the deltas up to K, so the current mktdata state is not yet
// as-of-anchor (F3). Only the instance's own buffer can: the anchor and K of a
// snapshot are values of the instance that sent it.
func (e *Engine) mktdataPending(ch uint8) bool {
	pt, ok := e.ports[instanceKey{src: e.curSrc, port: core.PortMktData, ch: ch}]
	return ok && pt.buf.Len() > 0
}

// classifyDrained hands a drained batch to the classifier one item at a time, keeping
// the items behind the current one visible as unclassified while it runs. A rule that
// decides on state the batch is still filling in needs that; see
// refdataUnclassifiedWithin.
func (e *Engine) classifyDrained(items []*bufferItem, pt *portTracker) {
	for i, item := range items {
		pt.unclassified = items[i+1:]
		e.classify(item, pt)
	}
	pt.unclassified = nil
}

// refdataUnclassifiedWithin reports what the refdata reorder buffer of one channel
// instance still holds from before deadlineTS. `pending` is a datagram on a path that
// still sends, and the verdict waits for it. `stranded` is a datagram from inside the
// serving period on a path that stopped, and the verdict cannot wait for it.
//
// **Only the instance's own buffer.** The refdata set-state machine is keyed on the
// channel instance (refdataKey), so a datagram of another path cannot complete this
// set, and neither waiting for it nor downgrading for it is correct. Under the earlier
// Channel-ID key the paths of one channel shared one set, and the scan covered every
// path: the last path to drain at Flush then held the definitions that completed a
// set another path had started.
//
// **A verdict taken before those datagrams are classified grades the publisher on a set
// the engine has not finished reading.** `neverReadyDecided` then latches a Violation
// that the next datagram disproves.
//
// **The SendTS bound is what keeps the rule live.** A buffer is never empty until Flush —
// it holds up to `--reorder-window` datagrams at all times — so a gate on "anything
// pending" would silence every mid-run verdict and give back the silence of #50. A
// datagram sent after the deadline cannot change whether the deadline was met, so those
// are not worth waiting for, and once the deadline is behind the publisher the buffer
// holds only datagrams past it.
//
// **A path that stopped sending never releases its buffer.** A datagram leaves a reorder
// buffer only when later datagrams of the same path push it out, or at Flush. So a path
// is stopped when its last arrival is more than `silence` behind nowTS, the instance's
// refdata clock, and a datagram it holds from inside the serving period (at or after
// periodStartTS) is `stranded`: the caller reports Unverifiable for it — received and
// never judged, the reason evictOldestInstance accounts a buffer as loss.
func (e *Engine) refdataUnclassifiedWithin(k refdataKey, periodStartTS, deadlineTS, nowTS uint64, silence time.Duration) (pending, stranded bool) {
	pt, ok := e.ports[instanceKey{src: k.src, port: core.PortRefData, ch: k.ch}]
	if !ok {
		return false, false
	}
	stopped := pt.stoppedAt(nowTS, silence)
	for _, items := range [][]*bufferItem{pt.buf, pt.unclassified} {
		for _, item := range items {
			ts := item.tuple.frame.Header.SendTS
			switch {
			case ts > deadlineTS:
			case !stopped:
				pending = true
			case ts >= periodStartTS:
				stranded = true
			}
		}
	}
	return pending, stranded
}

// stoppedAt reports whether the path sent nothing for longer than silence before
// nowTS, counted on arrival. See refdataUnclassifiedWithin.
func (pt *portTracker) stoppedAt(nowTS uint64, silence time.Duration) bool {
	return pt.lastArrivalSendTSSet && nowTS > pt.lastArrivalSendTS &&
		nowTS-pt.lastArrivalSendTS > uint64(silence)
}

// refdataDirty reports whether the refdata verifiability window of one channel
// instance is tainted. The refdata set-state machine is keyed on the instance, so
// only that instance's loss can explain an anomaly in its set: loss on another path
// of the channel cannot remove a definition from this one.
func (e *Engine) refdataDirty(k refdataKey) bool {
	pt, ok := e.ports[instanceKey{src: k.src, port: core.PortRefData, ch: k.ch}]
	return ok && pt.dirtyWindow
}

// readyDeadlineTS returns the wire time by which a serving period that started at
// firstSendTS has to reach ready. It saturates rather than wrapping: a publisher
// timestamp near 2^64 must not produce a deadline in the past.
func readyDeadlineTS(firstSendTS uint64, window time.Duration) uint64 {
	if window <= 0 {
		return firstSendTS
	}
	w := uint64(window)
	if firstSendTS > math.MaxUint64-w {
		return math.MaxUint64
	}
	return firstSendTS + w
}

// snapPortDirty reports whether the snapshot verifiability window of the channel
// instance in front of the engine is tainted (a snapshot-seq gap or transport
// corruption occurred this era). Used by the SNAP.TOTAL_ORDERS_COUNT_MATCH
// under-count gate so a truncated snapshot datagram — whose header may not decode a
// channel — still downgrades the under-count to Unverifiable rather than a false
// publisher Violation (F2). markCorrupt taints every instance on the port for such
// a datagram, so the instance's own window sees it.
func (e *Engine) snapPortDirty(ch uint8) bool {
	return !e.instanceGapless(core.PortSnapshot, ch)
}

// hasTransportFinding reports whether decoding found transport corruption, such
// as truncation, in the datagram.
func hasTransportFinding(sf []wire.StructFinding) bool {
	for _, s := range sf {
		if s.Transport {
			return true
		}
	}
	return false
}

// markCorrupt records one transport corruption finding on a port. ch is the
// frame's Channel ID, or nil when the header did not decode.
func (e *Engine) markCorrupt(port core.Port, ruleID string, ch *uint8) {
	e.rep.TransportCorruption(port, ruleID)
	// F2: transport corruption taints the port's verifiability window.
	// A corrupted frame on the snapshot port means the snapshot data
	// (e.g. order counts) may be untrustworthy, so the snapshot port is
	// treated the same as a gap — dirtyWindow = true prevents false-positive
	// Violations from snapshot under-count and related rules.
	//
	// Port-wide and not this instance: a truncated datagram has no
	// trustworthy Channel ID, so the instance it was keyed under may not
	// exist on the wire at all. See taintPortWide (F1).
	e.taintPortWide(port)
	// A truncated market-data datagram keeps its Sequence Number, so it leaves no
	// gap, but the deltas it lost break the chains of their instruments as a lost
	// datagram does. Counted for the market-by-price density rule
	// (mbpDensityStatus): on its channel when classify has read the Channel ID,
	// and on every channel when the datagram was too short to carry one. The
	// first is in classification order and the second at arrival, which is where
	// each is called from.
	if port == core.PortMktData {
		if ch != nil {
			e.mktdataGaps[*ch]++
		} else {
			e.mktdataDroppedAny++
		}
	}
	// The SNAP.TOTAL_ORDERS_COUNT_MATCH under-count check gates on the
	// in-flight group's own dirty flag, not the port flag, so also taint the
	// currently-open snapshot group for this channel (if any). A truncated
	// snapshot frame can drop trailing SnapshotOrders without leaving a
	// snapshot-seq gap, so without this the under-count would falsely
	// classify as a publisher Violation rather than Unverifiable (F2). Every
	// instance of the channel, and without a Channel ID every open group: the
	// taint above is port-wide for the same reason.
	if port == core.PortSnapshot {
		for k, s := range e.mbos {
			if ch != nil && k.ch != *ch {
				continue
			}
			for _, open := range s.openSnaps {
				if open != nil {
					open.dirty = true
				}
			}
		}
	}
}

// Process is called once per decoded frame. It enqueues the intake tuple into
// the reorder buffer of its (port, channel) series. Classification (structural
// findings + tier1 + seq detector rules) runs when items are popped from the
// buffer in seq order.
func (e *Engine) Process(src netip.Addr, f *wire.Frame, port core.Port, sf []wire.StructFinding) {
	// Whose datagram this is, set before anything can emit. classify() sets it again from the
	// tracker it is handed — which is the same address for every path through here — but it is
	// not the only emitter: the FRAME.MKTDATA_SEQ_START check below runs BEFORE the datagram
	// that triggered it is classified. On an era advance whose buffer was already drained there
	// are no old-era items to classify first, so without this the rule reads whatever address
	// classification last saw, and on a group two publishers share that is the other one.
	e.curSrc = src

	// A datagram shorter than the frame header decodes to the all-zero header. Its
	// Channel ID, Sequence Number and Reset Count are not the publisher's, so it
	// stays out of the sequence and era tracking of every channel instance: a
	// Reset Count 0 read from it reset channel 0. Only its corruption counts.
	if len(f.Raw) < wire.FrameHeaderLen {
		for _, s := range sf {
			if s.Transport {
				e.markCorrupt(port, s.RuleID, nil)
			}
		}
		return
	}

	pt := e.instanceTrack(src, port, f.Header.ChannelID)
	// Count the era the tracker holds once this datagram is handled, so that an
	// era with no finding still counts. emit counts it too, before the advance
	// that a later datagram makes.
	defer e.noteEra(instanceKey{src: src, port: port, ch: f.Header.ChannelID}, pt)
	if !pt.lastArrivalSendTSSet || f.Header.SendTS > pt.lastArrivalSendTS {
		pt.lastArrivalSendTS = f.Header.SendTS
		pt.lastArrivalSendTSSet = true
	}
	tuple := intakeTuple{frame: f, port: port, structFindings: sf, captureEpoch: e.captureLossEpoch,
		mktdataDropped: e.mktdataDropped[f.Header.ChannelID] + e.mktdataDroppedAny}

	res := pt.enqueue(tuple, e.cfg.ReorderWindow)
	if res.quarantine {
		// A late datagram of an era this port left: account as transport loss, never classify.
		e.rep.TransportLoss(port, src, 0)
		return
	}

	// Step 1: classify old-era drained items BEFORE advancing era. This ensures
	// old-era gap/seq detection (transport loss for forward gaps, SEQ_RESET_GAP
	// for backward motion) fires with the old tracker state still intact.
	//
	// The datagram that starts the new era is not queued yet, so it is visible
	// as incoming while the old era drains; see refdataHeldThrough.
	if res.advanceEra {
		pt.incoming = &tuple
	}
	e.classifyDrained(res.preDrainItems, pt)
	pt.incoming = nil

	// Step 2: advance era and enqueue the new-era item (on a Reset Count change).
	if res.advanceEra {
		// The snapshot cycle window of the old era ends with its last datagram,
		// which the drain above classified. Judged while the tracker still holds
		// the old era, so the findings name it.
		if port == core.PortSnapshot {
			e.curSrc = src
			e.snapCycleClose(pt, f.Header.ChannelID, false)
		}
		pt.advanceEra(res.newEra)
		// The advance ends a run of stragglers: the port dropped the first datagrams
		// of the era it enters, so the era starts tainted, not clean. The rules
		// that read the window then cannot charge the publisher for what this port
		// dropped, such as a snapshot group whose SnapshotBegin it dropped.
		if res.afterStragglers {
			pt.taint()
		}
		// Reset Count is shared by the three ports of one channel instance. The FIRST
		// port (mktdata, refdata, OR snapshot) to observe the era advance wipes the
		// instance's per-instrument MBO state, idempotently (onResetCountForEra is a
		// no-op for ports that advance into the same era later). This keeps the three
		// independent ports consistent: new-era datagrams on ANY port are never checked
		// against stale old-era trackers. Handling only the mktdata-leads case (the
		// prior approach) left a false-positive window when the snapshot port observed
		// the reset first (F4). The other instances of the channel keep their state:
		// one publisher's restart says nothing about the others (market-by-order/spec.md,
		// "Redundant Channel Instances").
		// MBP handles the reset from classify instead (see mbpObserveEra): it must
		// also see the era a port *seeds* without advancing, which never reaches here.
		if e.cfg.Feed == core.FeedMBO {
			s := e.selectMBO(f.Header.ChannelID)
			// A port that enters an era at or behind the one that the state was last
			// wiped for is catching up, as in a publisher crash loop where the snapshot
			// port enters era 4 after mktdata is in era 5. Its datagrams are
			// stragglers. The Reset Count value alone cannot tell this case from a new
			// era, because any change of it is a reset, so the era order decides.
			behind := s.wipedEraSet && pt.order.id == s.wipedEraOrderID && pt.eraPos <= s.wipedEraPos
			wiped := !behind && s.onResetCountForEra(res.newEra)
			if wiped {
				// The era that the state now belongs to. A datagram of an earlier era
				// that another port still drains is a straggler (mboStraggler).
				s.wipedEraOrderID, s.wipedEraPos, s.wipedEraSet = pt.order.id, pt.eraPos, true
				e.closeStraggler(s)
			}
			// If a NON-snapshot port led the reset and actually wiped MBO state, any
			// old-era snapshot group was just dropped and old-era SnapshotOrder/End
			// datagrams may still be in flight on the snapshot port. Taint the instance's
			// snapshot port so orphan-grouping checks (which gate on instanceGapless)
			// treat those stragglers as Unverifiable rather than a false BEGIN_ORDER_END
			// Violation, until the snapshot port observes its own era advance (which
			// clears dirtyWindow). When the snapshot port itself leads the reset it has
			// already advanced its own era, so the `port != PortSnapshot` guard avoids
			// re-tainting it (which would wrongly mark its clean new-era groups). (F4)
			// Only this instance's snapshot port: no other instance reset, and no other
			// instance's datagrams are stragglers of this era.
			if wiped && port != core.PortSnapshot {
				if sp, ok := e.ports[instanceKey{src: src, port: core.PortSnapshot, ch: f.Header.ChannelID}]; ok {
					sp.taint()
				}
			}
			// FRAME.MKTDATA_SEQ_START: on a Reset Count change, the mktdata-port
			// Sequence Number must restart at 0 (this is a mktdata-port rule only).
			// Not after a run of stragglers: this port dropped the first datagrams
			// of the era, so this one is not the first the publisher sent.
			if port == core.PortMktData && f.Header.Sequence != 0 && !res.afterStragglers {
				e.beginFrame(f.Header.SchemaVersion)
				e.Emit("FRAME.MKTDATA_SEQ_START", core.Violation, port, f.Header.Sequence, f.Header.ChannelID, 0,
					fmt.Sprintf("Reset Count changed but first mktdata seq is %d (expected 0)",
						f.Header.Sequence))
			}
		}
		for _, item := range pt.pushAndPop(tuple, e.cfg.ReorderWindow) {
			e.classify(item, pt)
		}
		return
	}

	// Step 3: classify any items popped by window overflow (same-era normal path).
	for _, item := range res.postDrainItems {
		e.classify(item, pt)
	}
}

// classify runs the full classifier pipeline on a single popped buffer item,
// in the order specified by the plan:
//
//  1. observe (seq/ts tracking)
//  2. divergent dup → emit ONLY FRAME.SEQ_DUP_DIVERGENT, drop
//  3. identical dup → silent drop
//  4. accepted → emit buffered non-transport structFindings; gap → transport loss;
//     checkTier1; feed-validator hook (TODO)
func (e *Engine) classify(item *bufferItem, pt *portTracker) {
	f := item.tuple.frame
	port := item.tuple.port
	sf := item.tuple.structFindings

	// Whose datagram this is. Taken from the tracker rather than from a parameter
	// because Flush drains buffers with no caller holding the address.
	e.curSrc = pt.src

	// Every refdata datagram that leaves the buffer can release held
	// TOB.QUOTE.REFDATA_KNOWN verdicts, the discarded duplicates included. A
	// deferred call also runs after the early returns below.
	if port == core.PortRefData {
		defer e.releaseAfterRefdata(pt, f.Header.ChannelID)
	}

	// Capture previous SendTS before observe() updates it.
	var prevSendTS *uint64
	if pt.lastSendTS != nil {
		cp := *pt.lastSendTS
		prevSendTS = &cp
	}

	res := pt.observe(f.Header.Sequence, f.Header.SendTS, f.Raw, item.era)

	// (2) Divergent duplicate: emit only SEQ_DUP_DIVERGENT, then drop.
	if res.isDivergentDup {
		e.beginFrame(f.Header.SchemaVersion)
		e.Emit("FRAME.SEQ_DUP_DIVERGENT", core.Violation, port, f.Header.Sequence, f.Header.ChannelID, 0,
			fmt.Sprintf("seq %d repeated with different payload (era %d)", f.Header.Sequence, item.era))
		return // early stop: no structural findings, no checkTier1, no state mutation
	}

	// (3) Identical duplicate: silent drop.
	if res.isDup {
		return
	}

	// (4) Accepted frame. By the time classify is called, pt.era matches
	// item.era: old-era items are classified before advanceEra() in Process,
	// and new-era items are classified after. So seq tracking is always active.
	e.beginFrame(f.Header.SchemaVersion)
	if res.advanced {
		e.rep.Accepted(port, pt.src)
	}

	// Whether an admitted capture drop can own what this frame shows: one
	// arrived between the previous frame on this series and this one. Recomputed
	// per frame rather than left standing from ObserveCaptureLoss, because a drop
	// explains the first gap after it and nothing later — a taint that ran to the
	// end of the era renamed every subsequent network gap `capture_loss` and sent
	// an operator to the recorder for loss the wire caused.
	//
	// Read off the frame's own stamped epoch, not the engine's current one: the
	// reorder buffer means frames are classified after later ones have arrived,
	// and an admission that landed while this frame was buffered belongs to the
	// frame behind it, not to this one.
	pt.captureDirty = item.tuple.captureEpoch > pt.captureEpochSeen
	e.curCaptureEpoch = item.tuple.captureEpoch
	e.curMktdataDropped = item.tuple.mktdataDropped
	e.curEraOrderID, e.curEraPos = pt.order.id, pt.eraPos

	// Channel-wide reset bookkeeping for MBP, driven by every accepted frame on any
	// port rather than by the per-series era advance in Process.
	e.mbpObserveEra(pt, port, f.Header.ChannelID)

	// The snapshot cycle window is the publisher's datagrams on every port.
	e.snapCycleTouch(pt, port, f.Header.ChannelID, f.Header.Sequence, f.Header.SendTS)

	// FRAME.SEQ_RESET_GAP: backward seq motion without a reset-count change is
	// a publisher violation. A plain forward gap is transport loss (not a violation).
	// res.gapBefore is true for forward gaps; backward motion (seq < lastSeq)
	// without an era change is flagged here.
	//
	// A gap of this era can count the datagram as lost: it arrived after the
	// reorder window moved past it. If the publisher also sent it no later than
	// the last datagram of the series (Send Timestamp is non-decreasing with
	// Sequence Number), the datagrams were reordered and the series did not move
	// backward. It is still a violation, since every datagram after it reached
	// this recorder first, but the detail says so. Reordering before the multicast
	// fans out shows the same count on every recorder of the group; reordering on
	// one path shows on one recorder only. The gap's transport loss and its taint
	// stay: the checker already graded the datagrams after it without this one.
	if pt.lastSeq != nil && f.Header.Sequence < *pt.lastSeq {
		detail := fmt.Sprintf("seq %d < last %d without reset-count change (era %d)",
			f.Header.Sequence, *pt.lastSeq, pt.era)
		if prevSendTS != nil && f.Header.SendTS <= *prevSendTS && pt.takeLost(f.Header.Sequence) {
			detail = fmt.Sprintf("seq %d arrived after %d, past the reorder window: reordered, not a reset; a gap counted it as lost (era %d)",
				f.Header.Sequence, *pt.lastSeq, pt.era)
		}
		e.Emit("FRAME.SEQ_RESET_GAP", core.Violation, port, f.Header.Sequence, f.Header.ChannelID, 0, detail)
	}

	// Forward gap: transport loss.
	if res.gapBefore {
		pt.taint()
		e.rep.TransportLoss(port, pt.src, res.missing)
		if port == core.PortMktData {
			e.mktdataGaps[f.Header.ChannelID]++
			e.mbpNoteGap(f.Header.ChannelID, f.Header.Sequence-res.missing, f.Header.Sequence-1, pt.captureDirty)
		}
	}

	// FRAME.SEND_TS_MONOTONIC: Send Timestamp must be non-decreasing across
	// increasing seq. Only checked when seq is advancing (not backward motion);
	// use prevSendTS captured before observe() updated pt.lastSendTS.
	// Backward-seq frames (SEQ_RESET_GAP) are excluded: the ts rule is
	// "across increasing seq", and observe() only updates lastSendTS on advance.
	if prevSendTS != nil && f.Header.SendTS < *prevSendTS &&
		(pt.lastSeq == nil || f.Header.Sequence >= *pt.lastSeq) {
		e.Emit("FRAME.SEND_TS_MONOTONIC", core.Violation, port, f.Header.Sequence, f.Header.ChannelID, 0,
			fmt.Sprintf("SendTS %d < previous %d at seq %d",
				f.Header.SendTS, *prevSendTS, f.Header.Sequence))
	}

	// Emit buffered structural findings (non-transport first).
	for _, s := range sf {
		if s.Transport {
			ch := f.Header.ChannelID
			e.markCorrupt(port, s.RuleID, &ch)
			if port == core.PortMktData {
				// A truncated datagram keeps its Sequence Number, and its lost
				// deltas can include an InstrumentReset.
				e.mbpNoteGap(ch, f.Header.Sequence, f.Header.Sequence, pt.captureDirty)
			}
			continue
		}
		e.Emit(s.RuleID, core.Violation, port, f.Header.Sequence, f.Header.ChannelID, 0, s.Detail)
	}

	e.checkTier1(f, port) // engine/tier1.go

	// HEARTBEAT.CADENCE (Task 15): on the mktdata port, check that no silence
	// between two frames is longer than ExpectHeartbeat.  Timing uses SendTS
	// (wire nanoseconds).  Gate on mktdata seq contiguity (dirtyWindow).
	if port == core.PortMktData && e.cfg.ExpectHeartbeat > 0 {
		e.checkHeartbeatCadence(f, port, pt)
	}

	// Route refdata-port frames to the reference-data state machine (Task 14+15).
	if port == core.PortRefData {
		e.processRefdataFrame(f, pt)
	}

	// Per-feed validator routing (mktdata port only).
	if port == core.PortMktData {
		e.observeSessionEnd(f)
		switch e.cfg.Feed {
		case core.FeedTOB:
			e.checkTOB(f, port, f.Header.ChannelID)
		case core.FeedMidpoint:
			e.checkMidpoint(f, port, f.Header.ChannelID)
		case core.FeedMBO:
			e.checkMBO(f, f.Header.ChannelID, hasTransportFinding(sf))
		case core.FeedMBP:
			e.withMBPEra(f.Header.ChannelID, func() { e.checkMBP(f, f.Header.ChannelID) })
		}
		// Snapshot groups that waited for this point of the series can be judged.
		e.snapCycleMktdata(f.Header.ChannelID)
		if e.cfg.Feed == core.FeedMBP {
			e.drainMBPHeld(f.Header.ChannelID)
		}
	}

	// The snapshot cycle rules read the Send Timestamp and the loss marks of every
	// accepted snapshot-port datagram, before its groups complete.
	if port == core.PortSnapshot {
		e.snapCycleObserve(pt, f)
	}

	// Snapshot-port routing: MBO snapshot counters rules.
	if port == core.PortSnapshot && e.cfg.Feed == core.FeedMBO {
		e.checkMBOSnapshot(f, f.Header.ChannelID, f.Header.Sequence)
	}
	if port == core.PortSnapshot && e.cfg.Feed == core.FeedMBP {
		e.withMBPEra(f.Header.ChannelID, func() { e.checkMBPSnapshot(f, f.Header.ChannelID, f.Header.Sequence) })
	}

	// The admissions up to this frame's arrival are now spent on this series: the
	// next frame's own stamp is what decides whether a drop can own what *it*
	// shows. Only a frame that advanced the series counts — a backward or
	// duplicate frame shows nothing about what follows a gap. Last in the
	// function, after everything that reads the flag above.
	//
	// dirtyWindow is deliberately not spent with it: that flag answers "could a
	// gap explain this?", which stays true for the rest of the era once a gap has
	// been seen (see taintOn), while this one answers the narrower "was the
	// recorder's admitted drop what that gap was?".
	if pt.lastSeq != nil && *pt.lastSeq == f.Header.Sequence {
		pt.captureEpochSeen = item.tuple.captureEpoch
	}
}

// observeSessionEnd records that a channel instance announced the end of its
// session. EndOfSession is per channel ("no more data on this channel for the
// current session") and carries no channel field of its own, so the frame header
// names it.
//
// The mark is keyed by the datagram's source IP address as well, because one path
// ending its session says nothing about another path on the same Channel ID. A
// publisher normally sends its mktdata and its refdata from one address (see
// forChannel), so the key is the one its refdata instance has. When no refdata
// instance or tracker exists at that address, the publisher sends its refdata from
// another one, and the mark goes on the whole channel (the zero address), which is
// what it was before the mark was keyed by instance.
//
// Only a mktdata placement counts. Anywhere else the message is already
// MSG.WRONG_PORT_PLACEMENT, and a misplaced one must not excuse a refdata finding.
func (e *Engine) observeSessionEnd(f *wire.Frame) {
	for _, m := range f.Messages {
		if m.Type == wire.TypeEndOfSession {
			ch := f.Header.ChannelID
			k := refdataKey{src: e.curSrc, ch: ch}
			if !e.hasRefdataInstance(k) {
				k = refdataKey{ch: ch}
			}
			e.sessionEnd[k] = struct{}{}
			return
		}
	}
}

// hasRefdataInstance reports whether k has refdata state or a refdata tracker.
func (e *Engine) hasRefdataInstance(k refdataKey) bool {
	if e.refdata != nil {
		if _, ok := e.refdata.channels[k]; ok {
			return true
		}
	}
	_, ok := e.ports[instanceKey{src: k.src, port: core.PortRefData, ch: k.ch}]
	return ok
}

// sessionEnded reports whether the refdata instance k may read an EndOfSession:
// its own mark, or the channel-wide one.
func (e *Engine) sessionEnded(k refdataKey) bool {
	if _, ok := e.sessionEnd[k]; ok {
		return true
	}
	_, ok := e.sessionEnd[refdataKey{ch: k.ch}]
	return ok
}

// mktdataObserved reports whether any mktdata frame arrived on this channel — i.e.
// whether an EndOfSession could have been witnessed at all. False under
// --refdata-port with no --mktdata-port, where the absence of a session-end
// signal says nothing about the publisher.
func (e *Engine) mktdataObserved(ch uint8) bool {
	for k := range e.ports {
		if k.port == core.PortMktData && k.ch == ch {
			return true
		}
	}
	return false
}

// checkHeartbeatCadence checks HEARTBEAT.CADENCE on the mktdata port.
// Called from classify only when port == PortMktData and ExpectHeartbeat > 0.
//
// The specs tell the publisher to send a Heartbeat only while the mktdata path
// is otherwise idle. A frame of any type therefore restarts the interval, and
// the measured quantity is the silence between two consecutive mktdata frames
// of one instance, not the gap between two Heartbeats. A Heartbeat-to-Heartbeat
// gap fires on every conformant publisher that sends one Quote between two
// Heartbeats. Timing uses frame SendTS (nanoseconds). A silence longer than
// ExpectHeartbeat is a violation; a seq gap on the mktdata port downgrades it to
// Unverifiable, because a lost frame can be the one that broke the silence.
func (e *Engine) checkHeartbeatCadence(f *wire.Frame, port core.Port, pt *portTracker) {
	sendTS := f.Header.SendTS
	if pt.lastMktdataSendTSSet && sendTS >= pt.lastMktdataSendTS {
		gap := time.Duration(sendTS-pt.lastMktdataSendTS) * time.Nanosecond
		if gap > e.cfg.ExpectHeartbeat {
			st := core.Violation
			reason := ""
			if pt.dirtyWindow {
				st = core.Unverifiable
				reason = core.ReasonLoss
			}
			e.Emit("HEARTBEAT.CADENCE", st, port, f.Header.Sequence, f.Header.ChannelID, 0,
				fmt.Sprintf("mktdata silence %v exceeds --expect-heartbeat %v",
					gap, e.cfg.ExpectHeartbeat), reason)
		}
	}
	pt.lastMktdataSendTS, pt.lastMktdataSendTSSet = sendTS, true
}

// Flush drains every (port, channel) reorder buffer in seq order through the
// classifier.
// run.go calls this at EOF/SIGINT before EndRun.
//
// F3 (determinism): ports are drained in ascending port-index order so that
// findings appear in a consistent, reproducible order regardless of Go's map
// iteration randomness. The canonical order is: PortMktData < PortRefData <
// PortSnapshot, which mirrors the priority of cross-port checks (mktdata state
// is established before snapshot state is evaluated at Flush time). Within a
// port, instances are drained in (channel, source) order for the same reason.
func (e *Engine) Flush() {
	for _, port := range []core.Port{core.PortMktData, core.PortRefData, core.PortSnapshot} {
		for _, key := range e.instancesOn(port) {
			pt := e.ports[key]
			e.classifyDrained(pt.drainAll(), pt)
		}
	}
	// Every buffer is empty now, so no held TOB.QUOTE.REFDATA_KNOWN verdict waits
	// for a datagram any more. Each refdata datagram released the verdicts it
	// could; this decides the ones whose refdata tracker is gone.
	if e.refdata != nil {
		for _, k := range e.refdata.keys() {
			e.releaseUnknown(k, e.refdata.channels[k], 0)
		}
	}
}

// EndRun runs end-of-observation checks.
// run.go calls Flush() then EndRun() before reporting.
//
// SNAP.BEGIN_ORDER_END_GROUPING (Task 21): any snapshot group still open at
// end-of-stream (SnapshotBegin without SnapshotEnd) is a grouping violation.
//
// MBP.SNAP.GROUP_STRUCTURE: the market-by-price equivalent, reported as
// Unverifiable — see flushOpenMBPSnaps for why the two differ.
//
// RESET.SNAPSHOT_FOLLOWS (Task 22): any instrument still awaiting a recovery
// snapshot at end-of-stream fires this rule.
//
// SNAP.ROUND_ROBIN_COVERS_MANIFEST (Task 22): after ≥2 clean snapshot cycles,
// any manifest-ready instrument with no completed snapshots fires this rule.
//
// SNAP.CYCLE_PERIOD / MBP.SNAP.CYCLE_PERIOD: the open tail of each instrument on
// each snapshot-port channel instance, and each instrument of the published set
// that the window never snapshotted. See engine/snapcycle.go.
//
// REFDATA.VALID_FLAG_WHILE_SERVING: each channel's held Valid=0 verdict, which
// could not be decided when the summary arrived because the EndOfSession that
// settles it comes from the other port.
//
// REFDATA.NEVER_REACHES_READY (Task 15): the serving period each channel still had
// open at end of feed. Periods a Valid=0 closed were already reported when the
// next one opened, and a period whose window closed mid-run was reported there; see
// decideNeverReachesReady.
func (e *Engine) EndRun() {
	// No datagram is in front of these checks; see Engine.curSrc.
	e.curSrc = netip.Addr{}

	// Flush any snapshot groups that were opened but never closed.
	e.flushOpenSnaps()
	e.closeMBPStragglers()
	e.flushOpenMBPSnaps()
	e.flushMBPHeld(0, true, "the run ended")

	// Task 22: reset-recovery and round-robin end-of-run checks.
	e.checkResetSnapshotFollows()
	e.checkRoundRobinCoversManifest()

	// SNAP.CYCLE_PERIOD / MBP.SNAP.CYCLE_PERIOD: the open tail of every
	// instrument, and the instruments of the published set the window never
	// snapshotted.
	e.snapCycleEndRun()

	if e.refdata == nil {
		return
	}
	e.refdata.resolveShutdownVerdicts()

	for _, k := range e.refdata.keys() {
		// Seq 0: the end of the feed is not a datagram, so there is nothing to point at.
		e.decideNeverReachesReady(k, e.refdata.channels[k], 0, true, false)
	}
}

// decideNeverReachesReady reports REFDATA.NEVER_REACHES_READY for one serving period
// of one channel, measured between its first and last Valid=1 summary, at most once
// per period. Called per refdata datagram, from onManifestSummary for a period a
// Valid=0 closed and a later Valid=1 replaced, and from EndRun for the period still
// open at end of feed.
//
// **It runs during the run, not only at the end.** The rule's own summary is that a
// fresh both-port subscriber reaches ready() within manifest cadence + cycle, and
// that is decidable the moment the window closes — waiting for EndRun makes the rule
// unreachable in the deployment it matters most in, because a `dz-conformance@`
// systemd instance never ends (#50). A checker that only speaks at exit cannot alert.
//
// `final` is true from EndRun and from the close of a superseded period. The three
// non-terminal outcomes — no manifest yet, regressed timestamps, a span still short
// of the window — are answers to "not yet", so mid-period they defer rather than
// report; more wire may still settle them. The two terminal ones report as soon as
// they are true:
//
//   - ready reached inside the window → Pass, at the datagram that reached it.
//   - ready reached past it, or the window closed without ready → Violation, at the
//     datagram that settled it.
//
// **A mid-run Violation waits for the instance's in-window datagrams.** Its reorder
// buffer can still hold the definitions that complete the set, and a verdict taken
// over them grades a publisher on a set the engine has not read to the end of — see
// refdataUnclassifiedWithin. A Pass does not wait: a definition still in a
// buffer can add to the set, never take from it, so it cannot unmake a readiness the
// channel already reached in time. The wait covers only paths that still send. A path
// silent for a whole window does not release its buffer before Flush, so its in-window
// datagrams make the Violation Unverifiable instead of holding it forever.
//
// Each period is one opportunity, and each of the five ways out below reports it. A
// period that reached ready is the rule *passing* — the reason it was silent is that
// the check is written as a search for failures, which is exactly the shape that
// makes coverage and no-op indistinguishable (engine/denominator.go).
//
// Deciding at the window rather than at exit also fixes a masking bug: a period that
// reached ready long AFTER the window used to report Pass, because EndRun only asked
// whether ready was ever reached, not whether it was reached in time. Closing it takes
// the readiness timestamp, not the span: the span ends at the last Valid=1 summary, so
// where none lands between the window closing and a late readiness there is no span
// past the window to catch it.
//
// `evicted` is true from refdataState.drop: the verdict is final, and the instance's
// reorder buffer is discarded rather than drained, so every in-window datagram in it
// is stranded.
func (e *Engine) decideNeverReachesReady(k refdataKey, s *channelRefdataState, datagramSeq uint64, final, evicted bool) {
	ch := k.ch
	if s.neverReadyDecided {
		return
	}
	// An unsupported schema version downgrades every non-envelope rule for the
	// datagram being classified, and neverReadyDecided would latch that downgrade for
	// the whole serving period: one datagram from a mid-upgrade publisher, landing at
	// the moment the window closes, would record the Violation as NA/Info and no later
	// datagram could restate it. Defer instead, so a clean one decides the period.
	// Not when final: EndRun and a closed period are the last word, and deferring
	// there would trade the downgrade for the silence this whole change exists to fix.
	if e.curUnknownSchema && !final {
		return
	}
	// **Not configured to measure a window, so this reports nothing at all.**
	// `denominator.go` draws the line: "A rule that is off because its `--expect-*` flag was
	// not passed reports nothing… This invariant is about stream state, not configuration."
	// An `inapplicable` here would put an NA for a Must rule on every run missing either
	// flag, which is a claim about the feed made out of a fact about the command line.
	//
	// The silence #50 is about is a different thing, and `Config.Configured` is what keeps
	// them apart: it requires BOTH flags for this rule, so a half-configured run has the
	// rule out of scope and out of the denominator rather than in scope and quiet.
	//
	// Non-positive, not zero: `Configured` reads both flags as `> 0`, so a negative
	// duration on the command line takes the rule out of scope there. Testing `== 0`
	// here let the same run compute a negative window and report against it.
	if e.cfg.ExpectManifestCadence <= 0 || e.cfg.ExpectDefinitionCycle <= 0 {
		if final {
			s.neverReadyDecided = true
		}
		return
	}
	window := e.cfg.ExpectManifestCadence + e.cfg.ExpectDefinitionCycle
	// `unread` is true while a reorder buffer of a path that still sends holds a datagram
	// from inside the window. Every Violation below waits for it; see the note on the
	// buffers above. `stranded` is the same datagram on a path that stopped sending, and
	// it turns every Violation below into Unverifiable instead of a wait.
	var unread, stranded bool
	if !final && s.firstSendTSSet {
		nowTS := s.lastServingSendTS
		if s.lastRefdataSendTSSet && s.lastRefdataSendTS > nowTS {
			nowTS = s.lastRefdataSendTS
		}
		unread, stranded = e.refdataUnclassifiedWithin(k, s.firstSendTS,
			readyDeadlineTS(s.firstSendTS, window), nowTS, window)
	} else if evicted && s.firstSendTSSet {
		// Read as a path that stopped: nowTS past every arrival, no silence allowed.
		pending, st := e.refdataUnclassifiedWithin(k, s.firstSendTS,
			readyDeadlineTS(s.firstSendTS, window), math.MaxUint64, 0)
		stranded = pending || st
	}
	if s.everReady {
		// Ready alone is not a Pass — the rule grades a deadline. Compare the moment
		// readiness was reached against the window, because the span below cannot see
		// a late ready that no later Valid=1 summary follows.
		// **The deadline is inclusive, and the same definition governs the span branch
		// below**: in time means elapsed <= window, so a channel that reaches ready at
		// exactly the deadline passes, and one that has not is only a violation once the
		// span STRICTLY exceeds the window. Graded the other way round, the two branches
		// disagreed at the deadline itself and the verdict fell to whichever datagram was
		// classified first.
		measurable := s.firstSendTSSet && s.readySendTSSet && s.readySendTS >= s.firstSendTS &&
			s.readySendTS-s.firstSendTS <= math.MaxInt64
		if !measurable {
			// **Not a pass.** The ladder used to fall through to one here, which turned
			// every unmeasurable shape into a Must rule passing: readiness stamped behind
			// the period's first manifest (`readySendTS < firstSendTS`), or a delta at or
			// past 2^63, which `time.Duration` casts to a negative span. Ready was reached
			// and the deadline was not measured; say that.
			if unread {
				return
			}
			s.neverReadyDecided = true
			e.unverified("REFDATA.NEVER_REACHES_READY", core.ReasonSuperseded, core.PortRefData, datagramSeq, ch, 0,
				fmt.Sprintf("channel %d reached ready, but the wire timestamps do not measure it against the period start (FRAME.SEND_TS_MONOTONIC reports the regression)", ch))
			return
		}
		if elapsed := time.Duration(s.readySendTS-s.firstSendTS) * time.Nanosecond; elapsed > window {
			// A buffered definition can only make the channel ready EARLIER, so a late
			// ready is not late until every in-window datagram has been classified.
			if unread {
				return
			}
			st := core.Violation
			reason := ""
			if stranded || e.refdataDirty(k) {
				st = core.Unverifiable
				reason = core.ReasonLoss
			}
			s.neverReadyDecided = true
			e.Emit("REFDATA.NEVER_REACHES_READY", st, core.PortRefData, datagramSeq, ch, 0,
				fmt.Sprintf("channel %d reached ready after %v, past the %v window", ch, elapsed, window), reason)
			return
		}
		s.neverReadyDecided = true
		e.passed("REFDATA.NEVER_REACHES_READY", core.PortRefData, datagramSeq, ch, 0,
			fmt.Sprintf("channel %d reached ready state", ch))
		return
	}
	if !s.firstSendTSSet || !s.lastServingSendTSSet {
		if !final {
			return
		}
		s.neverReadyDecided = true
		e.unverified("REFDATA.NEVER_REACHES_READY", core.ReasonColdStart, core.PortRefData, datagramSeq, ch, 0,
			fmt.Sprintf("channel %d: no ManifestSummary observed, so the observation span is unknown", ch))
		return
	}
	if s.lastServingSendTS < s.firstSendTS {
		// Wire timestamps regressed (FRAME.SEND_TS_MONOTONIC fires separately);
		// skip this period rather than computing a spurious negative/huge span.
		if !final {
			return
		}
		s.neverReadyDecided = true
		e.unverified("REFDATA.NEVER_REACHES_READY", core.ReasonSuperseded, core.PortRefData, datagramSeq, ch, 0,
			fmt.Sprintf("channel %d: wire timestamps regressed, so the span is not measurable (FRAME.SEND_TS_MONOTONIC reports it)", ch))
		return
	}
	// **Two spans, and they answer different questions.** `span` is what the period is
	// CHARGED with — it ends at the last Valid=1 summary, so a publisher that keeps its
	// cadence while invalid does not turn a 2 s period into a minute-long one. `closedBy`
	// only asks whether the deadline has passed, and it advances on any refdata datagram
	// sent while the channel is serving: a definition or a heartbeat past the deadline is
	// proof the deadline passed, which is what lets this decide at all in a process that
	// does not exit rather than only at EndRun (the silence half of #50).
	//
	// **Both go in the detail, because `closedBy` is what the verdict was decided on.**
	// Printing the span alone read as self-contradictory — "observed 0s (> window 2s)" —
	// and hid which clock closed the window.
	span := time.Duration(s.lastServingSendTS-s.firstSendTS) * time.Nanosecond
	closedBy := span
	if s.lastRefdataSendTSSet && s.lastRefdataSendTS > s.lastServingSendTS {
		closedBy = time.Duration(s.lastRefdataSendTS-s.firstSendTS) * time.Nanosecond
	}
	// `<=`, not `<`: see the inclusive deadline above. A window equal to the elapsed time
	// is a publisher that still had until this instant, so it is not yet a violation.
	if closedBy <= window {
		if !final {
			return
		}
		s.neverReadyDecided = true
		e.unverified("REFDATA.NEVER_REACHES_READY", core.ReasonInsufficientWindow, core.PortRefData, datagramSeq, ch, 0,
			fmt.Sprintf("channel %d: observed %v on the refdata port (serving span %v), which does not exceed the %v a publisher has to reach ready",
				ch, closedBy, span, window))
		return
	}
	// The window closed on a set the engine may not have read to the end of; wait.
	if unread {
		return
	}
	// Gate: if this instance's refdata window is dirty, or its buffer holds a datagram
	// from inside the window that it will not release, downgrade.
	dirty := stranded || e.refdataDirty(k)
	st := core.Violation
	reason := ""
	if dirty {
		st = core.Unverifiable
		reason = core.ReasonLoss
	}
	s.neverReadyDecided = true
	e.Emit("REFDATA.NEVER_REACHES_READY", st, core.PortRefData, datagramSeq, ch, 0,
		fmt.Sprintf("channel %d: %v elapsed on the refdata port (> window %v, serving span %v) but never reached ready state",
			ch, closedBy, window, span), reason)
}

// noteEra counts the era that the tracker of one channel instance holds, and
// returns its ordinal: 1 for the first era the instance sees, plus 1 each time the
// instance enters another era. It returns 0 when the tracker has no era yet, or
// when eraCounts is full and the instance is new to it.
//
// The engine calls it after each datagram of the instance and at each finding.
// Every era the tracker enters is therefore counted while the tracker holds it.
//
// While the tracker lives, a move of its eraPos is a new era. That also counts an
// era that starts at the Reset Count value of the one before it: a port that was
// silent while the channel left the value and came back to it, or through a
// multiple of 256 resets. The tracker tells those apart (enqueue), and the count
// follows it.
//
// The count survives tracker eviction. A tracker that comes back has a new
// eraOrder, whose ordinals restart, so the count reads the Reset Count instead:
// a tracker that comes back in the Reset Count it held before eviction continues
// that era; one that comes back in another Reset Count starts the next era.
func (e *Engine) noteEra(key instanceKey, pt *portTracker) uint64 {
	if !pt.eraInitialized {
		return 0
	}
	c := e.eraCounts[key]
	if c == nil {
		if len(e.eraCounts) >= maxEraCounts {
			return 0
		}
		c = &eraCount{index: 1}
		e.eraCounts[key] = c
	} else if c.orderID == pt.order.id {
		if c.pos != pt.eraPos {
			c.index++
		}
	} else if c.resetCount != pt.era {
		c.index++
	}
	c.resetCount, c.orderID, c.pos = pt.era, pt.order.id, pt.eraPos
	return c.index
}
