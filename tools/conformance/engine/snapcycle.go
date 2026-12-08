package engine

import (
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"time"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/report"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
)

// The snapshot cycle rules: SNAP.CYCLE_PERIOD (market-by-order) and
// MBP.SNAP.CYCLE_PERIOD (market-by-price).
//
// Both feed specs state the same requirement in the same words (Snapshot Stream,
// item 4): a publisher MUST complete one full round-robin cycle, one snapshot for
// each instrument in the published set, within the configured snapshot cycle
// period. The period is not advertised in-band, so the rules run only on a
// channel that --expect-snapshot-cycle gives a period (Config.SnapshotCycle). The
// value already includes the slack that the caller allows.
//
// **The unit is the channel instance.** Each publisher of a channel runs its own
// round robin (GLOSSARY.md, "Channel instance"), so the state is on the portTracker
// of the snapshot port. Two publishers that alternate on one Channel ID must not
// make each other look fast.
//
// **The window is the publisher's, not the snapshot port's.** It runs from the
// first to the last datagram that the publisher (source IP address and Channel
// ID) sent on any port in the era. A snapshot port that stops while the
// publisher's other ports keep sending is the defect this rule exists for, so the
// window must not stop with it. The window does not extend to datagrams from
// other addresses: a publisher that a replacement on a new address took over has
// stopped, and it owes no snapshot after its last datagram.
//
// **What one opportunity is.** For one instrument of one instance, in one era:
//
//   - each interval between two consecutive periodic snapshots. Longer than the
//     cycle is a violation, otherwise a pass.
//   - the head: from the start of the window to the first periodic snapshot.
//     Judged only when it is longer than its limit, because a shorter head does
//     not show a complete interval. An instrument that entered the published set
//     in a set change starts its head at the change, and its limit is two cycles:
//     the publisher "ensures the next snapshot cycle includes the new set"
//     (Session Lifecycle, item 6), so the current cycle can end first.
//   - the open tail: from the last periodic snapshot to the end of the window.
//     Longer than the cycle is a violation. A publisher whose pass is longer than
//     the whole capture never closes an interval, so without this the rule could
//     never fail on the case it exists for.
//   - an instrument in the published set that the window never snapshotted:
//     judged like a head that never ended.
//   - an instrument that leaves the published set: its tail, or its head, is
//     judged to the set change that removed it. After that no snapshot is owed.
//
// An instrument with no closed interval and a tail shorter than the cycle gets
// unverifiable/insufficient_window, never a pass: a window shorter than one pass
// does not show the pass time.
//
// **What stops a verdict.**
//
//   - Loss on the snapshot port of the instance (portTracker.taints) between the
//     two ends of an interval or a tail: a lost datagram can have carried the
//     snapshot that was due. Reason loss, or capture_loss when the capture admits
//     the drop.
//   - No published set for the channel: a tail can then belong to an instrument
//     that left the set, so it is unverifiable/cold_start. An interval between
//     two periodic snapshots is still judged, because the publisher snapshotted
//     the instrument at both ends.
//   - Eviction of the tracker: its buffer is discarded, so a tail is
//     unverifiable/truncated.
//
// **A recovery snapshot is not periodic.** After InstrumentReset the publisher
// emits an out-of-cycle snapshot with Anchor Seq equal to the reset's new anchor.
// That snapshot does not close an interval and does not start one. A snapshot
// with a later Anchor Seq is periodic, and it also ends the wait for the recovery
// snapshot: the recovery snapshot can be lost, and the spec's subscriber does the
// same.
//
// **An era change starts a new window.** Snapshot ID, Anchor Seq and the
// published set all belong to the era. The old era's tails are judged against
// the last datagram of the old era before the snapshot port enters the new one.

// snapCycleState is the snapshot cycle state of one channel instance on the
// snapshot port, for its current era.
type snapCycleState struct {
	// orderID and eraPos name the era (see portTracker.order and eraPos), so the
	// window can read the publisher's other ports in the same era.
	orderID, eraPos uint64
	// windowStart and windowEnd are the Send Timestamps of the first and the
	// latest datagram that this era classified on the snapshot port. snapWindow
	// widens them to the publisher's other ports. endSeq is the Sequence Number
	// of the latest one: it is the evidence for a tail.
	windowStart, windowEnd uint64
	endSeq                 uint64
	// cur is the Send Timestamp of the datagram in front of the engine.
	cur uint64
	// startTaints and startCaptureEpoch are the loss marks at the first datagram.
	startTaints       uint64
	startCaptureEpoch uint64
	instr             map[uint32]*snapCycleInstr
}

// snapCycleInstr is the snapshot cycle state of one instrument on one instance.
type snapCycleInstr struct {
	// last is the Send Timestamp of the last periodic snapshot. lastSet is false
	// until the first one.
	last    uint64
	lastSet bool
	// taints and captureEpoch are the loss marks at last. A different value at
	// the next observation means a datagram went missing between the two.
	taints       uint64
	captureEpoch uint64
	// intervals counts the judged intervals and heads, of any outcome.
	intervals int
	// recoveryAnchor is the new anchor of the last InstrumentReset, while
	// recoveryPending is true.
	recoveryAnchor  uint64
	recoveryPending bool
}

// snapCycleSetState is the published set that the snapshot cycle rules read for
// one refdata instance (source IP address, Channel ID), as the reference-data
// state keys it.
type snapCycleSetState struct {
	// ids maps each instrument of the frozen set to the Send Timestamp of the set
	// change that added it. 0 marks the first set the run froze: its instruments
	// were in the set before the window opened.
	ids map[uint32]uint64
	// seq is the latest Valid=1 Manifest Seq seen, and seqTS the Send Timestamp of
	// its first summary: the moment the publisher announced the set change.
	seq    uint16
	seqSet bool
	seqTS  uint64
}

// snapClock is the Send Timestamp range of one publisher (source IP address,
// Channel ID) on all its ports, for each era of its era order.
type snapClock struct {
	orderID uint64
	eras    map[uint64][2]uint64 // eraPos -> {first, last}
}

// maxSnapClockEras bounds the eras one snapClock keeps. Only the era a snapshot
// port is in, or has just left, is read.
const maxSnapClockEras = 4

// snapCycleOn reports whether the run evaluates the snapshot cycle rules on any
// channel.
func (e *Engine) snapCycleOn() bool {
	return (e.cfg.Feed == core.FeedMBO || e.cfg.Feed == core.FeedMBP) &&
		e.cfg.Configured(e.snapCycleRule())
}

// snapCycle returns the period of channel ch, or 0 when the rules do not judge it.
func (e *Engine) snapCycle(ch uint8) time.Duration {
	if !e.snapCycleOn() {
		return 0
	}
	return e.cfg.SnapshotCycle(ch)
}

// snapCycleRule returns the rule ID for the feed of the run.
func (e *Engine) snapCycleRule() string {
	if e.cfg.Feed == core.FeedMBP {
		return "MBP.SNAP.CYCLE_PERIOD"
	}
	return "SNAP.CYCLE_PERIOD"
}

// snapCycleHint is the next step that a violation names.
func snapCycleHint(ch uint8) string {
	return fmt.Sprintf("raise the snapshot rate of channel %d, or its --expect-snapshot-cycle value if the agreed period is longer", ch)
}

// snapCycleTouch records an accepted datagram of the publisher that pt tracks, on
// any port, in its era. It widens the snapshot cycle window (see snapWindow).
func (e *Engine) snapCycleTouch(pt *portTracker, ch uint8, sendTS uint64) {
	if e.snapCycle(ch) == 0 {
		return
	}
	k := refdataKey{src: pt.src, ch: ch}
	c := e.snapClocks[k]
	if c == nil || c.orderID != pt.order.id {
		if e.snapClocks == nil {
			e.snapClocks = make(map[refdataKey]*snapClock)
		}
		if c == nil && len(e.snapClocks) >= maxChannelInstances {
			return
		}
		c = &snapClock{orderID: pt.order.id, eras: make(map[uint64][2]uint64)}
		e.snapClocks[k] = c
	}
	r, ok := c.eras[pt.eraPos]
	if !ok {
		r = [2]uint64{sendTS, sendTS}
		if len(c.eras) >= maxSnapClockEras {
			delete(c.eras, slices.Min(slices.Collect(maps.Keys(c.eras))))
		}
	}
	r[0], r[1] = min(r[0], sendTS), max(r[1], sendTS)
	c.eras[pt.eraPos] = r
}

// snapWindow returns the window of the instance whose snapshot-port state is st,
// at address src on channel ch: the snapshot port's own range, widened to every
// datagram the publisher sent on any port in the same era.
func (e *Engine) snapWindow(src netip.Addr, ch uint8, st *snapCycleState) (start, end uint64) {
	start, end = st.windowStart, st.windowEnd
	if c := e.snapClocks[refdataKey{src: src, ch: ch}]; c != nil && c.orderID == st.orderID {
		if r, ok := c.eras[st.eraPos]; ok {
			start, end = min(start, r[0]), max(end, r[1])
		}
	}
	return start, end
}

// snapCycleObserve records one accepted snapshot-port datagram of the instance
// that pt tracks. classify calls it after it has counted the datagram's gap, and
// before the snapshot messages are read.
func (e *Engine) snapCycleObserve(pt *portTracker, f *wire.Frame) {
	if e.snapCycle(f.Header.ChannelID) == 0 {
		return
	}
	st := pt.snapCycle
	if st == nil {
		st = &snapCycleState{orderID: pt.order.id, eraPos: pt.eraPos,
			windowStart: f.Header.SendTS, windowEnd: f.Header.SendTS,
			startTaints: pt.taints, startCaptureEpoch: e.curCaptureEpoch,
			instr: make(map[uint32]*snapCycleInstr)}
		pt.snapCycle = st
	}
	st.cur = f.Header.SendTS
	if f.Header.SendTS > st.windowEnd {
		st.windowEnd = f.Header.SendTS
	}
	st.endSeq = f.Header.Sequence
}

// snapCycleTracker returns the snapshot-port tracker of the instance in front of
// the engine on channel ch, and its snapshot cycle state. Both are nil when the
// instance has no snapshot-port datagram in this era.
func (e *Engine) snapCycleTracker(ch uint8) (*portTracker, *snapCycleState) {
	pt, ok := e.ports[instanceKey{src: e.curSrc, port: core.PortSnapshot, ch: ch}]
	if !ok || pt.snapCycle == nil {
		return nil, nil
	}
	return pt, pt.snapCycle
}

// snapCycleReset records an InstrumentReset of the instance in front of the
// engine. The next snapshot of instrID with Anchor Seq equal to newAnchor is the
// recovery snapshot, and it is not periodic.
func (e *Engine) snapCycleReset(ch uint8, instrID uint32, newAnchor uint64) {
	if e.snapCycle(ch) == 0 {
		return
	}
	_, st := e.snapCycleTracker(ch)
	if st == nil {
		// No snapshot-port datagram from this address yet in this era, or the
		// publisher sends its snapshot port from another address. The recovery
		// snapshot then counts as periodic, which can only shorten an interval,
		// never lengthen one.
		return
	}
	in := st.get(instrID)
	in.recoveryAnchor, in.recoveryPending = newAnchor, true
}

func (st *snapCycleState) get(instrID uint32) *snapCycleInstr {
	in := st.instr[instrID]
	if in == nil {
		in = &snapCycleInstr{}
		st.instr[instrID] = in
	}
	return in
}

// snapCycleComplete records a completed snapshot group of instrID on the instance
// in front of the engine, and judges the interval that it closes. seq is the
// snapshot-port Sequence Number of the datagram that completed the group.
//
// A group counts when its SnapshotEnd names its own instrument. Its contents are
// the business of the group-structure and reconstruction rules: one defect gets
// one finding.
func (e *Engine) snapCycleComplete(ch uint8, instrID uint32, anchor, seq uint64) {
	cycle := e.snapCycle(ch)
	if cycle == 0 {
		return
	}
	pt, st := e.snapCycleTracker(ch)
	if st == nil {
		return
	}
	rule := e.snapCycleRule()
	in := st.get(instrID)
	if in.recoveryPending {
		switch {
		case anchor == in.recoveryAnchor:
			// The out-of-cycle recovery snapshot.
			in.recoveryPending = false
			return
		case anchor > in.recoveryAnchor:
			// A periodic snapshot after the reset. The recovery snapshot was
			// lost or was not sent, which RESET.* rules judge.
			in.recoveryPending = false
		}
	}
	ts := st.cur
	if !in.lastSet {
		e.snapCycleHead(pt, st, in, ch, instrID, ts, seq)
		in.last, in.lastSet = ts, true
		in.taints, in.captureEpoch = pt.taints, e.curCaptureEpoch
		return
	}
	if ts < in.last {
		// Send Timestamp moved back, which FRAME.SEND_TS_MONOTONIC reports. The
		// interval has no length to judge.
		in.last = ts
		in.taints, in.captureEpoch = pt.taints, e.curCaptureEpoch
		return
	}
	d := time.Duration(ts - in.last)
	in.intervals++
	st2, reason := e.snapCycleLoss(pt, in.taints, in.captureEpoch)
	if reason == "" {
		e.snapPassAdd(ch, d)
	}
	switch {
	case d <= cycle:
		e.passed(rule, core.PortSnapshot, seq, ch, instrID,
			fmt.Sprintf("instrument %d: %v between periodic snapshots, within the %v cycle", instrID, d, cycle))
	case reason != "":
		e.emitOwnReason(rule, st2, core.PortSnapshot, seq, ch, instrID,
			fmt.Sprintf("instrument %d: %v between periodic snapshots exceeds the %v cycle, but the snapshot port lost datagrams between them; check the path for loss",
				instrID, d, cycle), reason)
	default:
		e.Emit(rule, core.Violation, core.PortSnapshot, seq, ch, instrID,
			fmt.Sprintf("instrument %d: %v between periodic snapshots exceeds the %v cycle; %s", instrID, d, cycle, snapCycleHint(ch)))
	}
	in.last = ts
	in.taints, in.captureEpoch = pt.taints, e.curCaptureEpoch
}

// snapCycleHead judges the head of an instrument in the published set: the time
// from the start of its clock to its first periodic snapshot at ts. Only a head
// longer than its limit reports. A shorter one does not show a full interval.
func (e *Engine) snapCycleHead(pt *portTracker, st *snapCycleState, in *snapCycleInstr, ch uint8, instrID uint32, ts, seq uint64) {
	start, limit, ok := e.snapCycleClock(pt.src, st, ch, instrID)
	if !ok || ts <= start {
		return
	}
	d := time.Duration(ts - start)
	if d <= limit {
		return
	}
	rule := e.snapCycleRule()
	in.intervals++
	if status, reason := e.snapCycleLoss(pt, st.startTaints, st.startCaptureEpoch); reason != "" {
		e.emitOwnReason(rule, status, core.PortSnapshot, seq, ch, instrID,
			fmt.Sprintf("instrument %d: first periodic snapshot %v after its clock started, which exceeds %v, but the snapshot port lost datagrams in the window; check the path for loss",
				instrID, d, limit), reason)
		return
	}
	e.Emit(rule, core.Violation, core.PortSnapshot, seq, ch, instrID,
		fmt.Sprintf("instrument %d: in the published set and not snapshotted for %v, which exceeds %v; %s",
			instrID, d, limit, snapCycleHint(ch)))
}

// snapCycleSetFor returns the published set that the instance at src on channel
// ch reads, chosen as refdataState.forChannelKey chooses: the set of its own
// address, or, for an address that sends no refdata, the set that the channel
// froze last. ok is false when there is none.
func (e *Engine) snapCycleSetFor(src netip.Addr, ch uint8) (refdataKey, *snapCycleSetState, bool) {
	k := refdataKey{src: src, ch: ch}
	if s := e.snapCycleSets[k]; s != nil && s.ids != nil {
		return k, s, true
	}
	if _, own := e.ports[instanceKey{src: src, port: core.PortRefData, ch: ch}]; own {
		// The address sends refdata and has no frozen set yet. It is not judged
		// against another publisher's set.
		return refdataKey{}, nil, false
	}
	if lk, ok := e.snapCycleLatest[ch]; ok {
		if s := e.snapCycleSets[lk]; s != nil && s.ids != nil {
			return lk, s, true
		}
	}
	return refdataKey{}, nil, false
}

// snapCycleClock returns when instrID's clock starts on the instance at src, and
// the limit of its head. An instrument of the first set the run froze starts at
// the start of the window, with one cycle. An instrument that a set change added
// starts at the change, with two cycles (Session Lifecycle, item 6), unless the
// window starts later. ok is false when the instance reads no published set, or
// the instrument is not in it.
func (e *Engine) snapCycleClock(src netip.Addr, st *snapCycleState, ch uint8, instrID uint32) (start uint64, limit time.Duration, ok bool) {
	_, set, known := e.snapCycleSetFor(src, ch)
	if !known {
		return 0, 0, false
	}
	admitted, in := set.ids[instrID]
	if !in {
		return 0, 0, false
	}
	return e.snapClockFrom(src, st, ch, admitted)
}

// snapClockFrom is snapCycleClock for an instrument that entered the set at
// admitted (0 for the first set).
func (e *Engine) snapClockFrom(src netip.Addr, st *snapCycleState, ch uint8, admitted uint64) (uint64, time.Duration, bool) {
	cycle := e.snapCycle(ch)
	wStart, _ := e.snapWindow(src, ch, st)
	if admitted > wStart {
		return admitted, 2 * cycle, true
	}
	return wStart, cycle, true
}

// snapCycleLoss reports whether the instance's snapshot port lost a datagram
// since the marks were taken. reason is empty when it did not.
func (e *Engine) snapCycleLoss(pt *portTracker, taints, captureEpoch uint64) (core.Status, string) {
	switch {
	case e.captureLossSince(captureEpoch):
		return core.Unverifiable, core.ReasonCaptureLoss
	case pt.taints != taints:
		return core.Unverifiable, core.ReasonLoss
	}
	return core.Violation, ""
}

// snapCycleSummary records a Valid=1 ManifestSummary of the refdata instance k.
// The first summary of a new Manifest Seq is when the publisher announced the set
// change: the set freezes later, when the definitions of the new set are in.
func (e *Engine) snapCycleSummary(k refdataKey, seq uint16, sendTS uint64) {
	if e.snapCycle(k.ch) == 0 {
		return
	}
	s := e.snapCycleSetState(k)
	if !s.seqSet || s.seq != seq {
		s.seq, s.seqSet, s.seqTS = seq, true, sendTS
	}
}

func (e *Engine) snapCycleSetState(k refdataKey) *snapCycleSetState {
	if e.snapCycleSets == nil {
		e.snapCycleSets = make(map[refdataKey]*snapCycleSetState)
	}
	s := e.snapCycleSets[k]
	if s == nil {
		s = &snapCycleSetState{}
		e.snapCycleSets[k] = s
	}
	return s
}

// snapCycleManifest records a newly frozen published set of the refdata instance
// k, for Manifest Seq seq, frozen at Send Timestamp sendTS.
//
// The set changed when its first summary arrived (snapCycleSummary), or, with no
// summary seen for seq, at the freeze. An instrument that enters the set starts
// its clock then. An instrument that leaves the set is judged to then, on every
// snapshot instance that reads this set: it had a snapshot owed until the change,
// and none after it. The rules compare refdata Send Timestamps with snapshot-port
// ones: the ports of one publisher send from one host.
func (e *Engine) snapCycleManifest(k refdataKey, set map[uint32]struct{}, seq uint16, sendTS uint64) {
	if e.snapCycle(k.ch) == 0 {
		return
	}
	s := e.snapCycleSetState(k)
	changed := sendTS
	if s.seqSet && s.seq == seq && s.seqTS <= sendTS {
		changed = s.seqTS
	}

	// What each snapshot instance of the channel read before the change.
	type reader struct {
		key instanceKey
		pt  *portTracker
		ids map[uint32]uint64
	}
	var before []reader
	for _, key := range e.instancesOn(core.PortSnapshot) {
		pt := e.ports[key]
		if key.ch != k.ch || pt.snapCycle == nil {
			continue
		}
		var ids map[uint32]uint64
		if _, prev, ok := e.snapCycleSetFor(key.src, key.ch); ok {
			ids = prev.ids
		}
		before = append(before, reader{key, pt, ids})
	}

	next := make(map[uint32]uint64, len(set))
	first := s.ids == nil
	for id := range set {
		switch at, ok := s.ids[id]; {
		case ok:
			next[id] = at
		case first:
			next[id] = 0
		default:
			next[id] = changed
		}
	}
	s.ids = next
	if e.snapCycleLatest == nil {
		e.snapCycleLatest = make(map[uint8]refdataKey)
	}
	e.snapCycleLatest[k.ch] = k

	prevSrc := e.curSrc
	defer func() { e.curSrc = prevSrc }()
	for _, r := range before {
		_, now, ok := e.snapCycleSetFor(r.key.src, r.key.ch)
		if !ok || r.ids == nil {
			continue
		}
		e.curSrc = r.key.src
		for _, id := range slices.Sorted(maps.Keys(r.ids)) {
			if _, stays := now.ids[id]; stays {
				continue
			}
			e.snapCycleRemoved(r.pt, r.key.ch, id, r.ids[id], changed)
		}
	}
}

// snapCycleRemoved judges an instrument that left the published set at changed,
// on the instance that pt tracks, and drops its state. admitted is when it
// entered the set (0 for the first set).
func (e *Engine) snapCycleRemoved(pt *portTracker, ch uint8, id uint32, admitted, changed uint64) {
	st := pt.snapCycle
	rule := e.snapCycleRule()
	cycle := e.snapCycle(ch)
	in := st.instr[id]
	delete(st.instr, id)
	if in != nil && in.lastSet {
		var tail time.Duration
		if changed > in.last {
			tail = time.Duration(changed - in.last)
		}
		switch {
		case tail > cycle:
			if status, reason := e.snapCycleLoss(pt, in.taints, in.captureEpoch); reason != "" {
				e.emitOwnReason(rule, status, core.PortSnapshot, st.endSeq, ch, id,
					fmt.Sprintf("instrument %d: no periodic snapshot in the %v before it left the published set, but the snapshot port lost datagrams after its last one; check the path for loss", id, tail), reason)
				return
			}
			e.Emit(rule, core.Violation, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: no periodic snapshot in the %v before it left the published set, which exceeds the %v cycle; %s",
					id, tail, cycle, snapCycleHint(ch)))
		case in.intervals == 0:
			e.inapplicable(rule, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: left the published set %v after its only periodic snapshot, before a full cycle", id, tail))
		}
		return
	}
	start, limit, _ := e.snapClockFrom(pt.src, st, ch, admitted)
	var d time.Duration
	if changed > start {
		d = time.Duration(changed - start)
	}
	if d <= limit {
		e.inapplicable(rule, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: left the published set %v after its clock started, before a snapshot was due", id, d))
		return
	}
	if status, reason := e.snapCycleLoss(pt, st.startTaints, st.startCaptureEpoch); reason != "" {
		e.emitOwnReason(rule, status, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: not snapshotted in the %v before it left the published set, but the snapshot port lost datagrams in the window; check the path for loss", id, d), reason)
		return
	}
	e.Emit(rule, core.Violation, core.PortSnapshot, st.endSeq, ch, id,
		fmt.Sprintf("instrument %d: not snapshotted in the %v before it left the published set, which exceeds %v; %s",
			id, d, limit, snapCycleHint(ch)))
}

// snapCycleClose judges the open tails of the instance that pt tracks on
// channel ch, and discards its snapshot cycle state. Engine.curSrc must name the
// instance. It runs when the window of the era ends: before the snapshot port
// enters a new era, at end of run, and when the tracker is evicted (evicted is
// then true, and a tail cannot be a violation: the discarded buffer can hold the
// snapshot).
func (e *Engine) snapCycleClose(pt *portTracker, ch uint8, evicted bool) {
	st := pt.snapCycle
	cycle := e.snapCycle(ch)
	if st == nil || cycle == 0 {
		return
	}
	pt.snapCycle = nil
	rule := e.snapCycleRule()
	_, set, known := e.snapCycleSetFor(pt.src, ch)
	_, wEnd := e.snapWindow(pt.src, ch, st)
	if !known {
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, st.endSeq, ch, 0,
			fmt.Sprintf("channel %d: no published set was observed, so instruments the window did not snapshot are not known; bind --refdata-port to judge them", ch))
	}
	ids := slices.Collect(maps.Keys(st.instr))
	if known {
		for id := range set.ids {
			if _, ok := st.instr[id]; !ok {
				ids = append(ids, id)
			}
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		in := st.instr[id]
		if in != nil && in.lastSet {
			e.snapCycleTail(pt, st, in, ch, id, wEnd, known, evicted)
			continue
		}
		start, limit, ok := e.snapCycleClock(pt.src, st, ch, id)
		if !ok {
			// Only an InstrumentReset or a recovery snapshot of an instrument
			// outside the published set: no periodic snapshot is owed.
			continue
		}
		var d time.Duration
		if wEnd > start {
			d = time.Duration(wEnd - start)
		}
		switch {
		case d <= limit:
			e.unverified(rule, core.ReasonInsufficientWindow, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: not snapshotted in %v of window, which is not longer than %v; capture a longer window to judge it", id, d, limit))
		case evicted:
			e.unverified(rule, core.ReasonTruncated, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: not snapshotted in %v, but the tracker was evicted with its buffer", id, d))
		default:
			if status, reason := e.snapCycleLoss(pt, st.startTaints, st.startCaptureEpoch); reason != "" {
				e.emitOwnReason(rule, status, core.PortSnapshot, st.endSeq, ch, id,
					fmt.Sprintf("instrument %d: in the published set and not snapshotted in %v, but the snapshot port lost datagrams in the window; check the path for loss", id, d), reason)
				continue
			}
			e.Emit(rule, core.Violation, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: in the published set and not snapshotted in %v of window, which exceeds %v; %s",
					id, d, limit, snapCycleHint(ch)))
		}
	}
}

// snapCycleTail judges the open tail of one instrument that had a periodic
// snapshot in the window, which ends at wEnd.
func (e *Engine) snapCycleTail(pt *portTracker, st *snapCycleState, in *snapCycleInstr, ch uint8, id uint32, wEnd uint64, known, evicted bool) {
	rule := e.snapCycleRule()
	cycle := e.snapCycle(ch)
	var tail time.Duration
	if wEnd > in.last {
		tail = time.Duration(wEnd - in.last)
	}
	if tail <= cycle {
		if in.intervals == 0 {
			reason := core.ReasonInsufficientWindow
			if evicted {
				reason = core.ReasonTruncated
			}
			e.unverified(rule, reason, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: one periodic snapshot, and the %v of window after it is not longer than the %v cycle; capture a longer window to judge it",
					id, tail, cycle))
		}
		return
	}
	if known {
		if _, set, _ := e.snapCycleSetFor(pt.src, ch); set != nil {
			if _, ok := set.ids[id]; !ok {
				e.inapplicable(rule, core.PortSnapshot, st.endSeq, ch, id,
					fmt.Sprintf("instrument %d: not in the published set at the end of the window, so no snapshot is owed", id))
				return
			}
		}
	}
	switch {
	case evicted:
		e.unverified(rule, core.ReasonTruncated, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: no periodic snapshot in the last %v, but the tracker was evicted with its buffer", id, tail))
	case !known:
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: no periodic snapshot in the last %v of window, but no published set was observed to show that it stayed in the set; bind --refdata-port to judge it", id, tail))
	default:
		if status, reason := e.snapCycleLoss(pt, in.taints, in.captureEpoch); reason != "" {
			e.emitOwnReason(rule, status, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: no periodic snapshot in the last %v of window, but the snapshot port lost datagrams after its last one; check the path for loss", id, tail), reason)
			return
		}
		e.Emit(rule, core.Violation, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: no periodic snapshot in the last %v of window, which exceeds the %v cycle; %s", id, tail, cycle, snapCycleHint(ch)))
	}
}

// snapCycleEndRun closes the window of every snapshot-port instance at end of run.
func (e *Engine) snapCycleEndRun() {
	if !e.snapCycleOn() {
		return
	}
	for _, key := range e.instancesOn(core.PortSnapshot) {
		e.curSrc = key.src
		e.snapCycleClose(e.ports[key], key.ch, false)
	}
	e.curSrc = netip.Addr{}
}

// maxPassSamples bounds the interval samples that one instance keeps for its
// pass time. Past the bound the sampler keeps every second sample and doubles its
// stride, so the samples stay spread over the whole run. Max is exact.
const maxPassSamples = 4096

// passSampler holds the observed intervals between periodic snapshots of one
// instance: the time one instrument waited for the next pass.
type passSampler struct {
	n       uint64
	max     time.Duration
	stride  uint64
	samples []time.Duration
}

func (p *passSampler) add(d time.Duration) {
	p.n++
	p.max = max(p.max, d)
	if p.stride == 0 {
		p.stride = 1
	}
	if (p.n-1)%p.stride != 0 {
		return
	}
	p.samples = append(p.samples, d)
	if len(p.samples) < maxPassSamples {
		return
	}
	kept := p.samples[:0]
	for i := 0; i < len(p.samples); i += 2 {
		kept = append(kept, p.samples[i])
	}
	p.samples = kept
	p.stride *= 2
}

func (p *passSampler) p50() time.Duration {
	s := slices.Clone(p.samples)
	slices.Sort(s)
	return s[(len(s)-1)/2]
}

// snapPassAdd records one interval, without loss, of the instance in front of the
// engine.
func (e *Engine) snapPassAdd(ch uint8, d time.Duration) {
	k := instanceKey{src: e.curSrc, port: core.PortSnapshot, ch: ch}
	p := e.snapPass[k]
	if p == nil {
		if len(e.snapPass) >= maxChannelInstances {
			return
		}
		if e.snapPass == nil {
			e.snapPass = make(map[instanceKey]*passSampler)
		}
		p = &passSampler{}
		e.snapPass[k] = p
	}
	p.add(d)
}

// SnapshotPasses returns the observed pass time of each snapshot-port channel
// instance: the intervals between consecutive periodic snapshots of one
// instrument, over every era of the run. An interval with loss between its two
// ends is not in it. Empty unless --expect-snapshot-cycle gives a period. Sorted
// by Channel ID, then source IP address.
func (e *Engine) SnapshotPasses() []report.SnapshotPass {
	keys := slices.Collect(maps.Keys(e.snapPass))
	slices.SortFunc(keys, func(a, b instanceKey) int {
		if a.ch != b.ch {
			return int(a.ch) - int(b.ch)
		}
		return a.src.Compare(b.src)
	})
	out := make([]report.SnapshotPass, 0, len(keys))
	for _, k := range keys {
		p := e.snapPass[k]
		out = append(out, report.SnapshotPass{SourceAddr: k.src, ChannelID: k.ch,
			Intervals: p.n, P50: p.p50(), Max: p.max})
	}
	return out
}
