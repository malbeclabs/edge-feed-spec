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
// period. The period is not advertised in-band, so the rules run only when
// --expect-snapshot-cycle gives it. The flag value already includes the slack
// that the caller allows.
//
// **The unit is the channel instance.** Each publisher of a channel runs its own
// round robin (GLOSSARY.md, "Channel instance"), so the state is on the portTracker
// of the snapshot port. Two publishers that alternate on one Channel ID must not
// make each other look fast.
//
// **What one opportunity is.** For one instrument of one instance, in one era:
//
//   - each interval between two consecutive periodic snapshots. Longer than the
//     cycle is a violation, otherwise a pass.
//   - the head: from the start of the observed window, or from the instrument's
//     entry into the published set if that is later, to its first periodic
//     snapshot. Judged only when it is longer than the cycle, because a shorter
//     head does not show a complete interval.
//   - the open tail: from the last periodic snapshot to the end of the window.
//     Longer than the cycle is a violation. A publisher whose pass is longer than
//     the whole capture never closes an interval, so without this the rule could
//     never fail on the case it exists for.
//   - an instrument in the published set that the window never snapshotted. A
//     window longer than the cycle makes it a violation.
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
// the last datagram of the old era before the tracker enters the new one.

// snapCycleState is the snapshot cycle state of one channel instance on the
// snapshot port, for its current era.
type snapCycleState struct {
	// windowStart and windowEnd are the Send Timestamps of the first and the
	// latest datagram that this era classified on the instance. endSeq is the
	// Sequence Number of the latest one: it is the evidence for a tail.
	windowStart, windowEnd uint64
	endSeq                 uint64
	// cur is the Send Timestamp of the datagram in front of the engine.
	cur uint64
	// startTaints and startCaptureEpoch are the loss marks at windowStart.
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
	// intervals counts the closed intervals, of any outcome.
	intervals int
	// recoveryAnchor is the new anchor of the last InstrumentReset, while
	// recoveryPending is true.
	recoveryAnchor  uint64
	recoveryPending bool
}

// snapCycleOn reports whether the run evaluates the snapshot cycle rules.
func (e *Engine) snapCycleOn() bool {
	return e.cfg.ExpectSnapshotCycle > 0 &&
		(e.cfg.Feed == core.FeedMBO || e.cfg.Feed == core.FeedMBP)
}

// snapCycleRule returns the rule ID for the feed of the run.
func (e *Engine) snapCycleRule() string {
	if e.cfg.Feed == core.FeedMBP {
		return "MBP.SNAP.CYCLE_PERIOD"
	}
	return "SNAP.CYCLE_PERIOD"
}

// snapCycleObserve records one accepted snapshot-port datagram of the instance
// that pt tracks. classify calls it after it has counted the datagram's gap, and
// before the snapshot messages are read.
func (e *Engine) snapCycleObserve(pt *portTracker, f *wire.Frame) {
	if !e.snapCycleOn() {
		return
	}
	st := pt.snapCycle
	if st == nil {
		st = &snapCycleState{windowStart: f.Header.SendTS, windowEnd: f.Header.SendTS,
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
	if !e.snapCycleOn() {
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
	if !e.snapCycleOn() {
		return
	}
	pt, st := e.snapCycleTracker(ch)
	if st == nil {
		return
	}
	rule := e.snapCycleRule()
	cycle := e.cfg.ExpectSnapshotCycle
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
			fmt.Sprintf("instrument %d: %v between periodic snapshots, within --expect-snapshot-cycle %v", instrID, d, cycle))
	case reason != "":
		e.emitOwnReason(rule, st2, core.PortSnapshot, seq, ch, instrID,
			fmt.Sprintf("instrument %d: %v between periodic snapshots exceeds --expect-snapshot-cycle %v, but the snapshot port lost datagrams between them",
				instrID, d, cycle), reason)
	default:
		e.Emit(rule, core.Violation, core.PortSnapshot, seq, ch, instrID,
			fmt.Sprintf("instrument %d: %v between periodic snapshots exceeds --expect-snapshot-cycle %v", instrID, d, cycle))
	}
	in.last = ts
	in.taints, in.captureEpoch = pt.taints, e.curCaptureEpoch
}

// snapCycleHead judges the head of an instrument in the published set: the time
// from the start of its clock to its first periodic snapshot at ts. Only a head
// longer than the cycle reports. A shorter one does not show a full interval.
func (e *Engine) snapCycleHead(pt *portTracker, st *snapCycleState, in *snapCycleInstr, ch uint8, instrID uint32, ts, seq uint64) {
	start, ok := e.snapCycleClockStart(st, ch, instrID)
	if !ok || ts <= start {
		return
	}
	d := time.Duration(ts - start)
	if d <= e.cfg.ExpectSnapshotCycle {
		return
	}
	rule := e.snapCycleRule()
	in.intervals++
	if status, reason := e.snapCycleLoss(pt, st.startTaints, st.startCaptureEpoch); reason != "" {
		e.emitOwnReason(rule, status, core.PortSnapshot, seq, ch, instrID,
			fmt.Sprintf("instrument %d: first periodic snapshot %v after it was due to start, which exceeds --expect-snapshot-cycle %v, but the snapshot port lost datagrams in the window",
				instrID, d, e.cfg.ExpectSnapshotCycle), reason)
		return
	}
	e.Emit(rule, core.Violation, core.PortSnapshot, seq, ch, instrID,
		fmt.Sprintf("instrument %d: in the published set and not snapshotted for %v, which exceeds --expect-snapshot-cycle %v",
			instrID, d, e.cfg.ExpectSnapshotCycle))
}

// snapCycleClockStart returns when instrID's clock starts on the instance: the
// start of the observed window, or the instrument's entry into the published set
// if that is later. ok is false when the channel has no published set, or the
// instrument is not in it.
func (e *Engine) snapCycleClockStart(st *snapCycleState, ch uint8, instrID uint32) (uint64, bool) {
	set, known := e.snapCycleSet[ch]
	if !known {
		return 0, false
	}
	admitted, in := set[instrID]
	if !in {
		return 0, false
	}
	return max(st.windowStart, admitted), true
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

// snapCycleManifest records a newly frozen published set of channel ch, at Send
// Timestamp sendTS of the refdata datagram that froze it. An instrument that
// enters the set starts its clock at sendTS. The rules compare it with snapshot-port
// Send Timestamps: the ports of one publisher send from one host, and a later
// entry only shortens the head that a rule judges.
// An instrument that leaves it drops its state on every instance of the channel:
// the publisher no longer owes it a snapshot.
func (e *Engine) snapCycleManifest(ch uint8, set map[uint32]struct{}, sendTS uint64) {
	if !e.snapCycleOn() {
		return
	}
	if e.snapCycleSet == nil {
		e.snapCycleSet = make(map[uint8]map[uint32]uint64)
	}
	old := e.snapCycleSet[ch]
	next := make(map[uint32]uint64, len(set))
	for id := range set {
		if at, ok := old[id]; ok {
			next[id] = at
			continue
		}
		next[id] = sendTS
	}
	e.snapCycleSet[ch] = next
	for k, pt := range e.ports {
		if k.ch != ch || k.port != core.PortSnapshot || pt.snapCycle == nil {
			continue
		}
		for id := range pt.snapCycle.instr {
			if _, ok := set[id]; !ok {
				delete(pt.snapCycle.instr, id)
			}
		}
	}
}

// snapCycleClose judges the open tails of the instance that pt tracks on
// channel ch, and discards its snapshot cycle state. Engine.curSrc must name the
// instance. It runs when the window of the era ends: before the tracker enters a
// new era, at end of run, and when the tracker is evicted (evicted is then true,
// and a tail cannot be a violation: the discarded buffer can hold the snapshot).
func (e *Engine) snapCycleClose(pt *portTracker, ch uint8, evicted bool) {
	st := pt.snapCycle
	if st == nil || !e.snapCycleOn() {
		return
	}
	pt.snapCycle = nil
	rule := e.snapCycleRule()
	cycle := e.cfg.ExpectSnapshotCycle
	set, known := e.snapCycleSet[ch]
	if !known {
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, st.endSeq, ch, 0,
			fmt.Sprintf("channel %d: no published set was observed, so instruments the window did not snapshot are not known", ch))
	}
	ids := slices.Collect(maps.Keys(st.instr))
	for id := range set {
		if _, ok := st.instr[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		in := st.instr[id]
		if in != nil && in.lastSet {
			e.snapCycleTail(pt, st, in, ch, id, known, evicted)
			continue
		}
		start, ok := e.snapCycleClockStart(st, ch, id)
		if !ok {
			// Only an InstrumentReset or a recovery snapshot of an instrument
			// outside the published set: no periodic snapshot is owed.
			continue
		}
		var d time.Duration
		if st.windowEnd > start {
			d = time.Duration(st.windowEnd - start)
		}
		switch {
		case d <= cycle:
			e.unverified(rule, core.ReasonInsufficientWindow, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: not snapshotted in %v of window, which is not longer than --expect-snapshot-cycle %v", id, d, cycle))
		case evicted:
			e.unverified(rule, core.ReasonTruncated, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: not snapshotted in %v, but the tracker was evicted with its buffer", id, d))
		default:
			if status, reason := e.snapCycleLoss(pt, st.startTaints, st.startCaptureEpoch); reason != "" {
				e.emitOwnReason(rule, status, core.PortSnapshot, st.endSeq, ch, id,
					fmt.Sprintf("instrument %d: in the published set and not snapshotted in %v, but the snapshot port lost datagrams in the window", id, d), reason)
				continue
			}
			e.Emit(rule, core.Violation, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: in the published set and not snapshotted in %v of window, which exceeds --expect-snapshot-cycle %v",
					id, d, cycle))
		}
	}
}

// snapCycleTail judges the open tail of one instrument that had a periodic
// snapshot in the window.
func (e *Engine) snapCycleTail(pt *portTracker, st *snapCycleState, in *snapCycleInstr, ch uint8, id uint32, known, evicted bool) {
	rule := e.snapCycleRule()
	cycle := e.cfg.ExpectSnapshotCycle
	var tail time.Duration
	if st.windowEnd > in.last {
		tail = time.Duration(st.windowEnd - in.last)
	}
	if tail <= cycle {
		if in.intervals == 0 {
			reason := core.ReasonInsufficientWindow
			if evicted {
				reason = core.ReasonTruncated
			}
			e.unverified(rule, reason, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: one periodic snapshot, and the %v of window after it is not longer than --expect-snapshot-cycle %v",
					id, tail, cycle))
		}
		return
	}
	if known {
		if _, ok := e.snapCycleSet[ch][id]; !ok {
			e.inapplicable(rule, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: not in the published set at the end of the window, so no snapshot is owed", id))
			return
		}
	}
	switch {
	case evicted:
		e.unverified(rule, core.ReasonTruncated, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: no periodic snapshot in the last %v, but the tracker was evicted with its buffer", id, tail))
	case !known:
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: no periodic snapshot in the last %v of window, but no published set was observed to show that it stayed in the set", id, tail))
	default:
		if status, reason := e.snapCycleLoss(pt, in.taints, in.captureEpoch); reason != "" {
			e.emitOwnReason(rule, status, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: no periodic snapshot in the last %v of window, but the snapshot port lost datagrams after its last one", id, tail), reason)
			return
		}
		e.Emit(rule, core.Violation, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: no periodic snapshot in the last %v of window, which exceeds --expect-snapshot-cycle %v", id, tail, cycle))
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
// ends is not in it. Empty unless --expect-snapshot-cycle is set. Sorted by
// Channel ID, then source IP address.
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
