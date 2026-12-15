package engine

import (
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"net/netip"
	"slices"
	"sort"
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
//     The first set of an era whose start the capture did not see can include
//     an instrument that a change just before the window added. Its head is
//     unverifiable, reason cold_start, when it is longer than one cycle and
//     not longer than two (snapColdHead), and judged against two cycles after
//     that.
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
//   - Loss on the snapshot port of the instance between the two ends of an
//     interval, a head or a tail: a lost datagram can have carried the snapshot
//     that was due. Reason loss, or capture_loss when the capture admits the
//     drop. Each gap is kept as the span of Send Timestamps that the lost
//     datagrams can be in (snapGap), so loss outside the span judged, before an
//     instrument's clock started or after an interval closed, stops nothing.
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
// The InstrumentReset travels on mktdata, whose reorder buffer drains
// independently of the snapshot port's, so the recovery snapshot can complete
// first. A completed group therefore waits until the publisher's mktdata series
// reaches its Anchor Seq (snapDone). The resets are kept per publisher and era,
// not on the snapshot-port state, so a reset before the first snapshot-port
// datagram counts.
//
// **The published set is the publisher's and the era's.** It is kept per refdata
// instance (source IP address, Channel ID) and era, and dropped with its
// reference-data state. An instrument outside a known set owes no snapshot, so
// its groups start no clock.
//
// **A set change is known before its set freezes.** The set freezes when every
// definition of the new Manifest Seq is in, about one definition cycle after the
// change. The publisher can snapshot an instrument that the change adds in that
// time. So while a Valid=1 Manifest Seq change waits for its freeze, each
// completed group of an instrument outside the known set is kept (snapCycleState.
// early). At the freeze, the kept groups of each instrument that the change
// added, sent at or after the change, are judged in order, before any later
// group: the head ends at the first of them. The other kept groups are
// discarded, and so are all of them when the era ends first. A group that
// finds no room (maxSnapEarly) is recorded, and a span across it gives no
// verdict.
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
	// taints is portTracker.taints at the last datagram observed, and
	// captureLossNow the engine's capture-loss count when it was classified. A
	// taint at the next datagram that the admitted drops do not account for is
	// a gap of the series between the two (see gaps). Each admitted drop adds a
	// taint when it arrives, not where the datagrams it lost were, and the
	// publisher's clock places the drops themselves (snapClockEra.stamps).
	taints         uint64
	captureLossNow uint64
	// gaps holds the spans of Send Timestamps in which the snapshot port lost
	// datagrams, in order. See snapCycleLossIn.
	gaps gapSet
	// open is the snapshot group in flight on this instance, for the
	// market-by-price feed. The engine's own open group is keyed by channel and
	// shared by every publisher of it, so it cannot say which publisher
	// completed a group.
	open    snapOpen
	pending []snapDone
	instr   map[uint32]*snapCycleInstr
	// early holds the completed groups of instruments outside the known set,
	// in order, while a set change waits for its freeze (snapSetEra.changing).
	// snapCycleManifest judges or discards them at the freeze. earlyDropped is
	// the Send Timestamp of the latest group of each instrument that early had
	// no room for.
	early        []snapDone
	earlyDropped map[uint32]uint64
}

// snapGap is a span (from, to) of Send Timestamps that a lost datagram can be
// in: between the two datagrams around a gap in the snapshot port's Sequence
// Number series (capture is false), or between the publisher's last datagram
// stamped before an admitted capture drop and its first datagram stamped after it
// (capture is true).
type snapGap struct {
	from, to uint64
	capture  bool
}

// maxSnapGaps bounds the gaps of one era. Past it the two neighboring gaps with
// the shortest loss-free stretch between them merge into one span, which can only
// make more verdicts unverifiable (gapSet.add).
const maxSnapGaps = 1024

// snapOpen is the market-by-price group in flight on one instance.
type snapOpen struct {
	instrID uint32
	anchor  uint64
	set     bool
}

// snapDone is a completed snapshot group that waits until the instance's
// mktdata series reaches its Anchor Seq. Only then can the engine tell a
// recovery snapshot from a periodic one: the InstrumentReset travels on
// mktdata, and its reorder buffer drains independently of the snapshot port's.
type snapDone struct {
	instrID    uint32
	anchor, ts uint64
	seq        uint64
}

// maxSnapPending bounds the waiting groups of one instance. Past it the oldest
// is judged as periodic, the reading that can only shorten an interval.
const maxSnapPending = 65536

// maxSnapEarly bounds the groups of one instance that wait for a set change to
// freeze (snapCycleState.early). Past it a group is not kept, and only its Send
// Timestamp is recorded (snapCycleState.earlyDropped). A head or an interval
// that spans it is unverifiable, reason truncated: the dropped group can have
// been the snapshot that was due. A variable so that a test can lower it.
var maxSnapEarly = 65536

// snapCycleInstr is the snapshot cycle state of one instrument on one instance.
type snapCycleInstr struct {
	// last is the Send Timestamp of the last periodic snapshot. lastSet is false
	// until the first one.
	last    uint64
	lastSet bool
	// intervals counts the judged intervals and heads, of any outcome.
	intervals int
	// dropped is the Send Timestamp of the latest group that the engine did not
	// keep before the set froze (maxSnapEarly), or 0. The next span judged
	// across it cannot be a violation.
	dropped uint64
}

// droppedIn reports whether a group that the engine did not keep lies inside the
// span from from to to. The kept groups all come before the dropped ones, and
// the judged groups after the freeze all come after them, so the latest one
// decides.
func (in *snapCycleInstr) droppedIn(from, to uint64) bool {
	return in != nil && in.dropped > from && in.dropped < to
}

// droppedNote is the detail of a span that a dropped group makes unverifiable.
func droppedNote(id uint32, d time.Duration, limit time.Duration) string {
	return fmt.Sprintf("instrument %d: %v without a judged periodic snapshot exceeds %v, but the engine did not keep a snapshot in that span while the set change waited for its freeze", id, d, limit)
}

// snapSetEra is the published set of one refdata instance in one era.
type snapSetEra struct {
	orderID, eraPos uint64
	// ids maps each instrument of the frozen set to the Send Timestamp of the set
	// change that added it. 0 marks the first set of the era: its instruments
	// were in the set before the window opened. nil until the first freeze.
	ids map[uint32]uint64
	// changedUnfrozen is set when the era saw a second Valid=1 Manifest Seq
	// before its first freeze. The first frozen set then can include
	// instruments that the change added, and the engine cannot tell which.
	changedUnfrozen bool
	// seq is the latest Valid=1 Manifest Seq seen, and seqTS the Send Timestamp of
	// its first summary: the moment the publisher announced the set change.
	seq    uint16
	seqSet bool
	seqTS  uint64
	// frozenSeq is the Manifest Seq of the frozen set in ids.
	frozenSeq uint16
}

// changing reports whether a Valid=1 Manifest Seq change of the frozen set waits
// for its freeze.
func (s *snapSetEra) changing() bool {
	return s.ids != nil && s.seqSet && s.seq != s.frozenSeq
}

// snapCycleSetState is the published set that the snapshot cycle rules read for
// one refdata instance (source IP address, Channel ID), as the reference-data
// state keys it: the set of its current era, and of the era before it, which a
// snapshot port that has not entered the new era yet still reads.
type snapCycleSetState struct {
	cur, prev *snapSetEra
}

// snapResetState holds the InstrumentResets of one publisher (source IP address,
// Channel ID) in one era whose recovery snapshot has not been judged: the
// instrument, the new anchor and the reset's Send Timestamp.
type snapResetState struct {
	orderID, eraPos uint64
	anchors         map[uint32]snapReset
}

// snapReset is one InstrumentReset: the recovery snapshot has Anchor Seq equal
// to anchor and is sent at ts or later. A group sent before ts is periodic, even
// with the same Anchor Seq.
type snapReset struct {
	anchor, ts uint64
}

// snapClock is the record of one publisher (source IP address, Channel ID) on
// all its ports, for each era of its era order.
type snapClock struct {
	orderID uint64
	eras    map[uint64]*snapClockEra // by eraPos
}

// snapClockEra is the record of one publisher in one era.
type snapClockEra struct {
	// first and last are the Send Timestamp range of its datagrams on all ports.
	first, last uint64
	// mktdata and snapshot are true once a datagram of the era came on that port.
	// judged is true once snapCycleSilent has judged the era.
	mktdata, snapshot, judged bool
	// started is true when a datagram of the era had Sequence Number 0: the
	// capture saw the publisher start the era (a publisher start resets each
	// port's series to 0).
	started bool
	// stamps holds the capture-loss counts stamped on the datagrams of the era,
	// in order, with what places each admitted drop in time. capGaps holds those
	// places. See snapStamp and snapCycleStamp.
	stamps  []snapStamp
	capGaps gapSet
}

// snapStamp is one capture-loss count k stamped on datagrams of an era. lo and
// hi are the Send Timestamp range of those datagrams. from and to place the
// drops between the count before k and k: from is the latest Send Timestamp
// stamped with a lower count, and to the earliest stamped with k or a higher
// one. A lost datagram was sent between the two. For the first count they are
// unused.
type snapStamp struct {
	k        uint64
	lo, hi   uint64
	from, to uint64
}

// maxSnapStamps bounds the capture-loss counts one era keeps. Past it the two
// oldest merge: the drops between them are already in capGaps, and stay there.
const maxSnapStamps = 1024

// gapSet is a set of gaps kept sorted and disjoint: a gap added over others
// merges with them. A query is a binary search, so its cost does not grow with
// the number of gaps.
type gapSet struct {
	g []snapGap
}

// add adds n, merged with every gap it overlaps or touches. Past maxSnapGaps the
// two neighboring gaps with the shortest loss-free stretch between them merge into
// one closed span, which can only make more verdicts unverifiable.
//
// The shortest stretch, not the oldest pair. A merge loses the loss-free stretch
// between the two gaps, and a verdict reads only a stretch longer than the cycle.
// The shortest stretch is the one least likely to be such a stretch: when the
// gaps come closer together than the cycle, the merge changes no verdict. A merge
// of the oldest pair lost a long silence early in the era as soon as many gaps
// came later. Ties merge the older pair.
func (s *gapSet) add(n snapGap) {
	if n.from > n.to {
		n.from, n.to = n.to, n.from
	}
	i := sort.Search(len(s.g), func(i int) bool { return s.g[i].to >= n.from })
	j := i
	for j < len(s.g) && s.g[j].from <= n.to {
		n.from, n.to = min(n.from, s.g[j].from), max(n.to, s.g[j].to)
		n.capture = n.capture || s.g[j].capture
		j++
	}
	s.g = slices.Replace(s.g, i, j, n)
	if len(s.g) > maxSnapGaps {
		k := 0
		for i := 1; i+1 < len(s.g); i++ {
			if s.g[i+1].from-s.g[i].to < s.g[k+1].from-s.g[k].to {
				k = i
			}
		}
		a, b := s.g[k], s.g[k+1]
		s.g[k+1] = snapGap{from: a.from, to: b.to, capture: a.capture || b.capture}
		s.g = slices.Delete(s.g, k, k+1)
	}
}

// overlap returns the gaps that overlap the span from from to to, in order.
func (s *gapSet) overlap(from, to uint64) []snapGap {
	i := sort.Search(len(s.g), func(i int) bool { return s.g[i].to > from })
	j := sort.Search(len(s.g), func(i int) bool { return s.g[i].from >= to })
	if j < i {
		j = i
	}
	return s.g[i:j]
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
// port, in its era, with the capture-loss count stamped on it. It widens the
// snapshot cycle window (see snapWindow) and places admitted capture drops in
// time (see snapCaptureGaps).
func (e *Engine) snapCycleTouch(pt *portTracker, port core.Port, ch uint8, seq, sendTS uint64) {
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
		if c != nil {
			e.snapCycleSilentAll(k, c)
		}
		c = &snapClock{orderID: pt.order.id, eras: make(map[uint64]*snapClockEra)}
		e.snapClocks[k] = c
	}
	r := c.eras[pt.eraPos]
	if r == nil {
		if len(c.eras) >= maxSnapClockEras {
			old := slices.Min(slices.Collect(maps.Keys(c.eras)))
			e.snapCycleSilent(k, c.orderID, old, c.eras[old])
			delete(c.eras, old)
		}
		r = &snapClockEra{first: sendTS, last: sendTS}
		c.eras[pt.eraPos] = r
	}
	r.first, r.last = min(r.first, sendTS), max(r.last, sendTS)
	switch port {
	case core.PortMktData:
		r.mktdata = true
	case core.PortSnapshot:
		r.snapshot = true
	}
	if seq == 0 {
		r.started = true
	}
	r.stamp(e.curCaptureEpoch, sendTS)
}

// stamp records a datagram of the era sent at ts and stamped with capture-loss
// count k, and widens the places of the drops it bounds. from rises with the
// count and so does to, so each loop stops at the first place it does not
// change: the cost of a datagram does not grow with the number of counts.
func (r *snapClockEra) stamp(k, ts uint64) {
	i, found := slices.BinarySearchFunc(r.stamps, k, func(a snapStamp, k uint64) int {
		switch {
		case a.k < k:
			return -1
		case a.k > k:
			return 1
		}
		return 0
	})
	if found {
		r.stamps[i].lo, r.stamps[i].hi = min(r.stamps[i].lo, ts), max(r.stamps[i].hi, ts)
	} else {
		n := snapStamp{k: k, lo: ts, hi: ts, to: ts}
		if i > 0 {
			for _, p := range r.stamps[:i] {
				n.from = max(n.from, p.hi)
			}
			for _, q := range r.stamps[i:] {
				n.to = min(n.to, q.lo)
			}
		}
		r.stamps = slices.Insert(r.stamps, i, n)
		if i > 0 {
			r.capGaps.add(snapGap{from: n.from, to: n.to, capture: true})
		}
	}
	// A count at or below k: its drops came before this datagram, which was
	// sent at ts.
	for j := i; j > 0 && r.stamps[j].to > ts; j-- {
		r.stamps[j].to = ts
		r.capGaps.add(snapGap{from: r.stamps[j].from, to: ts, capture: true})
	}
	// A count above k: its drops came after this datagram.
	for j := i + 1; j < len(r.stamps) && r.stamps[j].from < ts; j++ {
		r.stamps[j].from = ts
		r.capGaps.add(snapGap{from: ts, to: r.stamps[j].to, capture: true})
	}
	if len(r.stamps) > maxSnapStamps {
		a, b := r.stamps[0], r.stamps[1]
		b.lo, b.hi = min(a.lo, b.lo), max(a.hi, b.hi)
		r.stamps[1] = b
		r.stamps = slices.Delete(r.stamps, 0, 1)
	}
}

// snapClockEraOf returns the record of the publisher at src on channel ch in the
// era of st, or nil.
func (e *Engine) snapClockEraOf(src netip.Addr, ch uint8, orderID, eraPos uint64) *snapClockEra {
	if c := e.snapClocks[refdataKey{src: src, ch: ch}]; c != nil && c.orderID == orderID {
		return c.eras[eraPos]
	}
	return nil
}

// snapCaptureOpen returns the place of a drop that the capture admitted after
// the publisher's last datagram of era r: after that datagram.
func (e *Engine) snapCaptureOpen(r *snapClockEra) (snapGap, bool) {
	if r == nil || len(r.stamps) == 0 || !e.captureLossSince(r.stamps[len(r.stamps)-1].k) {
		return snapGap{}, false
	}
	return snapGap{from: r.last, to: math.MaxUint64, capture: true}, true
}

// snapWindow returns the window of the instance whose snapshot-port state is st,
// at address src on channel ch: the snapshot port's own range, widened to every
// datagram the publisher sent on any port in the same era.
func (e *Engine) snapWindow(src netip.Addr, ch uint8, st *snapCycleState) (start, end uint64) {
	start, end = st.windowStart, st.windowEnd
	if r := e.snapClockEraOf(src, ch, st.orderID, st.eraPos); r != nil {
		start, end = min(start, r.first), max(end, r.last)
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
	ts := f.Header.SendTS
	st := pt.snapCycle
	if st == nil {
		st = &snapCycleState{orderID: pt.order.id, eraPos: pt.eraPos,
			windowStart: ts, windowEnd: ts,
			taints: pt.taints, captureLossNow: e.captureLossEpoch,
			instr: make(map[uint32]*snapCycleInstr)}
		pt.snapCycle = st
		// The era already lost datagrams before its first one here: the port
		// entered it behind a run of stragglers. Anything before this datagram
		// may be missing. A capture drop is placed by the publisher's clock.
		if pt.dirtyWindow && !pt.captureDirty {
			st.addGap(0, ts, false)
		}
	} else {
		// A taint that the admitted drops do not account for is a gap of the
		// series (or a corrupt datagram) before this datagram.
		if pt.taints-st.taints > e.captureLossEpoch-st.captureLossNow {
			st.addGap(st.cur, ts, false)
		}
	}
	st.taints, st.captureLossNow = pt.taints, e.captureLossEpoch
	st.cur = ts
	if ts > st.windowEnd {
		st.windowEnd = ts
	}
	st.endSeq = f.Header.Sequence
}

func (st *snapCycleState) addGap(from, to uint64, capture bool) {
	st.gaps.add(snapGap{from: from, to: to, capture: capture})
}

// snapCycleLossIn decides whether loss stops the verdict on a span from from to
// to that is longer than its limit. first is the limit of the stretch that
// starts at from (the head limit for a head, the cycle otherwise), and cycle the
// limit of every later stretch.
//
// A lost datagram lies in a gap (snapGap). The span is cut at each gap into
// stretches with no possible loss. A stretch longer than its limit shows the
// violation by itself: whatever the gaps held, no snapshot came in it. Only when
// every stretch is within its limit can loss explain the span, and the verdict is
// unverifiable, reason loss, or capture_loss when an admitted drop is among the
// gaps. lossy is true when any gap overlaps the span: the interval is then not a
// clean pass-time sample.
func (e *Engine) snapCycleLossIn(src netip.Addr, ch uint8, st *snapCycleState, from, to uint64, first, cycle time.Duration) (lossy bool, reason string) {
	r := e.snapClockEraOf(src, ch, st.orderID, st.eraPos)
	seqGaps := st.gaps.overlap(from, to)
	var capGaps []snapGap
	if r != nil {
		capGaps = r.capGaps.overlap(from, to)
	}
	open, hasOpen := e.snapCaptureOpen(r)
	hasOpen = hasOpen && open.from < to && open.to > from
	if len(seqGaps) == 0 && len(capGaps) == 0 && !hasOpen {
		return false, ""
	}
	if to <= from || time.Duration(to-from) <= first {
		// Within its limit: only lossy is read.
		return true, ""
	}
	captured := len(capGaps) > 0 || hasOpen
	// Walk the gaps of both sets in order of start, the open one last.
	at, limit := from, first
	step := func(g snapGap) bool {
		g.from, g.to = max(g.from, from), min(g.to, to)
		if g.from > at && time.Duration(g.from-at) > limit {
			return true
		}
		if g.to > at {
			at, limit = g.to, cycle
		}
		return false
	}
	for len(seqGaps) > 0 || len(capGaps) > 0 {
		var g snapGap
		if len(capGaps) == 0 || (len(seqGaps) > 0 && seqGaps[0].from <= capGaps[0].from) {
			g, seqGaps = seqGaps[0], seqGaps[1:]
		} else {
			g, capGaps = capGaps[0], capGaps[1:]
		}
		if step(g) {
			return true, ""
		}
	}
	if hasOpen && step(open) {
		return true, ""
	}
	if to > at && time.Duration(to-at) > limit {
		return true, ""
	}
	if captured {
		return true, core.ReasonCaptureLoss
	}
	return true, core.ReasonLoss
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

// snapCycleReset records an InstrumentReset of the publisher in front of the
// engine, which a mktdata datagram carried. The next snapshot of instrID with
// Anchor Seq equal to newAnchor is the recovery snapshot, and it is not periodic.
// The record is the publisher's and its era's, not the snapshot port's: the
// reset can come before the snapshot port's first datagram.
func (e *Engine) snapCycleReset(ch uint8, instrID uint32, newAnchor, sendTS uint64) {
	if e.snapCycle(ch) == 0 {
		return
	}
	mk, ok := e.ports[instanceKey{src: e.curSrc, port: core.PortMktData, ch: ch}]
	if !ok {
		return
	}
	k := refdataKey{src: e.curSrc, ch: ch}
	r := e.snapResets[k]
	if r == nil || r.orderID != mk.order.id || r.eraPos != mk.eraPos {
		if e.snapResets == nil {
			e.snapResets = make(map[refdataKey]*snapResetState)
		}
		if r == nil && len(e.snapResets) >= maxChannelInstances {
			return
		}
		r = &snapResetState{orderID: mk.order.id, eraPos: mk.eraPos, anchors: make(map[uint32]snapReset)}
		e.snapResets[k] = r
	}
	r.anchors[instrID] = snapReset{anchor: newAnchor, ts: sendTS}
	// The reset discards any open snapshot group of the instrument.
	if _, st := e.snapCycleTracker(ch); st != nil && st.open.set && st.open.instrID == instrID {
		st.open = snapOpen{}
	}
}

// snapCycleBegin records a market-by-price SnapshotBegin on the instance in
// front of the engine.
func (e *Engine) snapCycleBegin(ch uint8, instrID uint32, anchor uint64) {
	if e.snapCycle(ch) == 0 {
		return
	}
	if _, st := e.snapCycleTracker(ch); st != nil {
		st.open = snapOpen{instrID: instrID, anchor: anchor, set: true}
	}
}

// snapCycleEnd records a market-by-price SnapshotEnd on the instance in front of
// the engine. It completes the instance's own group when the End names its
// instrument.
func (e *Engine) snapCycleEnd(ch uint8, instrID uint32, seq uint64) {
	if e.snapCycle(ch) == 0 {
		return
	}
	_, st := e.snapCycleTracker(ch)
	if st == nil || !st.open.set {
		return
	}
	open := st.open
	st.open = snapOpen{}
	if open.instrID == instrID {
		e.snapCycleComplete(ch, instrID, open.anchor, seq)
	}
}

// snapCycleComplete records a completed snapshot group of instrID on the instance
// in front of the engine. seq is the snapshot-port Sequence Number of the
// datagram that completed it.
//
// A group counts when its SnapshotEnd names its own instrument. Its contents are
// the business of the group-structure and reconstruction rules: one defect gets
// one finding.
//
// The verdict waits until the publisher's mktdata series reaches the group's
// Anchor Seq (see snapDone), and the groups of the instance are judged in the
// order they completed.
func (e *Engine) snapCycleComplete(ch uint8, instrID uint32, anchor, seq uint64) {
	if e.snapCycle(ch) == 0 {
		return
	}
	pt, st := e.snapCycleTracker(ch)
	if st == nil {
		return
	}
	st.pending = append(st.pending, snapDone{instrID: instrID, anchor: anchor, ts: st.cur, seq: seq})
	if len(st.pending) > maxSnapPending {
		e.snapCycleJudge(pt, st, ch, st.pending[0])
		st.pending = st.pending[1:]
	}
	e.snapCycleDrain(pt, st, ch, false)
}

// snapCycleMktdata runs after the engine classified a mktdata datagram of the
// publisher in front of it: the groups waiting for that point of the series can
// now be judged.
func (e *Engine) snapCycleMktdata(ch uint8) {
	if e.snapCycle(ch) == 0 {
		return
	}
	if pt, st := e.snapCycleTracker(ch); st != nil && len(st.pending) > 0 {
		e.snapCycleDrain(pt, st, ch, false)
	}
}

// snapCycleDrain judges the waiting groups whose Anchor Seq the mktdata series
// has reached, in order, and stops at the first that it has not reached. all
// judges every waiting group: the window is closing, and no later mktdata
// datagram of the era will come.
func (e *Engine) snapCycleDrain(pt *portTracker, st *snapCycleState, ch uint8, all bool) {
	n := 0
	for _, d := range st.pending {
		if !all && !e.snapMktdataReached(pt.src, ch, st, d.anchor) {
			break
		}
		e.snapCycleJudge(pt, st, ch, d)
		n++
	}
	st.pending = st.pending[n:]
}

// snapMktdataReached reports whether the publisher's mktdata series has been
// classified to anchor in the snapshot port's era, or cannot get there: its
// mktdata is in another era order or a later era.
func (e *Engine) snapMktdataReached(src netip.Addr, ch uint8, st *snapCycleState, anchor uint64) bool {
	mk, ok := e.ports[instanceKey{src: src, port: core.PortMktData, ch: ch}]
	switch {
	case !ok:
		// No mktdata from this address yet: an InstrumentReset can still come.
		return false
	case mk.order.id != st.orderID || mk.eraPos > st.eraPos:
		return true
	case mk.eraPos < st.eraPos:
		return false
	}
	return mk.lastSeq != nil && *mk.lastSeq >= anchor
}

// snapCycleJudge judges one completed group: a recovery snapshot is skipped, and
// a periodic one closes the interval since the instrument's last one.
// Engine.curSrc must name the instance.
func (e *Engine) snapCycleJudge(pt *portTracker, st *snapCycleState, ch uint8, d snapDone) {
	if r := e.snapResets[refdataKey{src: pt.src, ch: ch}]; r != nil && r.orderID == st.orderID && r.eraPos == st.eraPos {
		if a, ok := r.anchors[d.instrID]; ok && d.ts >= a.ts {
			switch {
			case d.anchor == a.anchor:
				// The out-of-cycle recovery snapshot.
				delete(r.anchors, d.instrID)
				return
			case d.anchor > a.anchor:
				// A periodic snapshot after the reset. The recovery snapshot was
				// lost or was not sent, which RESET.* rules judge.
				delete(r.anchors, d.instrID)
			}
		}
	}
	// An instrument outside a known published set owes no periodic snapshot, so
	// its groups start no clock. While a set change waits for its freeze, the
	// instrument can be one that the change adds: its group is kept for the
	// freeze (snapCycleManifest).
	if set, known := e.snapCycleSetFor(pt.src, ch, st); known {
		if _, in := set.ids[d.instrID]; !in {
			if set.changing() {
				if len(st.early) < maxSnapEarly {
					st.early = append(st.early, d)
				} else {
					if st.earlyDropped == nil {
						st.earlyDropped = make(map[uint32]uint64)
					}
					st.earlyDropped[d.instrID] = max(st.earlyDropped[d.instrID], d.ts)
				}
			}
			return
		}
	}
	e.snapCyclePeriodic(pt, st, ch, d)
}

// snapCyclePeriodic judges one periodic group of an instrument in the published
// set, or of any instrument when no set is known: the head, or the interval
// since the instrument's last periodic group. Engine.curSrc must name the
// instance.
func (e *Engine) snapCyclePeriodic(pt *portTracker, st *snapCycleState, ch uint8, d snapDone) {
	rule := e.snapCycleRule()
	cycle := e.snapCycle(ch)
	in := st.instr[d.instrID]
	if in == nil {
		in = &snapCycleInstr{}
		st.instr[d.instrID] = in
	}
	if !in.lastSet {
		e.snapCycleHead(st, in, ch, d)
		in.last, in.lastSet = d.ts, true
		return
	}
	if d.ts < in.last {
		// Send Timestamp moved back, which FRAME.SEND_TS_MONOTONIC reports. The
		// interval has no length to judge.
		in.last = d.ts
		return
	}
	dur := time.Duration(d.ts - in.last)
	in.intervals++
	lossy, reason := e.snapCycleLossIn(pt.src, ch, st, in.last, d.ts, cycle, cycle)
	dropped := in.droppedIn(in.last, d.ts)
	if dropped {
		in.dropped = 0
	}
	if !lossy && !dropped {
		e.snapPassAdd(ch, dur)
	}
	switch {
	case dur <= cycle:
		e.passed(rule, core.PortSnapshot, d.seq, ch, d.instrID,
			fmt.Sprintf("instrument %d: %v between periodic snapshots, within the %v cycle", d.instrID, dur, cycle))
	case dropped:
		e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, d.seq, ch, d.instrID,
			droppedNote(d.instrID, dur, cycle), core.ReasonTruncated)
	case reason != "":
		e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, d.seq, ch, d.instrID,
			fmt.Sprintf("instrument %d: %v between periodic snapshots exceeds the %v cycle, but the snapshot port lost datagrams between them; check the path for loss",
				d.instrID, dur, cycle), reason)
	default:
		e.Emit(rule, core.Violation, core.PortSnapshot, d.seq, ch, d.instrID,
			fmt.Sprintf("instrument %d: %v between periodic snapshots exceeds the %v cycle; %s", d.instrID, dur, cycle, snapCycleHint(ch)))
	}
	in.last = d.ts
}

// snapCycleHead judges the head of an instrument in the published set: the time
// from the start of its clock to its first periodic snapshot. Only a head longer
// than its limit reports. A shorter one does not show a full interval.
func (e *Engine) snapCycleHead(st *snapCycleState, in *snapCycleInstr, ch uint8, d snapDone) {
	start, limit, cold, ok := e.snapCycleClock(e.curSrc, st, ch, d.instrID)
	if !ok || d.ts <= start {
		return
	}
	dur := time.Duration(d.ts - start)
	dropped := in.droppedIn(start, d.ts)
	if dropped {
		in.dropped = 0
	}
	if dur <= limit {
		return
	}
	rule := e.snapCycleRule()
	in.intervals++
	cycle := limit
	limit, within := snapColdHead(cold, dur, limit)
	if dropped && !within {
		e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, d.seq, ch, d.instrID,
			droppedNote(d.instrID, dur, limit), core.ReasonTruncated)
		return
	}
	if within {
		e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, d.seq, ch, d.instrID,
			snapColdHeadNote(d.instrID, dur, cycle), core.ReasonColdStart)
		return
	}
	if _, reason := e.snapCycleLossIn(e.curSrc, ch, st, start, d.ts, limit, e.snapCycle(ch)); reason != "" {
		e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, d.seq, ch, d.instrID,
			fmt.Sprintf("instrument %d: first periodic snapshot %v after its clock started, which exceeds %v, but the snapshot port lost datagrams in that span; check the path for loss",
				d.instrID, dur, limit), reason)
		return
	}
	e.Emit(rule, core.Violation, core.PortSnapshot, d.seq, ch, d.instrID,
		fmt.Sprintf("instrument %d: in the published set and not snapshotted for %v, which exceeds %v; %s",
			d.instrID, dur, limit, snapCycleHint(ch)))
}

// snapCycleSetFor returns the published set that the instance at src on channel
// ch reads in the era of st, chosen as refdataState.forChannelKey chooses: the
// set of its own address in the same era, or, for an address that sends no
// refdata, the set that the channel froze last. known is false when there is
// none.
func (e *Engine) snapCycleSetFor(src netip.Addr, ch uint8, st *snapCycleState) (set *snapSetEra, known bool) {
	k := refdataKey{src: src, ch: ch}
	_, ownTracker := e.ports[instanceKey{src: src, port: core.PortRefData, ch: ch}]
	if s := e.snapCycleSets[k]; s != nil || ownTracker {
		if s == nil {
			// The address sends refdata and has no set yet. It is not judged
			// against another publisher's set.
			return nil, false
		}
		for _, era := range []*snapSetEra{s.cur, s.prev} {
			if era != nil && era.ids != nil && era.orderID == st.orderID && era.eraPos == st.eraPos {
				return era, true
			}
		}
		// The address's set belongs to another era. Its reference data has not
		// established the set of this one.
		return nil, false
	}
	if lk, ok := e.snapCycleLatest[ch]; ok {
		if s := e.snapCycleSets[lk]; s != nil && s.cur != nil && s.cur.ids != nil {
			return s.cur, true
		}
	}
	return nil, false
}

// snapCycleClock returns when instrID's clock starts on the instance at src, and
// the limit of its head. An instrument of the first set of the era starts at the
// start of the window, with one cycle. An instrument that a set change added
// starts at the change, with two cycles (Session Lifecycle, item 6), unless the
// window starts later. When the set changed before the era's first freeze, every
// instrument of that first set starts at the change (see snapCycleManifest). ok
// is false when the instance reads no published set, or
// the instrument is not in it.
func (e *Engine) snapCycleClock(src netip.Addr, st *snapCycleState, ch uint8, instrID uint32) (start uint64, limit time.Duration, cold, ok bool) {
	set, known := e.snapCycleSetFor(src, ch, st)
	if !known {
		return 0, 0, false, false
	}
	admitted, in := set.ids[instrID]
	if !in {
		return 0, 0, false, false
	}
	start, limit, cold = e.snapClockFrom(src, st, ch, admitted)
	return start, limit, cold, true
}

// snapClockFrom is snapCycleClock for an instrument that entered the set at
// admitted (0 for the first set of the era). An era whose start the capture saw
// (snapEraStarted) gives its first set two cycles too.
//
// cold is true for the first set of an era whose start the capture did not see.
// The set can have changed just before the window opened, after the last change
// the capture can see, and an instrument that change added is owed its first
// snapshot only two cycles after it. So a head of that set longer than its limit
// of one cycle, but not longer than two, is unverifiable, reason cold_start (see
// snapColdHead). A longer one is judged against two cycles.
func (e *Engine) snapClockFrom(src netip.Addr, st *snapCycleState, ch uint8, admitted uint64) (start uint64, limit time.Duration, cold bool) {
	cycle := e.snapCycle(ch)
	wStart, _ := e.snapWindow(src, ch, st)
	switch {
	case admitted > wStart:
		return admitted, 2 * cycle, false
	case e.snapEraStarted(src, ch, st):
		// The capture saw the publisher start the era. Its window starts at its
		// first datagram of the era, which can be reference data sent before its
		// snapshot loop starts, so its first cycle can end only after the cycle
		// in progress.
		return wStart, 2 * cycle, false
	}
	return wStart, cycle, true
}

// snapColdHead reads a head of d, longer than its limit, of an instrument whose
// clock snapClockFrom returned as cold. It returns the limit to judge the head
// against, two cycles, and whether the head is within it, which makes it
// unverifiable, reason cold_start: the instrument can have entered the set just
// before the window. For a clock that is not cold it returns limit unchanged.
func snapColdHead(cold bool, d, limit time.Duration) (time.Duration, bool) {
	if !cold {
		return limit, false
	}
	return 2 * limit, d <= 2*limit
}

// snapColdHeadNote is the detail of a head that snapColdHead finds within two
// cycles.
func snapColdHeadNote(id uint32, d, cycle time.Duration) string {
	return fmt.Sprintf("instrument %d: not snapshotted for %v from the start of the window, which exceeds the %v cycle but not two cycles; the capture did not see the set change that can have added it just before the window, and the publisher can take until the end of the next cycle (Session Lifecycle, item 6)", id, d, cycle)
}

// snapEraStarted reports whether the capture saw the publisher start the era of
// st: the era follows another era of the publisher in the capture (a restart),
// or a datagram of the era had Sequence Number 0. Each port's series starts at
// 0, and resets to 0 when the Reset Count changes, so a 0 marks the start of the
// era for a new publisher, a publisher that took over on a new address, or a
// restart.
func (e *Engine) snapEraStarted(src netip.Addr, ch uint8, st *snapCycleState) bool {
	if st.eraPos > 1 {
		return true
	}
	r := e.snapClockEraOf(src, ch, st.orderID, st.eraPos)
	return r != nil && r.started
}

// snapSetEraFor returns the set of the refdata instance k in the era of its
// refdata tracker, and starts a new one when the tracker entered another era.
// The set of the era before is kept for a snapshot port that has not entered the
// new era yet.
func (e *Engine) snapSetEraFor(k refdataKey) *snapSetEra {
	var orderID, eraPos uint64
	if pt, ok := e.ports[instanceKey{src: k.src, port: core.PortRefData, ch: k.ch}]; ok {
		orderID, eraPos = pt.order.id, pt.eraPos
	}
	if e.snapCycleSets == nil {
		e.snapCycleSets = make(map[refdataKey]*snapCycleSetState)
	}
	s := e.snapCycleSets[k]
	if s == nil {
		s = &snapCycleSetState{}
		e.snapCycleSets[k] = s
	}
	if s.cur == nil || s.cur.orderID != orderID || s.cur.eraPos != eraPos {
		// The set of the era before the previous one leaves now. A silent era
		// that reads it is judged first, while it is still here.
		e.snapCycleSilentSet(k, s.prev)
		s.prev, s.cur = s.cur, &snapSetEra{orderID: orderID, eraPos: eraPos}
	}
	return s.cur
}

// snapCycleSummary records a Valid=1 ManifestSummary of the refdata instance k.
// The first summary of a new Manifest Seq is when the publisher announced the set
// change: the set freezes later, when the definitions of the new set are in.
func (e *Engine) snapCycleSummary(k refdataKey, seq uint16, sendTS uint64) {
	if e.snapCycle(k.ch) == 0 {
		return
	}
	s := e.snapSetEraFor(k)
	if !s.seqSet || s.seq != seq {
		if s.seqSet && s.ids == nil {
			s.changedUnfrozen = true
		}
		s.seq, s.seqSet, s.seqTS = seq, true, sendTS
	}
}

// snapCycleDropSet forgets the set of a refdata instance whose state the engine
// dropped (refdataState.drop). A set with no state behind it no longer applies.
func (e *Engine) snapCycleDropSet(k refdataKey) {
	if s := e.snapCycleSets[k]; s != nil {
		e.snapCycleSilentSet(k, s.prev)
		e.snapCycleSilentSet(k, s.cur)
	}
	delete(e.snapCycleSets, k)
	if e.snapCycleLatest[k.ch] == k {
		delete(e.snapCycleLatest, k.ch)
	}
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
	s := e.snapSetEraFor(k)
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
		r := reader{key: key, pt: pt}
		if prev, ok := e.snapCycleSetFor(key.src, key.ch, pt.snapCycle); ok {
			r.ids = prev.ids
		}
		before = append(before, r)
	}
	// The groups that completed before the change are judged first, on the set
	// they completed in. One that still waits for mktdata is read as periodic:
	// the reading that can only shorten an interval.
	prevSrc := e.curSrc
	defer func() { e.curSrc = prevSrc }()
	for _, r := range before {
		e.curSrc = r.key.src
		e.snapCycleDrain(r.pt, r.pt.snapCycle, r.key.ch, true)
	}

	next := make(map[uint32]uint64, len(set))
	first := s.ids == nil
	for id := range set {
		switch at, ok := s.ids[id]; {
		case ok:
			next[id] = at
		case first && s.changedUnfrozen:
			// The set changed before the capture froze it: a capture that
			// joins a running publisher freezes only when it has every
			// definition, about one definition cycle later. Any instrument
			// of this set can be one the change added, so each starts at the
			// change, with two cycles. That can only make a head longer.
			next[id] = changed
		case first:
			next[id] = 0
		default:
			next[id] = changed
		}
	}
	s.ids = next
	s.frozenSeq = seq
	if e.snapCycleLatest == nil {
		e.snapCycleLatest = make(map[uint8]refdataKey)
	}
	e.snapCycleLatest[k.ch] = k

	for _, r := range before {
		now, ok := e.snapCycleSetFor(r.key.src, r.key.ch, r.pt.snapCycle)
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

	// The groups that came after the change and before this freeze, of the
	// instruments that the change added, are judged now, in order: they are
	// before every group still to come. A head ends at the first of them. A
	// group sent before the change came after a change that this one
	// superseded, and the head starts at this one.
	for _, r := range before {
		st := r.pt.snapCycle
		if len(st.early) == 0 && len(st.earlyDropped) == 0 {
			continue
		}
		if now, ok := e.snapCycleSetFor(r.key.src, r.key.ch, st); !ok || now != s {
			continue
		}
		early, dropped := st.early, st.earlyDropped
		st.early, st.earlyDropped = nil, nil
		e.curSrc = r.key.src
		for _, d := range early {
			if _, in := s.ids[d.instrID]; in && d.ts >= changed {
				e.snapCyclePeriodic(r.pt, st, r.key.ch, d)
			}
		}
		// A dropped group is later than every kept one, so it is recorded on the
		// instrument after the kept ones are judged.
		for id, ts := range dropped {
			if _, in := s.ids[id]; !in || ts < changed {
				continue
			}
			in := st.instr[id]
			if in == nil {
				in = &snapCycleInstr{}
				st.instr[id] = in
			}
			in.dropped = ts
		}
	}
}

// snapCycleRemoved judges an instrument that left the published set at changed,
// on the instance that pt tracks, and drops its state. admitted is when it
// entered the set (0 for the first set of the era).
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
		case tail > cycle && in.droppedIn(in.last, changed):
			e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, st.endSeq, ch, id,
				droppedNote(id, tail, cycle), core.ReasonTruncated)
		case tail > cycle:
			if _, reason := e.snapCycleLossIn(pt.src, ch, st, in.last, changed, cycle, cycle); reason != "" {
				e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, st.endSeq, ch, id,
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
	start, limit, cold := e.snapClockFrom(pt.src, st, ch, admitted)
	var d time.Duration
	if changed > start {
		d = time.Duration(changed - start)
	}
	if d <= limit {
		e.inapplicable(rule, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: left the published set %v after its clock started, before a snapshot was due", id, d))
		return
	}
	headCycle := limit
	limit, within := snapColdHead(cold, d, limit)
	if within {
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, st.endSeq, ch, id,
			snapColdHeadNote(id, d, headCycle))
		return
	}
	if in.droppedIn(start, changed) {
		e.unverified(rule, core.ReasonTruncated, core.PortSnapshot, st.endSeq, ch, id,
			droppedNote(id, d, limit))
		return
	}
	if _, reason := e.snapCycleLossIn(pt.src, ch, st, start, changed, limit, cycle); reason != "" {
		e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: not snapshotted in the %v before it left the published set, but the snapshot port lost datagrams in that span; check the path for loss", id, d), reason)
		return
	}
	e.Emit(rule, core.Violation, core.PortSnapshot, st.endSeq, ch, id,
		fmt.Sprintf("instrument %d: not snapshotted in the %v before it left the published set, which exceeds %v; %s",
			id, d, limit, snapCycleHint(ch)))
}

// snapCycleClose judges the waiting groups and the open tails of the instance
// that pt tracks on channel ch, and discards its snapshot cycle state.
// Engine.curSrc must name the instance. It runs when the window of the era
// ends: before the snapshot port enters a new era, at end of run, and when the
// tracker is evicted (evicted is then true, and a tail cannot be a violation: the
// discarded buffer can hold the snapshot).
func (e *Engine) snapCycleClose(pt *portTracker, ch uint8, evicted bool) {
	st := pt.snapCycle
	cycle := e.snapCycle(ch)
	if st == nil || cycle == 0 {
		return
	}
	// No later mktdata datagram of this era comes to settle the waiting groups,
	// so each is read as periodic: the reading that can only shorten an interval.
	e.snapCycleDrain(pt, st, ch, true)
	pt.snapCycle = nil
	rule := e.snapCycleRule()
	set, known := e.snapCycleSetFor(pt.src, ch, st)
	_, wEnd := e.snapWindow(pt.src, ch, st)
	if !known {
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, st.endSeq, ch, 0,
			fmt.Sprintf("channel %d: no published set was observed in this era, so instruments the window did not snapshot are not known; bind --refdata-port to judge them", ch))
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
			e.snapCycleTail(st, in, ch, id, wEnd, set, known, evicted)
			continue
		}
		start, limit, cold, ok := e.snapCycleClock(pt.src, st, ch, id)
		if !ok {
			continue
		}
		var d time.Duration
		if wEnd > start {
			d = time.Duration(wEnd - start)
		}
		headCycle := limit
		judged, within := snapColdHead(cold, d, limit)
		switch {
		case d <= limit:
			e.unverified(rule, core.ReasonInsufficientWindow, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: not snapshotted in %v of window, which is not longer than %v; capture a longer window to judge it", id, d, limit))
		case evicted:
			e.unverified(rule, core.ReasonTruncated, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: not snapshotted in %v, but the tracker was evicted with its buffer", id, d))
		case within:
			e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, st.endSeq, ch, id,
				snapColdHeadNote(id, d, headCycle))
		case in.droppedIn(start, wEnd):
			e.unverified(rule, core.ReasonTruncated, core.PortSnapshot, st.endSeq, ch, id,
				droppedNote(id, d, judged))
		default:
			limit := judged
			if _, reason := e.snapCycleLossIn(pt.src, ch, st, start, wEnd, limit, cycle); reason != "" {
				e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, st.endSeq, ch, id,
					fmt.Sprintf("instrument %d: in the published set and not snapshotted in %v, but the snapshot port lost datagrams in that span; check the path for loss", id, d), reason)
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
func (e *Engine) snapCycleTail(st *snapCycleState, in *snapCycleInstr, ch uint8, id uint32, wEnd uint64, set *snapSetEra, known, evicted bool) {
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
		if _, ok := set.ids[id]; !ok {
			e.inapplicable(rule, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: not in the published set at the end of the window, so no snapshot is owed", id))
			return
		}
	}
	switch {
	case evicted:
		e.unverified(rule, core.ReasonTruncated, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: no periodic snapshot in the last %v, but the tracker was evicted with its buffer", id, tail))
	case in.droppedIn(in.last, wEnd):
		e.unverified(rule, core.ReasonTruncated, core.PortSnapshot, st.endSeq, ch, id,
			droppedNote(id, tail, cycle))
	case !known:
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: no periodic snapshot in the last %v of window, but no published set was observed to show that it stayed in the set; bind --refdata-port to judge it", id, tail))
	default:
		if _, reason := e.snapCycleLossIn(e.curSrc, ch, st, in.last, wEnd, cycle, cycle); reason != "" {
			e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, st.endSeq, ch, id,
				fmt.Sprintf("instrument %d: no periodic snapshot in the last %v of window, but the snapshot port lost datagrams after its last one; check the path for loss", id, tail), reason)
			return
		}
		e.Emit(rule, core.Violation, core.PortSnapshot, st.endSeq, ch, id,
			fmt.Sprintf("instrument %d: no periodic snapshot in the last %v of window, which exceeds the %v cycle; %s", id, tail, cycle, snapCycleHint(ch)))
	}
}

// snapCycleEndRun closes the window of every snapshot-port instance at end of
// run, and judges every era in which a publisher sent mktdata and no snapshot.
func (e *Engine) snapCycleEndRun() {
	if !e.snapCycleOn() {
		return
	}
	for _, key := range e.instancesOn(core.PortSnapshot) {
		e.curSrc = key.src
		e.snapCycleClose(e.ports[key], key.ch, false)
	}
	keys := slices.Collect(maps.Keys(e.snapClocks))
	slices.SortFunc(keys, func(a, b refdataKey) int {
		if a.ch != b.ch {
			return int(a.ch) - int(b.ch)
		}
		return a.src.Compare(b.src)
	})
	for _, k := range keys {
		e.snapCycleSilentAll(k, e.snapClocks[k])
	}
	e.curSrc = netip.Addr{}
}

// snapCycleSilentSet judges the silent era of publisher k that reads set, if
// there is one, before set is dropped.
func (e *Engine) snapCycleSilentSet(k refdataKey, set *snapSetEra) {
	if set == nil || e.snapCycle(k.ch) == 0 {
		return
	}
	if c := e.snapClocks[k]; c != nil && c.orderID == set.orderID {
		e.snapCycleSilent(k, c.orderID, set.eraPos, c.eras[set.eraPos])
	}
}

// snapCycleSilentAll judges each era of clock c that snapCycleSilent judges.
func (e *Engine) snapCycleSilentAll(k refdataKey, c *snapClock) {
	for _, pos := range slices.Sorted(maps.Keys(c.eras)) {
		e.snapCycleSilent(k, c.orderID, pos, c.eras[pos])
	}
}

// snapCycleSilent judges an era in which the publisher k sent mktdata and its
// snapshot port sent no datagram. No snapshot-port state exists for such an era,
// so snapCycleClose never sees it. It is the stalled snapshot port in its
// plainest form: each instrument of the published set was never snapshotted in
// the publisher's window. A run that binds no snapshot port judges nothing here.
func (e *Engine) snapCycleSilent(k refdataKey, orderID, eraPos uint64, r *snapClockEra) {
	cycle := e.snapCycle(k.ch)
	if r == nil || r.judged || !r.mktdata || r.snapshot || cycle == 0 || e.cfg.NoSnapshotPort {
		return
	}
	r.judged = true
	prevSrc := e.curSrc
	defer func() { e.curSrc = prevSrc }()
	e.curSrc = k.src
	st := &snapCycleState{orderID: orderID, eraPos: eraPos, windowStart: r.first, windowEnd: r.last}
	rule := e.snapCycleRule()
	set, known := e.snapCycleSetFor(k.src, k.ch, st)
	if !known {
		e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, 0, k.ch, 0,
			fmt.Sprintf("channel %d: the snapshot port sent no datagram in this era and no published set was observed, so the instruments that were owed a snapshot are not known; bind --refdata-port to judge them", k.ch))
		return
	}
	for _, id := range slices.Sorted(maps.Keys(set.ids)) {
		start, limit, cold := e.snapClockFrom(k.src, st, k.ch, set.ids[id])
		var d time.Duration
		if r.last > start {
			d = time.Duration(r.last - start)
		}
		if d <= limit {
			e.unverified(rule, core.ReasonInsufficientWindow, core.PortSnapshot, 0, k.ch, id,
				fmt.Sprintf("instrument %d: the snapshot port sent no datagram in %v of window, which is not longer than %v; capture a longer window to judge it", id, d, limit))
			continue
		}
		headCycle := limit
		limit, within := snapColdHead(cold, d, limit)
		if within {
			e.unverified(rule, core.ReasonColdStart, core.PortSnapshot, 0, k.ch, id,
				snapColdHeadNote(id, d, headCycle))
			continue
		}
		if _, reason := e.snapCycleLossIn(k.src, k.ch, st, start, r.last, limit, cycle); reason != "" {
			e.emitOwnReason(rule, core.Unverifiable, core.PortSnapshot, 0, k.ch, id,
				fmt.Sprintf("instrument %d: the snapshot port sent no datagram in %v, but the capture lost datagrams in that span; check the capture for loss", id, d), reason)
			continue
		}
		e.Emit(rule, core.Violation, core.PortSnapshot, 0, k.ch, id,
			fmt.Sprintf("instrument %d: in the published set, and the snapshot port sent no datagram in %v of the publisher's window, which exceeds %v; %s",
				id, d, limit, snapCycleHint(k.ch)))
	}
}

// maxPassSamples bounds the interval samples that one instance keeps for its
// pass time. Past the bound the sampler keeps a uniform random sample of every
// interval so far (a reservoir), from a fixed seed so that one input gives one
// report. Max is exact.
const maxPassSamples = 4096

// passSampler holds the observed intervals between periodic snapshots of one
// instance: the time one instrument waited for the next pass.
//
// **A reservoir, not a stride.** Keeping every k-th interval reads one phase of
// a repeating pattern: a round robin whose intervals repeat with the period of
// the stride reports one of them as the median.
type passSampler struct {
	n       uint64
	max     time.Duration
	samples []time.Duration
	rng     *rand.Rand
}

func (p *passSampler) add(d time.Duration) {
	p.n++
	p.max = max(p.max, d)
	if len(p.samples) < maxPassSamples {
		p.samples = append(p.samples, d)
		return
	}
	if p.rng == nil {
		p.rng = rand.New(rand.NewPCG(0x5eed, 0xc1c1e))
	}
	if j := p.rng.Uint64N(p.n); j < maxPassSamples {
		p.samples[j] = d
	}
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
