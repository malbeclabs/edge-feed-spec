package engine

import (
	"fmt"
	"net/netip"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
)

// mbpHeldMismatch is a MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT mismatch that
// waits for the mktdata series to reach the Anchor Seq of its group.
//
// **Why the verdict waits.** The snapshot is the state after every mktdata
// datagram with a Sequence Number at or below its Anchor Seq (spec, Snapshot
// Anchor Seq). An InstrumentReset is one of those datagrams. The publisher sends
// the reset first and the recovery group after it, but the two travel on
// different ports, so the engine can complete the group before it classifies the
// reset. The ladder that the group was compared with is then the one that the
// reset discards (#152). A reset does not move Per-Instrument Seq, so the check
// on Last Instrument Seq cannot see it.
//
// The engine holds the mismatch and decides it when the first of these comes:
//
//   - an InstrumentReset of the instrument with New Anchor Seq at or below the
//     anchor: the reset discards the compared ladder, so the result is
//     unverifiable, reason transition;
//   - the mktdata series reaches the anchor with no such reset: a violation, or
//     unverifiable, reason loss, when the channel lost a market-data datagram
//     between the baseline's Anchor Seq and the group's, which can be a lost
//     reset (#154);
//   - the mktdata series enters a later era, the channel enters a new era, or the
//     run ends: unverifiable, reason pending.
//
// A match does not wait. It shows that the deltas reconstruct the ladder.
type mbpHeldMismatch struct {
	ch       uint8
	instrID  uint32
	anchor   uint64
	snapSeq  uint64
	snapSrc  netip.Addr
	deltaSrc netip.Addr
	// order and eraPos are the era of the group, from the snapshot port tracker
	// of snapSrc. order is nil when that tracker is not known.
	order  *eraOrder
	eraPos uint64
	// baseAnchor, baseDropped and captureEpoch are the instrument's baseline
	// marks when the engine held the mismatch. A market-data loss after the
	// baseline, up to the anchor, makes the mismatch unverifiable, reason loss
	// (#154). See Engine.mbpLossSinceBase.
	baseAnchor   uint64
	baseDropped  uint64
	captureEpoch uint64
	detail       string
}

// maxMBPHeld bounds the mismatches that wait. Past it, the oldest one is decided
// as pending.
const maxMBPHeld = 1024

// holdMBPMismatch records a mismatch of the group in front of the engine. It
// returns false when the mktdata series already reached the anchor: the caller
// then emits the violation itself.
func (e *Engine) holdMBPMismatch(in *mbpInstr, ch uint8, instrID uint32, anchor, seq uint64, detail string) bool {
	h := mbpHeldMismatch{
		ch: ch, instrID: instrID, anchor: anchor, snapSeq: seq,
		snapSrc: e.curSrc, deltaSrc: e.curSrc, baseAnchor: in.baseAnchor, baseDropped: in.baseDropped,
		captureEpoch: in.baseCaptureEpoch, detail: detail,
	}
	if in.deltaSrc.IsValid() {
		h.deltaSrc = in.deltaSrc
	}
	if sp, ok := e.ports[instanceKey{src: e.curSrc, port: core.PortSnapshot, ch: ch}]; ok {
		h.order, h.eraPos = sp.order, sp.eraPos
	}
	if e.mbpHeldState(&h) == mbpHeldReached {
		return false
	}
	if len(e.mbpHeld) >= maxMBPHeld {
		e.decideMBPHeld(e.mbpHeld[0], core.Unverifiable, core.ReasonPending,
			fmt.Sprintf("more than %d mismatches waited for the delta port", maxMBPHeld))
		e.mbpHeld = e.mbpHeld[1:]
	}
	e.mbpHeld = append(e.mbpHeld, h)
	return true
}

type mbpHeldStatus int

const (
	mbpHeldWaiting mbpHeldStatus = iota
	mbpHeldReached
	mbpHeldEraPassed
)

// mbpHeldState reports where the mktdata series of h's delta address is.
//
// **The series must be in the era of the group.** Anchor Seq is a number of the
// group's era. The snapshot port can enter a new era before the mktdata port does,
// and a baseline from a snapshot alone sets Last Instrument Seq, so the diff can
// run with no delta of the new era. The mktdata Sequence Number of the old era is
// not comparable with the anchor. A delta address on another host keeps its own
// era order. An era wipe clears the delta address, so such an address always sent
// a delta of the group's era.
func (e *Engine) mbpHeldState(h *mbpHeldMismatch) mbpHeldStatus {
	mk, ok := e.ports[instanceKey{src: h.deltaSrc, port: core.PortMktData, ch: h.ch}]
	if !ok || mk.lastSeq == nil {
		return mbpHeldWaiting
	}
	if h.order != nil && mk.order == h.order {
		switch {
		case mk.eraPos < h.eraPos:
			return mbpHeldWaiting
		case mk.eraPos > h.eraPos:
			return mbpHeldEraPassed
		}
	}
	if *mk.lastSeq >= h.anchor {
		return mbpHeldReached
	}
	return mbpHeldWaiting
}

// drainMBPHeld decides the mismatches of channel ch that the mktdata datagram the
// engine just classified lets it decide.
func (e *Engine) drainMBPHeld(ch uint8) {
	if len(e.mbpHeld) == 0 {
		return
	}
	kept := e.mbpHeld[:0]
	for _, h := range e.mbpHeld {
		if h.ch != ch {
			kept = append(kept, h)
			continue
		}
		switch e.mbpHeldState(&h) {
		case mbpHeldReached:
			if lost, reason := e.mbpLossSinceBase(ch, h.baseAnchor, h.anchor, h.baseDropped, h.captureEpoch); lost {
				e.decideMBPHeld(h, core.Unverifiable, reason,
					fmt.Sprintf("the channel lost a market-data datagram between the baseline's Anchor Seq %d and the group's %d, and a lost InstrumentReset discards the ladder; %s", h.baseAnchor, h.anchor, h.detail))
				continue
			}
			e.decideMBPHeld(h, core.Violation, "", h.detail)
		case mbpHeldEraPassed:
			e.decideMBPHeld(h, core.Unverifiable, core.ReasonPending,
				fmt.Sprintf("the delta port entered a later era before it reached the group's Anchor Seq %d; %s", h.anchor, h.detail))
		default:
			kept = append(kept, h)
		}
	}
	e.mbpHeld = kept
}

// dropMBPHeldForReset decides the mismatches of instrument instrID on channel ch
// whose group a reset from the address in front of the engine, with New Anchor
// Seq newAnchor, follows.
func (e *Engine) dropMBPHeldForReset(ch uint8, instrID uint32, newAnchor uint64) {
	if len(e.mbpHeld) == 0 {
		return
	}
	kept := e.mbpHeld[:0]
	for _, h := range e.mbpHeld {
		if h.ch == ch && h.instrID == instrID && h.deltaSrc == e.curSrc && newAnchor <= h.anchor {
			e.decideMBPHeld(h, core.Unverifiable, core.ReasonTransition,
				fmt.Sprintf("an InstrumentReset with New Anchor Seq %d, at or before the group's Anchor Seq %d, discards the ladder the group was compared with", newAnchor, h.anchor))
			continue
		}
		kept = append(kept, h)
	}
	e.mbpHeld = kept
}

// flushMBPHeld decides as pending every mismatch that still waits, on channel ch,
// or on every channel when all is true.
func (e *Engine) flushMBPHeld(ch uint8, all bool, why string) {
	if len(e.mbpHeld) == 0 {
		return
	}
	kept := e.mbpHeld[:0]
	for _, h := range e.mbpHeld {
		if !all && h.ch != ch {
			kept = append(kept, h)
			continue
		}
		e.decideMBPHeld(h, core.Unverifiable, core.ReasonPending,
			fmt.Sprintf("%s before the delta port reached the group's Anchor Seq %d; %s", why, h.anchor, h.detail))
	}
	e.mbpHeld = kept
}

// decideMBPHeld emits the verdict of h. It names the group's address and
// snapshot-port Sequence Number, not the datagram in front of the engine, which
// did not decide the comparison alone.
func (e *Engine) decideMBPHeld(h mbpHeldMismatch, st core.Status, reason, detail string) {
	src := e.curSrc
	e.curSrc = h.snapSrc
	defer func() { e.curSrc = src }()
	e.withoutEvidence(func() {
		// The reason is final: the datagram in front of the engine did not decide
		// it, so its captureDirty flag must not rename it.
		e.emitOwnReason("MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT", st, core.PortSnapshot, h.snapSeq, h.ch, h.instrID, detail, reason)
	})
}
