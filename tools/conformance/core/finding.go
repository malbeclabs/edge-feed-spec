package core

import (
	"net/netip"
	"time"
)

type Severity int

const (
	Info Severity = iota
	Should
	Must
)

func (s Severity) String() string {
	switch s {
	case Must:
		return "must"
	case Should:
		return "should"
	default:
		return "info"
	}
}

type Status int

const (
	Pass         Status = iota
	Violation           // confirmed, verified publisher non-conformance
	Suspected           // first oracle mismatch, awaiting confirmation; does not fail CI
	Unverifiable        // loss/cold-start/reorder/bound-subset made the check unprovable
	NA                  // rule not applicable (e.g. required port unbound)
)

func (s Status) CountsAsViolation() bool { return s == Violation }

type StateKind int

const (
	StateNone StateKind = iota
	// StateCounters is a counter the engine keys on the channel, or on the
	// channel and the instrument. Every path of the channel advances it.
	StateCounters
	StateOrderIDSet
	StateFullBook
	StateRefdata
	StateSnapshotGroup
	// StateInstanceCounters is a counter the engine keys on the channel instance.
	// It lives on engine.portTracker: the sequence series, the Reset Count, the
	// Send Timestamp baseline and the Heartbeat baseline. A tier-2 rule that reads
	// only the message in front of it is also of this kind, because it judges
	// one path and a tier-2 rule cannot be StateNone. The snapshot cycle rules
	// (SNAP.CYCLE_PERIOD, MBP.SNAP.CYCLE_PERIOD) are of this kind too: their clock
	// is on the snapshot port's portTracker. They also read the channel's
	// published set, which only removes instruments from judgment.
	StateInstanceCounters
	// StateMBOInstance is the market-by-order state, which engine.mbos keys on
	// (source IP address, Channel ID): the per-instrument sequence, the Batch ID,
	// the snapshot anchors and groups, the reconstructed book and the round robin.
	// The key holds no destination port, so the state spans the three port roles
	// of one publisher of the channel: three channel instances (GLOSSARY.md), one
	// source IP address. Its verdicts are about that publisher's datagrams, so a
	// rule that reads it judges that publisher. Other paths can still change the
	// state: a refdata freeze at another address, for a publisher that sends no
	// refdata of its own, and a corrupt snapshot datagram from any address, which
	// marks every open group dirty. Both only prune or downgrade, and neither is a
	// verdict about the other address.
	StateMBOInstance
)

// InstanceScoped reports whether a rule that holds this kind of state judges one
// CHANNEL INSTANCE — "one path's view of one channel, keyed (source IP address,
// Channel ID, destination port)" (GLOSSARY.md). If it does not, the rule judges
// the channel.
//
// This decides whether a finding names a publisher. The rule catalog decides
// it, and the place that emits the finding does not. The two are different:
// REFDATA.NEVER_REACHES_READY fires during the classification of one datagram,
// but every path of the channel fills the set that it judges (see
// refdataUnclassifiedWithin). The path that delivered the last datagram did not
// cause the verdict.
//
// The split follows the key of the state that each rule reads:
//
//   - StateNone judges the datagram in front of it and nothing else. Its subject
//     is the path that sent that datagram.
//   - StateInstanceCounters is state on engine.portTracker, and engine.ports keys
//     it on the instance. The glossary names the sequence series and the Reset
//     Count as the two things an instance owns. Two publishers that serve one
//     channel each advance their own. MBP.DELTA.ABSOLUTE_APPLY is also of this
//     kind: it reads the fields of one message and no state between messages.
//     So are the snapshot cycle rules: the glossary names the snapshot cycle as
//     the third thing an instance owns, and its clock is on the tracker of the
//     snapshot port.
//   - StateCounters is state that engine.mbp keys on the channel, or on the
//     channel and the instrument: the per-instrument sequence and the snapshot
//     anchors. Two publishers that serve one channel advance the same counter.
//     The datagram in front of the engine can thus complete a verdict that its
//     peer started. The Manifest Seq is in this kind too, but engine.refdata keys
//     it on the instance (source IP address and Channel ID); its rules stay here,
//     and so report no source IP address, until the catalog moves them.
//   - StateOrderIDSet, StateFullBook, StateSnapshotGroup and StateRefdata are
//     reconstructed state. They have the same keys as StateCounters: the
//     market-by-price state from every path of the channel, and the
//     reference-data state from one instance, whose rules have not moved.
//   - StateMBOInstance is the market-by-order state of one publisher of a channel,
//     keyed (source IP address, Channel ID) across its port roles. It names the
//     same source IP address as the channel instances of that publisher. The
//     engine sets the source address in front of it for each verdict, also at end
//     of run and at eviction, where it visits the instances one by one.
//
// A rule moves to StateInstanceCounters only when all the state that it reads is
// on the portTracker, and to StateMBOInstance only when all of it is in the
// mboState of one (source IP address, Channel ID), with the reference data that it
// reads for its instruments. The README section "Known limitations" records the
// boundary.
func (k StateKind) InstanceScoped() bool {
	return k == StateNone || k == StateInstanceCounters || k == StateMBOInstance
}

type Feed string

const (
	FeedTOB      Feed = "tob"
	FeedMidpoint Feed = "midpoint"
	FeedMBO      Feed = "mbo"
	FeedMBP      Feed = "mbp"
)

type Port uint8

const (
	PortMktData Port = iota
	PortRefData
	PortSnapshot
)

func (p Port) String() string {
	switch p {
	case PortRefData:
		return "refdata"
	case PortSnapshot:
		return "snapshot"
	default:
		return "mktdata"
	}
}

// The bounded vocabulary for Finding.Reason.
//
// Every one of these answers a single question — *what stopped this check from
// deciding?* — for an operator reading `unverifiable_total{reason}`. They are the
// breakdown of a conditional rule's shortfall against its denominator (see
// engine/denominator.go), which is why the set is closed: the label is on a
// high-rate counter, so a free-form cause would be unbounded cardinality.
//
// Add a value only when an existing one would misname the cause. A reason that
// merely restates the rule is not a cause.
const (
	// ReasonLoss — a datagram went missing and could have carried what the check
	// needed. Never a publisher fault.
	ReasonLoss = "loss"
	// ReasonCaptureLoss — the *capture* admits it failed to record datagrams in
	// this window (pcapng's epb_dropcount), so what the check needed may never
	// have reached the file. Distinct from ReasonLoss because the owner is
	// different: the recorder, not the wire. An offline replay that charges its
	// own recorder's drops to the publisher is the single error keeping the bytes
	// was meant to prevent, so the two causes are not allowed to share a label.
	ReasonCaptureLoss = "capture_loss"
	// ReasonColdStart — the subscriber joined mid-stream, or the state the check
	// reads has not been established yet.
	ReasonColdStart = "cold_start"
	// ReasonReorder — the thing to check arrived out of order relative to the
	// state it must be compared against.
	ReasonReorder = "reorder"
	// ReasonPending — the state exists but has not advanced to the point of
	// comparison. The ports drain independently, so this is routine.
	ReasonPending = "pending"
	// ReasonOverflow — a bounded buffer discarded the window the check needed.
	ReasonOverflow = "overflow"
	// ReasonTruncated — the observation window closed mid-unit (end of capture).
	ReasonTruncated = "truncated"
	// ReasonInsufficientWindow — the window was clean but did not contain enough
	// of the thing to decide (fewer cycles than the rule requires).
	ReasonInsufficientWindow = "insufficient_window"
	// ReasonSuperseded — not evaluated because another finding already explains
	// this unit. Reporting both would name one defect twice.
	ReasonSuperseded = "superseded"
	// ReasonUntrusted — a snapshot seeded the instrument's book, and a later
	// per-instrument gap cleared its trust. A book that no snapshot has seeded yet
	// is ReasonColdStart.
	ReasonUntrusted = "untrusted"
	// ReasonBoundSubset — the capture covers a subset of the deployment, so the
	// absence the check reads may be outside it rather than missing.
	ReasonBoundSubset = "bound_subset"
	// ReasonTransition — an in-flight transition (reset era, manifest bump) makes
	// the two sides of the check belong to different regimes.
	ReasonTransition = "transition"
	// ReasonUnspecified is what a reporter substitutes for an empty Reason. Never
	// pass it explicitly — name the cause.
	ReasonUnspecified = "unspecified"
)

// reasons is the closed set above, for validation.
var reasons = map[string]struct{}{
	ReasonLoss: {}, ReasonCaptureLoss: {}, ReasonColdStart: {}, ReasonReorder: {}, ReasonPending: {},
	ReasonOverflow: {}, ReasonTruncated: {}, ReasonInsufficientWindow: {},
	ReasonSuperseded: {}, ReasonUntrusted: {}, ReasonBoundSubset: {},
	ReasonTransition: {}, ReasonUnspecified: {},
}

// ValidReason reports whether s is a member of the closed reason vocabulary. The
// empty string is valid: it is what a finding that needs no reason carries, and
// reporters substitute ReasonUnspecified for it.
func ValidReason(s string) bool {
	if s == "" {
		return true
	}
	_, ok := reasons[s]
	return ok
}

// Finding is the unit of output. Reporters consume it.
type Finding struct {
	RuleID   string
	Severity Severity
	Status   Status
	Feed     Feed
	Port     Port
	// SourceAddr is the publisher whose datagrams this finding judges, and it is
	// set only where the rule's subject is one channel instance — see
	// StateKind.InstanceScoped. The zero Addr means "this verdict is about the
	// channel, not about one path", which is a statement and not a missing value:
	// a reader must never fill it in by picking whichever publisher was nearby.
	//
	// A validator subscribes to a GROUP, so it receives every path merged. The
	// address is the only thing that tells them apart, and the engine already
	// keys its own instance state on it (engine.instanceKey).
	SourceAddr   netip.Addr
	ChannelID    uint8
	InstrumentID uint32 // 0 when not instrument-scoped
	// NoInstrumentID is set when the finding's subject carries no Instrument ID at
	// all — an orphan `SnapshotLevel` names none, and reporting 0 read as a real id
	// and misattributed a capture's burst to it. A flag rather than a sentinel id
	// because the spec reserves no `u32` value (market-by-price/spec.md, *Instrument
	// IDs*), so any sentinel is a legal id and collides. Reporters render it
	// "unknown"; false is the common case, so the zero value is right.
	NoInstrumentID bool
	Seq            uint64
	// ResetCount is the Reset Count of the era that Seq is in, and ResetCountKnown
	// says whether the engine knew it. A sequence number has no meaning without
	// its era: the series restarts at every Reset Count change. The engine knows
	// the era only for a finding that names a channel instance (SourceAddr is
	// set) whose tracker has seen a datagram. A finding about the channel has no
	// single sequence series, so it has no era either.
	ResetCount      uint8
	ResetCountKnown bool
	// EraIndex is the run-local ordinal of that era on the channel instance
	// (source IP address, Channel ID, destination port): 1 for the instance's
	// first era, plus 1 each time the instance enters a new Reset Count. The
	// Reset Count is a u8 and wraps, so two eras 256 resets apart have the same
	// value; EraIndex tells them apart. 0 means the engine has no count for the
	// instance (see Engine.noteEra).
	EraIndex uint64
	Detail   string // free-form, for logs only — NEVER a metric label (unbounded)
	// Reason is a bounded, low-cardinality code used for the unverifiable_total
	// metric's `reason` label — one of the Reason* constants above. Empty is
	// treated as ReasonUnspecified.
	Reason string
	At     time.Time
}
