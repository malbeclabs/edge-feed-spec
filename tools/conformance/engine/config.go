package engine

import (
	"time"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
)

// SourceRegistry authorises multicast source IDs. DefaultSourceRegistry (sources.go)
// provides the embedded default; tests inject a stub; nil means "all allowed".
type SourceRegistry interface {
	Allowed(sourceID uint16) bool
}

// Config carries the command-line options for a single conformance run.
type Config struct {
	Feed                core.Feed
	Strict              bool
	OracleConfirmCycles int
	ReorderWindow       int

	// Expect* durations gate Conditional rules: if zero, the rule downgrades to info/NA.
	ExpectManifestCadence time.Duration
	ExpectDefinitionCycle time.Duration
	ExpectHeartbeat       time.Duration
	// ExpectSnapshotCycle is the snapshot cycle period of every channel that
	// ExpectSnapshotCycleByChannel does not name. See SnapshotCycle.
	ExpectSnapshotCycle time.Duration
	// ExpectSnapshotCycleByChannel gives a period to one channel. The
	// market-by-price spec says the period MUST be tuned to each channel's level
	// count, so channels of one run can differ.
	ExpectSnapshotCycleByChannel map[uint8]time.Duration

	// ExpectOrderReduce is the (channel, Source ID) pairs whose feed
	// documentation declares OrderReduce. A publisher MUST NOT send OrderReduce
	// on another pair, so MSG.ORDER_REDUCE_DECLARED reports an OrderReduce on a
	// pair that it does not name. It is not an off switch: with no pair, every
	// OrderReduce is a violation.
	ExpectOrderReduce Declarations
	// ExpectQueuePosition is the (channel, Source ID) pairs whose feed
	// documentation declares queue position. It turns on
	// SNAP.QUEUE_POSITION_MATCHES_DELTAS, which checks the instruments of those
	// pairs and reports na for the others.
	ExpectQueuePosition Declarations

	// SourceRegistry authorises TOB source IDs. May be nil (all allowed).
	SourceRegistry SourceRegistry
	// NoSnapshotPort is true when the run binds no snapshot port. No snapshot
	// group can then read a market-by-order delta log, so the engine keeps none.
	NoSnapshotPort bool
}

// Configured reports whether the Conditional rule identified by ruleID has its
// corresponding --expect-* flag set. It is used by Emit to decide whether to
// downgrade the finding severity.
//
// Mapping:
//
//	REFDATA.MANIFEST_CADENCE        → ExpectManifestCadence
//	REFDATA.DEFINITION_CYCLE_COVERAGE → ExpectDefinitionCycle
//	REFDATA.NEVER_REACHES_READY     → ExpectManifestCadence + ExpectDefinitionCycle
//	REFDATA.NO_BURST_DEFINITIONS    → ExpectDefinitionCycle
//	HEARTBEAT.CADENCE               → ExpectHeartbeat
//	SNAP.CYCLE_PERIOD               → ExpectSnapshotCycle
//	MBP.SNAP.CYCLE_PERIOD           → ExpectSnapshotCycle
//	SNAP.QUEUE_POSITION_MATCHES_DELTAS → ExpectQueuePosition
func (c Config) Configured(ruleID string) bool {
	switch ruleID {
	case "REFDATA.MANIFEST_CADENCE":
		return c.ExpectManifestCadence > 0
	case "REFDATA.DEFINITION_CYCLE_COVERAGE":
		return c.ExpectDefinitionCycle > 0
	case "REFDATA.NEVER_REACHES_READY":
		// Both, because the window this rule grades is their sum. Claiming the rule
		// is in scope on the cycle alone kept it at Must severity in a run where
		// decideNeverReachesReady can never measure anything -- a second silence
		// path of exactly the #50 shape, reached through the config instead.
		return c.ExpectManifestCadence > 0 && c.ExpectDefinitionCycle > 0
	case "REFDATA.NO_BURST_DEFINITIONS":
		return c.ExpectDefinitionCycle > 0
	case "HEARTBEAT.CADENCE":
		return c.ExpectHeartbeat > 0
	case "SNAP.CYCLE_PERIOD", "MBP.SNAP.CYCLE_PERIOD":
		if c.ExpectSnapshotCycle > 0 {
			return true
		}
		for _, d := range c.ExpectSnapshotCycleByChannel {
			if d > 0 {
				return true
			}
		}
		return false
	case "SNAP.QUEUE_POSITION_MATCHES_DELTAS":
		return c.ExpectQueuePosition.Any()
	default:
		return false
	}
}

// SnapshotCycle returns the snapshot cycle period of channel ch: its own value
// from ExpectSnapshotCycleByChannel, else ExpectSnapshotCycle. 0 means the
// snapshot cycle rules do not judge the channel.
func (c Config) SnapshotCycle(ch uint8) time.Duration {
	if d, ok := c.ExpectSnapshotCycleByChannel[ch]; ok {
		return d
	}
	return c.ExpectSnapshotCycle
}
