package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/engine"
)

// version and commit are set at build time via -ldflags
// (-X main.version=… -X main.commit=…). They label the build_info metric, print at
// --version, and attribute the JSON report to the build that wrote it.
var (
	version = "dev"
	commit  = "none"
)

func main() {
	fs := flag.NewFlagSet("dz-conformance", flag.ExitOnError)

	// Feed selection
	feedStr := fs.String("feed", "mbo", "feed to monitor: tob, midpoint, mbo, or mbp")

	// Network binding
	group := fs.String("group", "", "multicast group address (required for live capture)")
	mktdataPort := fs.Int("mktdata-port", 0, "UDP port for market-data feed")
	refdataPort := fs.Int("refdata-port", 0, "UDP port for reference-data feed")
	snapshotPort := fs.Int("snapshot-port", 0, "UDP port for snapshot feed (MBO and MBP)")
	iface := fs.String("interface", "", "network interface for live multicast capture")

	// Replay
	pcapPath := fs.String("pcap", "", "replay a capture file instead of live capture (.pcap or .pcapng, detected from the file)")

	// Observability
	metricsAddr := fs.String("metrics-addr", "", "serve Prometheus metrics on this addr (off by default; bind non-public, e.g. 127.0.0.1:9090)")
	sourceRegistry := fs.String("source-registry", "", "path to a source-registry JSON override (default: embedded pinned registry)")

	// Engine behaviour
	strict := fs.Bool("strict", false, "treat should-violations as exit-code failures")
	oracleConfirmCycles := fs.Int("oracle-confirm-cycles", 2, "oracle cycles before Suspected→Violation")
	reorderWindow := fs.Int("reorder-window", 8, "per-port frame reorder buffer size (frames)")

	// Conditional rule expectations (zero = downgrade; non-zero = enforce)
	expectManifestCadence := fs.Duration("expect-manifest-cadence", 0, "expected manifest cadence (e.g. 1s); enables REFDATA.MANIFEST_CADENCE")
	expectDefinitionCycle := fs.Duration("expect-definition-cycle", 0, "expected definition-cycle duration; enables REFDATA.DEFINITION_CYCLE_COVERAGE")
	expectHeartbeat := fs.Duration("expect-heartbeat", 0, "expected heartbeat interval; enables HEARTBEAT.CADENCE")
	var expectSnapshotCycle snapshotCycleFlag
	fs.Var(&expectSnapshotCycle, "expect-snapshot-cycle", "expected snapshot cycle period, slack included: one duration for every channel (11000ms), a period for each channel (1=15s,2=60s), or both (11000ms,2=60s); enables SNAP.CYCLE_PERIOD (mbo) and MBP.SNAP.CYCLE_PERIOD (mbp)")

	// Declarations from the publisher's feed documentation (mbo). The wire does
	// not carry them.
	var expectOrderReduce engine.Declarations
	fs.Var(&expectOrderReduce, "expect-order-reduce", "the (channel, Source ID) pairs whose feed documentation declares OrderReduce, as comma-separated CHANNEL:SOURCE_ID items (1:7,2:7); * in either half is every value, and a bare * is every pair; an empty value declares nothing. MSG.ORDER_REDUCE_DECLARED reports an OrderReduce on any other pair, and on every pair when the flag is unset or empty (mbo only)")
	var expectQueuePosition engine.Declarations
	fs.Var(&expectQueuePosition, "expect-queue-position", "the (channel, Source ID) pairs whose feed documentation declares queue position, in the form of --expect-order-reduce; enables SNAP.QUEUE_POSITION_MATCHES_DELTAS, which reports na for an instrument whose pair it does not name (mbo only)")

	// Output
	jsonReport := fs.String("json-report", "", "write JSON findings report to this path")
	ruleReport := fs.String("rule-report", "", "write the rule report to this path: one entry per rule outcome and channel instance, with the sequence range of its evidence")
	verbose := fs.Bool("v", false, "verbose logging (surface Unverifiable findings at INFO)")
	logThrottle := fs.Duration("log-throttle", time.Second, "min interval between identical (rule,status) log lines for long-running use; 0 disables (metrics always count every finding)")
	showVersion := fs.Bool("version", false, "print version and exit")

	_ = fs.Parse(os.Args[1:])

	if *showVersion {
		// `version+commit`, one line, `+` separator: malbeclabs/infra's dz_conformance
		// role parses this output and requires `^[0-9]+\.[0-9]+\.[0-9]+([-+].*)?$` after
		// trimming a leading `v`, so a space or a parenthesis makes it re-download the
		// binary and restart every instance on every run.
		fmt.Println(version + "+" + commit)
		os.Exit(0)
	}

	var feed core.Feed
	switch *feedStr {
	case "tob":
		feed = core.FeedTOB
	case "midpoint":
		feed = core.FeedMidpoint
	case "mbo":
		feed = core.FeedMBO
	case "mbp":
		feed = core.FeedMBP
	default:
		fmt.Fprintf(os.Stderr, "dz-conformance: unknown feed %q; must be tob, midpoint, mbo, or mbp\n", *feedStr)
		os.Exit(2)
	}

	cfg := engine.Config{
		Feed:                  feed,
		Strict:                *strict,
		OracleConfirmCycles:   *oracleConfirmCycles,
		ReorderWindow:         *reorderWindow,
		ExpectManifestCadence: *expectManifestCadence,
		ExpectDefinitionCycle: *expectDefinitionCycle,
		ExpectHeartbeat:       *expectHeartbeat,
		ExpectSnapshotCycle:   expectSnapshotCycle.all,

		ExpectSnapshotCycleByChannel: expectSnapshotCycle.byChannel,
		ExpectOrderReduce:            expectOrderReduce,
		ExpectQueuePosition:          expectQueuePosition,
		SourceRegistry:               nil, // set in Run() from --source-registry or DefaultSourceRegistry
	}

	opts := RunOpts{
		Cfg:            cfg,
		Group:          *group,
		MktDataPort:    *mktdataPort,
		RefDataPort:    *refdataPort,
		SnapshotPort:   *snapshotPort,
		Interface:      *iface,
		PcapPath:       *pcapPath,
		MetricsAddr:    *metricsAddr,
		SourceRegistry: *sourceRegistry,
		JSONReport:     *jsonReport,
		RuleReport:     *ruleReport,
		Verbose:        *verbose,
		LogThrottle:    *logThrottle,
		Version:        version,
		Commit:         commit,
	}

	code := Run(opts)
	os.Exit(code)
}

// RunOpts collects all CLI-derived options that Run needs.
type RunOpts struct {
	Cfg          engine.Config
	Group        string
	MktDataPort  int
	RefDataPort  int
	SnapshotPort int
	Interface    string
	PcapPath     string
	MetricsAddr  string
	// SourceRegistry is the path to a source-registry JSON override; empty uses the embedded default.
	SourceRegistry string
	JSONReport     string
	// RuleReport is the path of the placed rule report; empty writes none. See
	// report.RuleReport for how it differs from JSONReport.
	RuleReport string
	Verbose    bool
	// LogThrottle is the minimum interval between identical (rule,status) log
	// lines; 0 disables throttling. Does not affect metrics or exit code.
	LogThrottle time.Duration
	// Version and Commit are the build stamp, carried here so the JSON report and
	// build_info label the same build (they are package-main vars, invisible to report).
	Version string
	Commit  string
}

// snapshotCycleFlag is --expect-snapshot-cycle: a comma-separated list of a
// duration for every channel and CHANNEL=DURATION items for single channels. A
// plain duration, the form the flag first took, still sets every channel. The
// market-by-price spec says the period MUST be tuned to each channel's level
// count, so one run can need a different value for each channel.
type snapshotCycleFlag struct {
	all       time.Duration
	byChannel map[uint8]time.Duration
	allSet    bool
}

func (f *snapshotCycleFlag) String() string {
	if f == nil {
		return ""
	}
	var parts []string
	if f.allSet {
		parts = append(parts, f.all.String())
	}
	for ch := 0; ch < 256; ch++ {
		if d, ok := f.byChannel[uint8(ch)]; ok {
			parts = append(parts, fmt.Sprintf("%d=%v", ch, d))
		}
	}
	return strings.Join(parts, ",")
}

func (f *snapshotCycleFlag) Set(s string) error {
	for _, item := range strings.Split(s, ",") {
		item = strings.TrimSpace(item)
		chStr, durStr, perChannel := strings.Cut(item, "=")
		if !perChannel {
			durStr = chStr
		}
		d, err := time.ParseDuration(durStr)
		if err != nil {
			return fmt.Errorf("%q: %w", item, err)
		}
		if d < 0 {
			return fmt.Errorf("%q: a period cannot be negative", item)
		}
		if !perChannel {
			if f.allSet {
				return fmt.Errorf("%q: a second period for every channel", item)
			}
			f.all, f.allSet = d, true
			continue
		}
		ch, err := strconv.ParseUint(chStr, 10, 8)
		if err != nil {
			return fmt.Errorf("%q: Channel ID must be 0-255", item)
		}
		if f.byChannel == nil {
			f.byChannel = make(map[uint8]time.Duration)
		}
		if _, dup := f.byChannel[uint8(ch)]; dup {
			return fmt.Errorf("%q: a second period for channel %d", item, ch)
		}
		f.byChannel[uint8(ch)] = d
	}
	return nil
}
