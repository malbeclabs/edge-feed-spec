# dz-conformance

A conformance subscriber for edge-feed publishers. Subscribes to one feed (TOB, Midpoint, MBO, or MBP) — live multicast or capture replay, `pcap` or `pcapng` — validates the feed against its subset of a 100-rule catalog drawn from the [edge-feed-spec](../../) (this repo), and returns a CI-friendly exit code. The subset is 32 to 74 rules depending on the feed — see [Rule catalog](#rule-catalog).

Unlike a production consumer — which is tolerant of publisher quirks (skipping unknown types, ignoring reserved bits, recovering silently from loss) — this tool is **strict by design**: it flags every structural, sequence, and semantic violation its catalog covers, and never excuses one as a quirk. `core/registry.go` is the in-code source of truth for the full rule set.

## What it does

```
multicast group (or .pcap / .pcapng)
  ├── mktdata port ──► frame decoder (strict, intolerant)
  ├── refdata port ──► frame decoder
  └── snapshot port ──► frame decoder (MBO and MBP)
           │
           ▼
      engine (rule validator)
           │
    ┌──────┴──────┐
    │             │
  slog        Prometheus
  findings     metrics
    │             │
    └──────┬──────┘
           │
      JSON report
      exit code (0=pass / 1=violation / 2=error)
```

## Two-tier conformance model

Rules are partitioned into two tiers based on when they can fire:

**Tier 1 — structural (loss-immune).** Decidable from a single intact datagram: magic, schema version, frame length consistency, message count vs walk, per-type message length, port placement, enum ranges, reserved bits. These cannot produce false positives from packet loss.

**Tier 2 — stateful / relational (verifiability-gated).** Require cross-message state: per-instrument sequence density, referential integrity, quantity conservation, the snapshot↔delta book oracle, refdata coverage. Before firing a Tier-2 rule the engine confirms that packet loss (or cold-start, reorder, bound-subset capture, or an in-flight transition) cannot explain the anomaly. If it can, the result is `Unverifiable` rather than a violation.

This split is what makes lossless capture replay yield near-100% verifiable coverage — the tool is strong in CI without producing false alarms on live feeds with normal multicast loss.

## Sequencing keys on the channel instance

A **channel instance** is one path's view of one channel, keyed `(source IP address, Channel ID, destination port)` — the unit that owns a sequence series and a `Reset Count` ([GLOSSARY.md](../../GLOSSARY.md), and *Redundant Channel Instances* in [market-by-price/spec.md](../../market-by-price/spec.md)). An operator MAY run two publishers serving the **same** channel to the same group and the same port for redundancy; each advances its own sequence space and its own `Reset Count`, and they are told apart by transport, because `Source ID` names the matching engine and is equal on both. So the checker keys its datagram-level state — sequence, dedup ring, reorder buffer, send-timestamp baseline, verifiability window, heartbeat baseline — per instance, and never per channel.

Keying any less finely merges the two series, and the merge is loud in one direction and silent in the other. Loud: each alternation reads as backward motion (`FRAME.SEQ_RESET_GAP`, a `must`) or as a forward gap, which climbs `transport_loss_total` and latches the verifiability window — cleared only on a publisher reset — so every gated rule reports `unverifiable` for the process lifetime while `checks_total{result="pass"}` keeps advancing. Silent: one publisher's heartbeats cover the other's total outage, so `HEARTBEAT.CADENCE` never fires. `engine/channel_instance_test.go` pins both directions, on both axes (two sources on one channel, and two channels on one port).

Five consequences worth stating:

- **A source address that has not been seen before opens a new series, silently.** It is not a gap, not backward motion, and not a reset: no violation, no `transport_loss_total`, no tainted window. This matters because a publisher's address is not stable — a tunnel address is a lease that can be reassigned under a live host — and a reassignment must not page.
- **Both inputs carry the source at the same fidelity.** Live capture takes it from the socket and capture replay from the IP header, so an offline replay keys instances exactly as the live instance does. A capture whose link type carries no network layer yields the zero address, and every datagram in it then reads as one instance.
- **Any change of the `Reset Count` is a reset.** The market-by-price and market-by-order specs say to test it for inequality and never to compare for ordering, so the checker orders a channel's eras by arrival and not by value. One exception: a late datagram, of an era the channel entered after its port's previous era and left before its port's current one, is a straggler, delayed past the reset, and is dropped and counted as transport loss. A run of them longer than `--reorder-window` is the channel's series and not a delay, so the port enters that era, with its window tainted because the port dropped the first datagrams of it. A value the channel used before is a new era when it comes back, also on a port that sent nothing through a multiple of 256 resets, once another port of the channel enters it. A datagram shorter than the datagram header has no Reset Count of its own and stays out of era tracking. A comparison by value read a reset of more than 127 steps as an older era and dropped the whole new era as transport loss. The first port of a market-by-order instance to enter a new era wipes the instance's state. Its other ports still classify the old-era datagrams in their reorder buffers before they enter it, and a port that appears late can send a whole old-era group. Those datagrams are graded against a state that the stragglers of their era share: they report against no history from before the wipe, an old-era group stays whole across its datagrams, and the state of the new era does not change. A group or a recovery that the old era left open is `unverifiable`, reason `transition`, because a Reset Count change ends it. Market-by-price does the same per channel. The first datagram of a new era of an instance wipes the channel's state. The old-era datagrams that the other ports of the instance classify after the wipe are graded against a straggler state of their era, so an old-era snapshot group does not become a baseline in the new era. Before this, the old group's `Last Instrument Seq` stayed in the tracker: the new era's first delta was a `MBP.DELTA.PERINSTR_NO_SNAPSHOT_RESET` violation, and each later group was `unverifiable`, reason `reorder`, until the new series passed the old value. A snapshot-port message of a group whose `SnapshotBegin` came before the wipe is `unverifiable`, reason `transition`.
- **A datagram later than the reorder window is named as reordered.** The window holds a number of datagrams, not a time. A datagram delayed by more than it holds is counted in `transport_loss_total` by the gap before the datagrams that passed it, and it then arrives with a Sequence Number below the last one. It is still `FRAME.SEQ_RESET_GAP`, a `must`, since the recorder received the series out of order. Its detail says `reordered, not a reset` when three things hold: one of the last 64 gaps of the era counted it as lost, that gap was at most 256 datagrams (`maxLateGap`), and its Send Timestamp is no later than the last datagram's. A second copy of it gets the plain detail. Reordering before the multicast fans out, at the publisher's host or first hop, shows the same count on every recorder of the group; reordering on one path shows on one recorder. The gap's `transport_loss_total` and its taint stay: the checker already graded the datagrams after the gap without this one, and a subscriber with the same window drops it too. The detail is a hint, not proof. Two merged series whose counters are within 256 of each other, and whose publishers' clocks put a jump back before the datagram it follows, also get it. The page is the same either way: only the detail differs.
- **The tracker map is bounded** at `maxChannelInstances` (`engine/engine.go`), evicting the least-recently-seen instance. The source address is part of the key and nothing authorises it — an any-source join accepts datagrams from any sender — so the key space is not ours to trust. The cap is far above any real deployment; anything still buffered for an evicted instance is counted as transport loss rather than dropped quietly, and if the instance returns it starts a fresh series. The refdata and market-by-order state of the instance goes with its last tracker. Its open verdicts are reported `Unverifiable`, reason `truncated`, rather than dropped: eviction is not end of run, so a verdict that turns on a missing datagram cannot be a violation.

## Coverage vs. silence

A Tier-2 rule whose **execution** is conditional runs only when its preconditions line up, and that creates a failure mode worse than a false positive: a rule that quietly stops running reports the same thing as a rule that checked everything and found nothing — nothing. A clean report then means "no violations found", not "no violations exist", and there is no way to tell which from the output.

So every such rule accounts for each opportunity it gets, with exactly one finding:

| Result | Meaning |
|--------|---------|
| `pass` | the check ran and the property held |
| `violation` | the check ran and the publisher broke it |
| `unverifiable` | the check could not run; `reason` names what stopped it |
| `na` | the check does not apply to this opportunity at all |

`checks_total{rule_id}` is therefore the rule's **denominator** and its `result="pass"` series the coverage actually achieved. `unverifiable_total{rule_id,reason}` breaks the shortfall down by cause, which is what separates a healthy run from a broken feed: 33 `cold_start` skips mean instruments still adopting their first baseline, 33 `loss` skips mean a feed dropping datagrams, and 33 `capture_loss` skips mean the recorder dropped them (see [Loss the capture admits to](#loss-the-capture-admits-to)).

Read them together. On the bundled market-by-price capture the reconstruction oracle reports:

```json
{
  "rule_id": "MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT",
  "counts": { "pass": 5, "unverifiable": 33 },
  "unverifiable_by_reason": { "cold_start": 29, "pending": 4 }
}
```

Five of the capture's 38 completed snapshot groups were compared and matched; 29 were each an instrument's first group, adopted as its baseline with nothing yet to compare against, and 4 carried a `Last Instrument Seq` the delta port had not yet reached. The capture spans about one snapshot cycle, so one comparison per instrument that got a second group is the ceiling those bytes allow — a fact the previous output could not express, because it reported the same silence a run comparing zero groups would have.

`core.ConditionalExec` marks the rules that owe a denominator, `engine/denominator.go` states the invariant, and `TestConditionalRulesReportADenominator` fails a run where one of them goes quiet. Rules gated on an `--expect-*` flag are a separate axis: they report nothing when the flag is unset, and `rule_info` says so statically before a frame arrives. `--expect-order-reduce` is the exception: it does not gate a rule, it gives a declaration that `MSG.ORDER_REDUCE_DECLARED` reads, and with it unset that rule reports every `OrderReduce` as a violation (see [Feed documentation declarations](#feed-documentation-declarations)).

### Rules an unbound port starves

The invariant above cannot close one hole from inside the engine. A refdata-gated rule with no `--refdata-port` still reports — it is driven by mktdata messages and merely *gated* on reference data, so each message it cannot judge becomes an `unverifiable`/`cold_start`. But a **snapshot-driven** rule with no `--snapshot-port` has no driver at all: the code that would emit is never entered, so there are zero opportunities, zero findings, and zero findings is what a clean feed looks like.

That produced a two-step trap in which neither step looks wrong:

1. Operator runs an MBP feed without `--snapshot-port`, gets exit 1 and a real violation.
2. They fix the publisher, re-run the same command, get **exit 0 and an empty report** — and read it as a pass, while every `MBP.SNAP.*` rule was starved.

So the CLI now reports it from the only place that knows, the flags: a warning on stderr at bind time (regardless of `-v`) and an `na` finding per unreachable rule, which lands in the JSON report and in `checks_total{result="na"}`.

```
dz-conformance: WARNING --snapshot-port is not set, so 2 mbp rule(s) have no frames to
evaluate and are reported as na, NOT as passes. The exit code does not cover them:
[MBP.SNAP.GROUP_STRUCTURE MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT]
```

**The exit code is deliberately unchanged.** A two-port run is legitimate and failing it would break anyone doing one on purpose; what matters is that exit 0 is not read as "those rules passed". `core.SnapshotDrivenRules` is the set, and `TestStarvedRulesAreExactlyTheSnapshotDrivenOnes` proves each member disappears when the port is dropped and reappears when it is restored — so the `na` is never a false claim.

### Loss the capture admits to

Replay reads **pcapng as well as legacy pcap**, chosen from the file's own magic under the one `--pcap` flag. That is not a convenience: pcapng is the format the recorder archives, and the point of keeping the bytes is to answer *did the publisher send what the spec says it must* later — hours later, or against a rule that did not exist when the traffic passed. Reading only legacy pcap put a conversion in front of every such answer, and the conversion is not lossless in the way that matters:

```bash
# what a replay used to require, and what it cost
zstd -dqf -o seg.pcapng <object>.pcapng.zst
tcpdump -r seg.pcapng --time-stamp-precision=nano -w seg.pcap   # drops epb_dropcount
```

`epb_dropcount` is a pcapng per-packet option carrying the number of datagrams **the recorder admits it failed to write** immediately before that packet. It is the only field in an archive that separates capture loss from publisher loss, and a converted file no longer has it — so a replay could charge the recorder's own drops to the publisher, which is the one error keeping the bytes was meant to prevent. (`gopacket`'s own pcapng reader discards per-packet options, which is why `input/pcapng.go` parses the blocks itself.)

The misattribution does not stay proportional. One lost datagram breaks the per-instrument sequence chain of *every* instrument it carried, so a five-minute segment whose manifest declared **663 missing datagrams** produced **316 `must` violations** — roughly half a violation per lost datagram — where a clean control segment from the same feed produced zero.

With the option visible, a gap the capture already owns is reported rather than graded:

- Every instance on every port has its verifiability window tainted, because a drop at the recorder's interface was never parsed: its channel, its source address and even its destination port are unknowable. This is the same direction `taintPortWide` takes for a datagram too short to name its channel — the cost is a rule that grades `unverifiable` instead of `pass`, never a violation the publisher did not commit.
- The cause is named `capture_loss` rather than `loss`, because the two want different investigations: `loss` sends an operator to the network, `capture_loss` sends them to the recorder.
- **A drop accounts for the first gap each series shows after it and for nothing beyond that**, so neither of those outlives the drop. The `capture_loss` label is spent on the next datagram classified on its series; the per-instrument excuse is spent on that instrument's next observed step. Without those bounds one admitted drop silences a `must` rule for the rest of the segment and renames every later network gap the recorder's, which is the same misattribution running in the opposite direction. The bound is per series and not the datagram series going dense again: an instrument that updates once every few hundred datagrams shows its broken chain long after the datagram series has recovered.
- `MBP.DELTA.PERINSTR_DENSITY` — the rule the amplification runs through — reads the transport the same way. A publisher that skips a Per-Instrument Seq still sends its datagrams densely, while a lost datagram also leaves a gap in its channel instance's Sequence Number series. So the rule is a violation only when no market-data datagram of the channel was lost, truncated in transit, or dropped with an evicted instance since the instrument's last dense step. A datagram too short to name its channel counts for every channel. A late datagram quarantined after its era does not count: its deltas belong to state the era change wiped. Otherwise it is `unverifiable`, as `loss`, or as `capture_loss` when the capture admitted the drop. The excuse is per instrument and spent once, as above, and per channel, because the per-instrument state is keyed by channel.
- **A snapshot group still open at end of run is judged against the loss admitted after the last datagram**, which no datagram was left to carry. A `SnapshotEnd` the recorder never wrote leaves no snapshot-port gap to see — the group simply never closes — so the group is compared against the run's admission count rather than waiting for a datagram that cannot arrive.
- **Tier-1 structural rules are untouched**, as they are by any other loss. A malformed datagram that *was* recorded is evidence about the publisher whatever else went missing: replaying `nonconformant_mbp.pcap` with drops injected leaves its 619 `FRAME.LENGTH_CONSISTENCY` and 6 `MSG.SNAPSHOT_FLAG_MATCHES_PORT` violations exactly where they were, and leaves its 38 clean snapshot groups counted as passes.

The total is on stderr at the end of the run and in the JSON report's `capture_drops`, which is the only place a one-shot CI replay can carry it. **The exit code is deliberately unchanged**, for the same reason as above: a lossy segment is still worth replaying and the violations it confirms are real — but exit 0 over a capture that admits loss is not the same claim as exit 0 over one that does not.

**A datagram the capture cut short is capture-owned too.** A capture recorded with `-s` shorter than the feed's datagrams leaves the cut in the packet itself: the UDP header declares a payload the record does not hold. Those bytes are not the publisher's datagram, and handing what survived to the decoder reads as a datagram declaring a length past the bytes it holds, and as a payload that diverges from the same sequence number recorded whole — MUST violations for bytes that were never missing on the wire. The packet is counted as capture-owned loss and never decoded, and the count is named separately on stderr, because the remedy is to re-record rather than to look at the recorder's drops.

The test is the UDP length and not the record's captured length against its original length, because those two differ for a cut *and* for a writer that counts bytes the kernel never handed over — the Ethernet FCS being the standard case, which pcapng acknowledges with `if_fcslen`. Discarding on that comparison would lose every packet of a capture that is complete, and report a clean run over nothing checked.

A legacy pcap reports no *admitted* drop and means nothing by it: the format has nowhere to record `epb_dropcount`. That is an absence of accounting, not an assertion that nothing was lost. Two boundaries are worth stating plainly:

- **`transport_loss_total` still counts a capture-owned gap.** The taint is on the window, not on the individual gap: at the point the sequence-number hole is seen, nothing can say whether *that* datagram was lost by the network or by the recorder. Findings are the surface that distinguishes them (`capture_loss` versus `loss`); the transport counter does not.
- **A live socket admits nothing.** The kernel's own overflow accounting is not wired into the multicast source, so a live instance's `capture_drops` is always `0`. Loss there is visible only as the sequence-number gaps it causes — which is the pre-existing behaviour, and another reason to judge an archived segment from the archive.

## MBO snapshot oracle (headline capability)

For the MBO feed the engine reconstructs the order book independently from both the delta stream and the periodic snapshot stream, then diffs them at every snapshot (`SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT`). This catches a publisher whose internal book has silently diverged from the deltas it emitted — exactly the class of bug invisible to structural or sequence checks alone. Loss is never treated as publisher non-conformance: a per-instrument gap forces the affected instrument to `Unverifiable`, not `Violation`.

## Rule catalog

The full 100-rule catalog — rule ID, severity, tier, applicable feeds — is defined in `core/registry.go` (the in-code source of truth), with one-line per-rule summaries in `core/ruledoc.go`. `core/registry_test.go` and `core/ruledoc_test.go` guarantee the set stays complete and documented.

**No feed sees all 100.** Each rule carries the feeds it applies to, and a run reports only its own feed's subset — `rule_info` publishes exactly that subset at startup, so the denominator is visible before a datagram arrives. The split today:

| Feed | Feed-specific rules | Shared rules | Total |
|------|--------------------:|-------------:|------:|
| `mbo` | 49 | 25 | 74 |
| `tob` | 14 | 25 | 39 |
| `mbp` | 14 | 25 | 39 |
| `midpoint` | 7 | 25 | 32 |

`TestFeedRuleCounts` pins these numbers against `core.Rules`, so a new feed-scoped rule fails the build until this table is updated with it. The 25 shared rules are the frame/message structural set and the reference-data supplement, which every feed carries identically; `RESET.ANCHOR_SEQ_IS_CURRENT_FRAME` is counted feed-specific for both `mbo` and `mbp`, and the five `STRIKE.*` rules for both `tob` and `mbp`, which is where the totals overlap. The `STRIKE.*` rules belong to the supplement's `StrikeInterval` message, and apply only to the feeds whose spec lists Type ID `0x09`. The market-by-order asymmetry is real rather than an artifact of counting: that feed's rules were written first and its per-order state model admits checks a price-aggregated book has no analogue for (dangling order IDs, overfill, duplicate live adds). What the gap does *not* mean is that the missing market-by-price checks are unwritable — see [Known limitations](#known-limitations).

## Quick start

### Try it now (bundled captures)

No feed or network required — the repo ships small conformant captures under `testdata/`, on fixed ports `18001` (mktdata), `18002` (refdata), `18003` (snapshot):

```bash
go build -o dz-conformance .

# Conformant MBO capture → exits 0
./dz-conformance --feed mbo --pcap testdata/conformant_mbo.pcap \
  --mktdata-port 18001 --refdata-port 18002 --snapshot-port 18003
echo "exit: $?"   # 0

# See it catch a violation: decode MBO bytes as TOB → magic mismatch, exits 1
./dz-conformance --feed tob --pcap testdata/conformant_mbo.pcap \
  --mktdata-port 18001 --refdata-port 18002
echo "exit: $?"   # 1
```

`conformant_tob.pcap` and `conformant_midpoint.pcap` are also provided (mktdata + refdata only).

`nonconformant_mbp.pcap` is different in kind: a real capture from a live publisher on venue data, on ports `31000`/`41000`/`51000`, taken **before** its defects were fixed. It carries oversized frames and the snapshot flag set on refdata, so it exits 1 by design — it is a regression fixture for the market-by-price rules, not a conformant sample. It is also two orders of magnitude larger than the hand-built captures, which is the cost of covering a feed whose snapshot stream is most of its bytes. That cost bought something: three defects in the consumer survived the synthetic tests and were found only by running against this data.

It was captured before the market-by-price spec went to `2.0.0`, so it carries `Schema Version = 1` and reports `FRAME.SCHEMA_VERSION_SUPERSEDED` (info) on every frame — 2001 of them. That is correct and it is the point: schema 1 is a version this validator decodes, so the capture is graded properly against the `1.x` layout rather than misread against `3.x`, and the rule records that the publisher is behind. It does not diminish the fixture's value: the original defects still fire (`MSG.SNAPSHOT_FLAG_MATCHES_PORT` 6, `FRAME.LENGTH_CONSISTENCY` 619) and the snapshot oracle still reaches the same pass counts. Read past the schema rows when using it.

```bash
# Exits 1: the capture's known defects are reported.
./dz-conformance --feed mbp --pcap testdata/nonconformant_mbp.pcap \
  --mktdata-port 31000 --refdata-port 41000 --snapshot-port 51000
```

Add `--json-report /tmp/report.json` for a per-rule status dump, or `-v` to surface `Unverifiable`/info findings.

### Live capture

```bash
go build -o dz-conformance .

# MBO feed — three ports
./dz-conformance \
  --feed mbo \
  --group 239.10.10.10 \
  --mktdata-port 7003 \
  --refdata-port 7004 \
  --snapshot-port 7005 \
  --interface doublezero1 \
  --metrics-addr 127.0.0.1:9100 \
  --json-report /tmp/conformance-report.json

# Top-of-Book feed — two ports
./dz-conformance \
  --feed tob \
  --group 239.10.10.10 \
  --mktdata-port 7001 \
  --refdata-port 7002 \
  --interface doublezero1

# Midpoint feed
./dz-conformance \
  --feed midpoint \
  --group 239.10.10.10 \
  --mktdata-port 7011 \
  --refdata-port 7012 \
  --interface doublezero1

# Market-by-price feed (three ports, like MBO)
./dz-conformance \
  --feed mbp \
  --group 239.10.10.20 \
  --mktdata-port 7021 \
  --refdata-port 7022 \
  --snapshot-port 7023 \
  --interface doublezero1
```

Runs until SIGINT or SIGTERM.

### pcap replay (CI)

```bash
./dz-conformance \
  --feed mbo \
  --pcap segment.pcapng \
  --mktdata-port 7003 \
  --refdata-port 7004 \
  --snapshot-port 7005 \
  --json-report report.json
echo "exit: $?"
```

With `--pcap`, the tool replays the capture in order and exits when the file is exhausted. On a lossless capture this gives near-100% rule coverage. Legacy `pcap` and `pcapng` are both accepted and told apart by the file's magic — prefer handing it the archived `pcapng` directly, because a conversion to legacy pcap strips the capture's own loss accounting (see [Loss the capture admits to](#loss-the-capture-admits-to)).

## CLI flags

| Flag | Default | Description |
|------|---------|-------------|
| `--feed` | `mbo` | Feed to validate: `tob`, `midpoint`, `mbo`, or `mbp` |
| `--group` | | Multicast group address (required for live capture; omit with `--pcap`) |
| `--mktdata-port` | `0` (off) | UDP port for market-data frames |
| `--refdata-port` | `0` (off) | UDP port for reference-data frames |
| `--snapshot-port` | `0` (off) | UDP port for snapshot frames (MBO and MBP) |
| `--interface` | system default | Network interface for multicast join (e.g. `doublezero1`) |
| `--pcap` | | Replay a capture file instead of live capture — `.pcap` or `.pcapng`, detected from the file |
| `--metrics-addr` | (off) | Serve Prometheus metrics on this address (e.g. `127.0.0.1:9100`). Bind to a non-public interface. |
| `--source-registry` | embedded | Path to a source-registry JSON override (default: embedded pinned registry) |
| `--strict` | `false` | Treat `should`-violations as exit-code failures (in addition to `must`) |
| `--oracle-confirm-cycles` | `2` | Oracle cycles before promoting `Suspected` → `Violation` |
| `--reorder-window` | `8` | Per-port frame reorder buffer size (frames) |
| `--expect-manifest-cadence` | `0` (off) | Expected manifest cadence (e.g. `1s`); enables `REFDATA.MANIFEST_CADENCE` |
| `--expect-definition-cycle` | `0` (off) | Expected definition-cycle duration; enables `REFDATA.DEFINITION_CYCLE_COVERAGE` |
| `--expect-heartbeat` | `0` (off) | Expected heartbeat interval; enables `HEARTBEAT.CADENCE`. The rule measures the silence between two consecutive mktdata frames of one instance, because a publisher sends a Heartbeat only while mktdata is idle. A frame of any type restarts the interval. |
| `--expect-snapshot-cycle` | `0` (off) | Expected snapshot cycle period, with the slack you allow included: one duration for every channel (`11000ms`), a period for each channel (`1=15s,2=60s`), or both (`11000ms,2=60s`); enables `SNAP.CYCLE_PERIOD` (`mbo`) and `MBP.SNAP.CYCLE_PERIOD` (`mbp`). See [Snapshot cycle period](#snapshot-cycle-period) |
| `--expect-order-reduce` | none | The `(channel, Source ID)` pairs whose feed documentation declares `OrderReduce` (`mbo`), as `CHANNEL:SOURCE_ID` items (`1:7,2:7`); `*` is every value. `MSG.ORDER_REDUCE_DECLARED` reports an `OrderReduce` on any other pair. This flag does not turn a rule on: with it unset, every `OrderReduce` is a violation. See [Feed documentation declarations](#feed-documentation-declarations) |
| `--expect-queue-position` | none | The `(channel, Source ID)` pairs whose feed documentation declares queue position (`mbo`), in the form of `--expect-order-reduce`; enables `SNAP.QUEUE_POSITION_MATCHES_DELTAS`, which reports `na` for an instrument whose pair the flag does not name. See [Feed documentation declarations](#feed-documentation-declarations) |
| `--json-report` | | Write a JSON findings report to this path |
| `--rule-report` | | Write the [rule report](#rule-report) to this path: one entry for each rule outcome on each channel instance, with the sequence range of its evidence |
| `-v` | `false` | Verbose logging (lowers the stderr threshold to INFO, surfacing `Unverifiable` findings; default is WARN) |
| `--log-throttle` | `1s` | Minimum wall-clock interval between identical `(rule, status)` log lines. `0` disables throttling. Affects log lines only — metrics and the exit code always count every finding. |
| `--version` | | Print `<version>+<commit>` and exit (e.g. `v0.2.0+85fd9b6d40cf`, `dev+none` unstamped) |

**Port note.** At least one port flag must be non-zero or the tool exits with code 2. Rule behavior when a port is omitted is rule-specific — some rules are effectively unreachable with no traffic on that port, while others may still fire from related activity on a bound port. Omitting `--snapshot-port` on an MBO or MBP feed is called out explicitly at startup, because those rules would otherwise vanish from the output entirely: see [Rules an unbound port starves](#rules-an-unbound-port-starves).

**Interface note.** On a multi-NIC host, the default IGMP join may use the wrong interface. Pass `--interface doublezero1` (or whatever the GRE tunnel interface is named) to join on the correct one.

**Cadence/cycle flags.** The spec's suggested cadence values (1 s manifest, 30 s definition cycle, 15 s heartbeat) are recommendations, not requirements. These flags let you enforce the value agreed with your publisher. Rules without their corresponding flag set are downgraded to `info` or skipped — they never fire on an assumed hard-coded value. The snapshot cycle period has no default value at all: the spec does not advertise it in-band and says that a subscriber MUST NOT assume one, so without `--expect-snapshot-cycle` the snapshot cycle rules are not evaluated. The declaration flags below are not cadence flags, and `--expect-order-reduce` does not work this way.

### Feed documentation declarations

The market-by-order spec lets a publisher declare a feature in its feed documentation, for each `(channel, Source ID)`. The wire does not carry the declaration, so the tool reads it from a flag. Give each pair that the documentation names as a `CHANNEL:SOURCE_ID` item. `*` in either half is every value: `*:7` is Source ID 7 on every channel, and a bare `*` is every pair. Separate items with commas, or give the flag more than once. Spaces around an item are ignored, and a space inside an item is an error. An empty value declares nothing, so `docker-compose.yml` passes `DZ_MBO_EXPECT_ORDER_REDUCE` (see `.env.example`) even when it is empty. The declaration flags apply to the `mbo` feed only: on another feed the tool prints a warning and ignores them.

- **`OrderReduce`** (`--expect-order-reduce`). A publisher MUST NOT send `OrderReduce` on a `(channel, Source ID)` that its feed documentation does not declare (market-by-order 3.7.0). `MSG.ORDER_REDUCE_DECLARED` reports each `OrderReduce`: `pass` when the flag names its channel and Source ID, `violation` otherwise. This flag differs from the cadence flags: with it unset, the rule still runs, and every `OrderReduce` is a violation. A publisher that sends `OrderReduce` must have made the declaration, so the operator must give it. The tool prints a warning at startup on an `mbo` run with no pair, and `rule_info` states the rule. The violation names the flag value that covers the message. A message of the wrong length is checked too, because the rule reads only the Source ID; a message too short to hold it is a violation when no item names its channel, and `unverifiable` with reason `superseded` otherwise. The book rules (`REF.REDUCE_DANGLING_ORDER`, `REF.REDUCE_QTY_DECREASES`) do not read the flag: the book applies every `OrderReduce`, declared or not.
- **Queue position** (`--expect-queue-position`). On a declared `(channel, Source ID)`, the sequence of the messages gives the queue position at each side and price (market-by-order 3.5.0, *Queue Position*): a snapshot group sends the orders of one queue front first, each `OrderAdd` puts its order at the back, and only an `OrderReduce` with `Reduce Flags` bit 0 set moves a live order (to the back). `SNAP.QUEUE_POSITION_MATCHES_DELTAS` checks this at each complete snapshot group. The rule is off with the flag unset or empty (`DZ_MBO_EXPECT_QUEUE_POSITION` in the demo stack). The book keeps two queues for each order: the delta queue, from the snapshot that seeded the book and the deltas after it, and the group queue, from the last group that the rule compared and the deltas after it. The rule compares each with the sequence of the group's `SnapshotOrder` messages, moved forward with the logged deltas when the book is past the group's `Last Instrument Seq`, for the orders that both books hold. One wrong source gives one violation:
  - The group agrees with the delta queue: `pass`. After a wrong group, the next correct group passes. When the book took the delta queue of an order it compares from an earlier group (see the third case), the agreement shows nothing about the deltas: `unverifiable` with reason `superseded`, until those orders leave the book or a delta moves them.
  - The group disagrees with both queues: `violation`. The detail names the side, the price, the first two orders in the opposite sequence and the queues that disagree. The possible causes are this group (Queue Position rule 1), the group that seeded the book, or a delta (an `OrderAdd` or `OrderReduce` against rules 2 and 3). The group that seeds the book is not compared, and it sets both queues, so when it is wrong the next correct group gets the violation. If the next group agrees with this one, this group was not the cause.
  - The group agrees with the group queue only: two groups agree against the deltas, so the deltas or the seeding group were wrong, and the earlier group's violation reported it. `unverifiable` with reason `superseded`, and the delta queue takes the queue of the group. Thus groups that are all wrong in the same way give one violation for each pair of orders, not one at each group; each later order that the deltas add gives a new pair.

  The other outcomes: `unverifiable` with reason `cold_start` while the instrument's `InstrumentDefinition` is not known (with `--refdata-port` unset that is every group of the run); `unverifiable` with the reason of the book oracle when `SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT` did not compare the group; `unverifiable` with reason `superseded` when the books hold different orders; `na` when the flag does not name the instrument's `(channel, Source ID)`, or when its `InstrumentDefinition` carries no Source ID (schema 1). A snapshot carries no Source ID, so the rule takes it from the instrument's `InstrumentDefinition`.

### Snapshot cycle period

The market-by-order and market-by-price specs say that a publisher MUST complete one full round-robin cycle, one snapshot for each instrument in the published set, within the configured snapshot cycle period (*Snapshot Stream*, item 4). `SNAP.CYCLE_PERIOD` (`mbo`) and `MBP.SNAP.CYCLE_PERIOD` (`mbp`) check it against `--expect-snapshot-cycle`. The flag value is the limit. Put the slack you allow into it.

- **One period, or one for each channel.** The market-by-price spec says the period MUST be tuned to each channel's level count, so channels of one run can differ. The flag takes a comma-separated list: a plain duration sets every channel (`--expect-snapshot-cycle=11000ms`, the form the flag always had), and `CHANNEL=DURATION` sets one channel (`--expect-snapshot-cycle=1=15s,2=60s`). Both can be given (`11000ms,2=60s`): a channel with its own value takes it, every other channel takes the plain duration. A channel with no value and no plain duration is not judged.
- **Each channel instance is judged on its own.** Each publisher of a channel runs its own round robin, so the state is keyed on the snapshot port's channel instance, and so is the snapshot group in flight. Two publishers that alternate on one Channel ID do not make each other look fast, and their interleaved groups do not break each other.
- **Time is the Send Timestamp** of the snapshot-port datagram that completes a group (its `SnapshotEnd`).
- **The window is the publisher's.** It runs from the first to the last datagram that the publisher (source IP address and Channel ID) sent on any port in the era, not only on the snapshot port. A snapshot port that stops while the publisher's other ports keep sending is a violation, not a short window. So is a snapshot port that sends no datagram in an era in which the publisher sends mktdata (judged at end of run, or earlier if later restarts would replace the era's published set): each instrument of the published set is judged as never snapshotted in the publisher's window (`cold_start` once when no set is known; nothing when the run binds no snapshot port). Datagrams from other addresses do not extend it: a publisher that a replacement on a new address took over owes no snapshot after its own last datagram.
- **Opportunities.** For each instrument in each era: each interval between two consecutive periodic snapshots (longer than the period is a `violation`, otherwise a `pass`); the head, from the start of the window to the first periodic snapshot (reported only when it is longer than its limit); the open tail, from the last periodic snapshot to the end of the window; an instrument in the published set that the window never snapshotted; and an instrument that leaves the published set, whose tail or head is judged to the set change that removed it. The tail is what fails a publisher whose full pass takes longer than the whole capture: no interval closes, but the tails are longer than the period.
- **A window shorter than the cycle is not a pass.** An instrument with no closed interval and a tail no longer than the period is `unverifiable`, reason `insufficient_window`.
- **A recovery snapshot is not periodic.** The snapshot whose `Anchor Seq` equals an `InstrumentReset`'s new anchor, sent at or after the reset, neither closes nor starts an interval. A later snapshot is periodic again. The reset travels on mktdata, whose reorder buffer drains on its own, so a completed group is judged only when the publisher's mktdata series reaches its `Anchor Seq`, and resets are kept per publisher and era, so a reset before the snapshot port's first datagram counts. At the end of the window a group that still waits is read as periodic, the reading that can only shorten an interval.
- **The published set is the publisher's and the era's.** It is kept for each refdata instance (source IP address, Channel ID) and era, as the reference-data state keeps it, and dropped with that state. A snapshot port at an address that sends no refdata reads the set that the channel froze last. A snapshot port whose own address has no set for its era is judged as with no published set. An instrument outside a known set owes no snapshot, so its snapshots start no clock. While a Valid=1 Manifest Seq change waits for its set to freeze, the checker keeps the snapshots of instruments outside the known set. At the freeze, the snapshots of each instrument that the change added, sent at or after the change, are judged in order before any later one, so its head ends at its first snapshot after the change. The other kept snapshots are discarded. At most 65,536 snapshots are kept on one channel instance. Past that, only the latest snapshot of each instrument is kept. The span to it can hold snapshots that the checker did not keep, so it is `unverifiable`, reason `truncated`, when it is longer than its limit. The spans after it are judged in full. The freeze waits for every definition of the new set, about one definition cycle, and the publisher can snapshot an added instrument in that time.
- **An instrument that a set change adds** starts its clock at the first `ManifestSummary` of the new Manifest Seq, and its head limit is two periods: the publisher "ensures the next snapshot cycle includes the new set" (*Session Lifecycle*, item 6), so it can finish the current cycle first. The instruments of the first set of an era start at the start of the window. Their limit is two periods when the capture saw the publisher start the era: an era after another era of the publisher (a restart), or an era with a datagram whose Sequence Number is 0 on any port, which marks a new publisher or one that took over on a new address (each series starts at 0). A starting publisher sends reference data first, and its snapshot loop starts after that. When the capture did not see the start, the set can have changed just before the window opened, and the checker cannot tell which instruments that change added. So a head of the first set that is longer than one period but not longer than two is `unverifiable`, reason `cold_start`. A longer head is a `violation` against two periods. When the set changes before the capture freezes it for the first time, each instrument of that first set starts at the change, with two periods. A capture that joins a running publisher freezes the set only when it has every definition, about one definition cycle later. During that time the publisher can add an instrument, and the checker cannot tell which instrument the change added.
- **An instrument that a set change removes** is judged to that same summary, and not after it.
- **A Reset Count change starts a new window.** The old era's tails are judged against the old era's last datagram.
- **Loss.** A gap in the instance's snapshot-port Sequence Number series between the two ends of a long interval, a long tail or a long head makes it `unverifiable`, reason `loss` (`capture_loss` when the capture admits the drop). A lost datagram can have carried the snapshot that was due. Each gap is kept as the span of Send Timestamps that the lost datagram can be in: for a sequence gap, between the snapshot-port datagrams around it; for an admitted capture drop, between the publisher's last datagram on any port stamped before the drop and its first datagram stamped after it. The gaps cut the span into stretches with no possible loss. A stretch longer than its limit is a `violation` by itself, so one drop cannot excuse a long silence. The verdict is `unverifiable` only when every stretch is within its limit. The gaps of an era are kept sorted and merged as they come, so a verdict costs the same however many drops the era had. Past 1,024 gaps, the two adjacent gaps with the shortest stretch between them merge into one closed span. A stretch that short does not change a verdict, so an early long silence stays a `violation`. Past 1,024 capture-loss counts, the oldest merge. No gap ever runs to the end of the era.
- **No published set.** Without reference data for the channel, an interval between two periodic snapshots is still judged, but a long tail is `unverifiable`, reason `cold_start`: the instrument can have left the set. The instance also gets one `cold_start` that says the set was not observed.
- **Eviction.** The open tails of an evicted tracker are `unverifiable`, reason `truncated`.
- **The detail says what to do next.** A violation names the channel and says to raise its snapshot rate, or its `--expect-snapshot-cycle` value if the agreed period is longer.

The [rule report](#rule-report) also carries the observed pass time of each instance in `snapshot_pass`.

## Exit codes

| Code | Meaning |
|------|---------|
| `0` | No violations (or only `should` violations without `--strict`) |
| `1` | At least one `must` violation; or at least one `should` violation with `--strict` |
| `2` | Startup/runtime error (bad flags, I/O failure, could not write JSON report). An error that ends a run mid-input is also recorded as `read_error` in the [JSON report](#json-report), so a stored report is never mistaken for a clean pass |

Oracle mismatches on the first occurrence are scored as `mismatch_suspected` in `snapshot_audits_total` and do **not** emit a finding or fail CI. After `--oracle-confirm-cycles` consecutive mismatches with the same signature, a confirmed `Violation` finding is emitted. The confirmed mismatch also stops the instrument's book being trusted, so the group that confirmed it seeds the book again, and the order rules (`REF.*`) grade the deltas after it against the publisher's snapshot rather than against a book that the snapshot contradicts. A suspected mismatch keeps the book, so the next group is compared and a mismatch that repeats is still confirmed.

## Output

### Structured log

Every finding is a structured `slog` line to stderr. Log level is driven by **status** (graded by severity only for a `Violation`), not by severity alone:

| Level | Findings |
|-------|----------|
| `ERROR` | `must`-severity `Violation` (confirmed serious non-conformance) |
| `WARN`  | `should`-severity `Violation`, `Suspected` |
| `INFO`  | `Unverifiable`, `info`-severity `Violation` |
| `DEBUG` | `Pass`, `NA` (observability / not-applicable) |

The process starts at `WARN`, so the steady-state `Unverifiable` stream — which can be tens of thousands of findings per minute on a mid-stream join (loss/cold-start could not be ruled out) — is silent by default and surfaces only in the `dz_conformance_unverifiable_total` metric. Pass `-v` to lower the threshold to `INFO` and see `Unverifiable` lines (e.g. when debugging a pcap).

A `must`-rule that yields an `Unverifiable` finding is *not* an error and does not log at `ERROR`.

```
time=... level=ERROR msg=finding
  rule_id=SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT severity=must status=violation
  feed=mbo instrument_id=42 seq=0 detail="book diverged: 3 orders differ"
```

**Log throttling.** For long-running use, identical `(rule, status)` log lines are rate-limited to one per `--log-throttle` interval (default `1s`). When lines are dropped, the next emitted line for that key carries a `suppressed=N` attribute reporting how many were elided. Throttling touches **only** the log sink: the `Aggregator` (exit code) and Prometheus metrics observe every finding regardless, so counts and alerting are never affected. Set `--log-throttle=0` to log every finding (e.g. for deterministic pcap-replay debugging).

### JSON report

Pass `--json-report path` to write a machine-readable summary at the end of the run. The report is a JSON object with top-level `version`, `commit`, `strict`, `read_error` and `capture_drops`, plus a `rules` array; each entry has a `rule_id`, its `severity` and a `counts` map of status name → count (e.g. `{"rule_id": "FRAME.MAGIC_MISMATCH", "severity": "must", "counts": {"violation": 1}}`). A rule with `unverifiable` findings also carries `unverifiable_by_reason`, breaking that count down by cause — this is the only place a `--pcap` CI run reports it, since a one-shot replay has no Prometheus to scrape. See [Coverage vs. silence](#coverage-vs-silence) for how to read the two together.

`version` and `commit` are the build labels (the same ones `build_info` carries), so a stored report can be attributed to the binary that produced it. `severity`, `strict` and `read_error` together are what make the [exit code](#exit-codes) recomputable from the report alone:

- `read_error` non-empty → **2**. The run ended early on an input error (a truncated pcap, a dead socket), so the counts cover only the frames read before it. It is always present and empty on a run that consumed its input to the end, so a reader can tell a completed run from a binary that never recorded whether it completed.
- otherwise **0** or **1** from the counts: only `must` and `should` violations move the code, and a `should` violation resolves to `0` or `1` depending on `--strict`, which the counts do not record.

`capture_drops` does **not** move the exit code — it says how much of a clean result to believe. It is the datagram count the input failed to record: pcapng `epb_dropcount` summed, plus any packet that reached the reader with fewer bytes than its own headers declare. `0` on a live socket means only that the input has nowhere to say it, and on a legacy pcap that it has nowhere to admit a drop. See [Loss the capture admits to](#loss-the-capture-admits-to).

The remaining exit-2 paths — bad flags, an unbound `--metrics-addr`, no ports configured, an unreadable `--source-registry`, or a failure writing the report itself — abort before or during the write, so they leave no parseable report to misread.

### Rule report

Pass `--rule-report path` to write the rule report at the end of the run. The JSON report says how often each rule held. The rule report says where each outcome occurred. A consumer that keeps one row for each rule and channel instance needs the second answer. It must compare each violation with the loss on that instance, so it must know the instance and the sequence range of the evidence.

The format is declared. `report_format` is `1`. A reader refuses a number it does not know, and ignores a field it does not know. Adding a field does not change the number.

```json
{
  "report_format": 1,
  "feed": "mbp",
  "version": "v0.4.1",
  "commit": "9357d67d8453",
  "read_error": "",
  "capture_drops": 0,
  "unplaced_findings": 0,
  "rules": [
    {
      "rule_id": "FRAME.LENGTH_CONSISTENCY",
      "outcome": "violation",
      "severity": "must",
      "instance": { "source_addr": "192.0.2.1", "channel_id": 0, "dst_port": 51000 },
      "evidence": { "reset_count": 2, "era_index": 1, "first_seq": 4514, "last_seq": 4601 },
      "channel_id": 0,
      "port_role": "snapshot",
      "count": 3,
      "detail": "..."
    }
  ]
}
```

- **One entry for each (rule, outcome, severity, reason, channel instance, era).** `outcome` is one of `pass`, `violation`, `suspected`, `unverifiable` or `na`. `reason` is present on `unverifiable` only, with the value of the `unverifiable_total{reason}` label.
- **`instance` is the channel instance**: `source_addr` (the source IP address, with the same name as the `source_addr` metric label), `Channel ID` and destination port. It is absent when the rule judges the channel and not one path of it (`source_addr` is empty in the metrics for the same reason), or when the port role has no port flag. `channel_id` and `port_role` are always present, so an entry with no instance still has a place.
- **`evidence` is the sequence range, in one era.** `reset_count` is the Reset Count of the era. `era_index` counts the eras of that one channel instance in this run: 1 for its first era, plus 1 each time the instance enters a new Reset Count. Another port of the same source IP address and Channel ID does not move it, and a tracker eviction does not restart it (an instance that comes back in the Reset Count it held continues that era). The Reset Count wraps after 256 resets and `era_index` does not, so a reader keys on `era_index`. `era_index` is absent when the engine has no count for the instance: it counts at most 16,384 instances. `evidence` is absent when `instance` is absent, or when the engine has no era for the instance.
- **Ranges.** A `violation` or `suspected` key has one entry for each contiguous range. Ranges that touch or overlap merge into one. One key keeps up to 64 ranges. Past that bound, the two neighbouring ranges with the smallest gap merge, so every finding is still inside a range. Any other outcome has one range, from the lowest to the highest sequence number.
- **A bound on placed keys.** A live subscription can see an unbounded number of source IP addresses and eras. The report keeps at most 16,384 keys that name an instance. Past that bound a finding goes into an entry with `"overflow": true`, no `instance` and no `evidence`, and the report counts it in `unplaced_findings`. The counts stay exact. Only the placement is lost.
- **`count` is the number of findings in the entry.** The counts of all entries for one rule sum to the counts in the JSON report.
- **`detail` is the message of the earliest finding in the entry's own range.** The engine emits its end-of-run findings in Channel ID and Instrument ID order, so one input gives one report.

- **`snapshot_pass` is the observed pass time of each snapshot-port channel instance.** It is present only when the run sets `--expect-snapshot-cycle` and observed at least one interval. Each entry has the `instance`, the number of `intervals` between two consecutive periodic snapshots of one instrument in every era of the run, and their median and maximum in seconds (`p50_seconds`, `max_seconds`). An interval with loss between its two ends is not counted. Past 4,096 intervals for one instance the median is an estimate from a uniform random sample of every interval, drawn from a fixed seed, so one input gives one report; the maximum stays exact. Use it to size the cycle, which the market-by-price spec says MUST be tuned to the channel's level count.

```json
"snapshot_pass": [
  { "instance": { "source_addr": "192.0.2.1", "channel_id": 0, "dst_port": 51000 },
    "intervals": 9, "p50_seconds": 5.00005766, "max_seconds": 5.000589382 }
]
```

`testdata/rule_report_mbp.golden.json` is the rule report of the committed market-by-price capture. A reader in another repository can test against it.

### Prometheus metrics

Pass `--metrics-addr` to expose metrics at `/metrics`. Liveness probe at `/healthz`.

## Metrics

All metrics are prefixed `dz_conformance_`.

| Name | Type | Labels | Meaning |
|------|------|--------|---------|
| `violations_total` | counter | `feed`, `rule_id`, `severity`, `source_addr` | Confirmed conformance violations. See [The `source_addr` label](#the-source_addr-label) |
| `unverifiable_total` | counter | `feed`, `rule_id`, `reason`, `source_addr` | Checks that could not be verified, by cause. `reason` is a closed enum (`core.Reason*`): `loss`, `capture_loss`, `cold_start`, `reorder`, `pending`, `overflow`, `truncated`, `insufficient_window`, `superseded`, `untrusted`, `bound_subset`, `transition`, `unspecified` |
| `checks_total` | counter | `feed`, `rule_id`, `result`, `source_addr` | All checks by result — the **denominator** for every rule, see [Coverage vs. silence](#coverage-vs-silence). Sum over `source_addr` to get the denominator of the channel |
| `transport_loss_total` | counter | `port`, `source_addr` | Transport loss events by port (`mktdata`, `refdata`, `snapshot`) and publisher: a forward gap in the sequence series of one channel instance, or a received datagram discarded unclassified (a late one of an era the port left, or one still buffered when its instance was evicted). An event is not a datagram |
| `missing_seqs_total` | counter | `port`, `source_addr` | Sequence Numbers that the forward gaps skipped. A discarded datagram adds nothing: it is not missing from the series |
| `datagrams_total` | counter | `port`, `source_addr` | Datagrams that moved the sequence series of one channel instance forward. `missing_seqs_total / (datagrams_total + missing_seqs_total)` is the loss ratio of one publisher on one port |
| `transport_corruption_total` | counter | `port`, `reason` | Transport corruption events |
| `snapshot_audits_total` | counter | `result` | Snapshot oracle outcomes (`match`, `mismatch_suspected`, `mismatch_confirmed`, `unverifiable`) |
| `instruments_state` | gauge | `status` | Instrument count per state (registered; not yet populated by current engine code) |
| `build_info` | gauge | `version`, `commit` | Always 1; carries build labels |
| `rule_info` | gauge | `rule_id`, `severity`, `summary`, `spec_url` | Always 1; static per-rule metadata for the active feed. One series per applicable rule (set once at startup). Join by `rule_id` to label the counters with a human summary and a link to the spec section. |
| `uptime_seconds` | gauge | — | Seconds since process start |

Cardinality is bounded: `rule_id` is a fixed enum (from `core/registry.go`), `port` has 3 values, `reason` is a small enum, and `source_addr` has at most 34 values (see below). `rule_info` adds one series per feed-applicable rule with fixed `summary`/`spec_url` label values (sourced from the registry's `RuleDoc`); these bounded strings live **only** on `rule_info`, never on the high-rate counters.

### The `source_addr` label

A validator subscribes to a group, so it receives every path of a channel merged. `source_addr` on `violations_total`, `unverifiable_total` and `checks_total`, and on the transport metrics `transport_loss_total`, `missing_seqs_total` and `datagrams_total`, tells the paths apart. It has three kinds of value:

| Value | Meaning |
|-------|---------|
| an IP address | The rule judges one **channel instance**, and this is the publisher of that instance. |
| empty | The rule judges the channel. No single publisher is its subject. |
| `other` | The rule judges one channel instance, but the label has no value left for its publisher. |

**The rule catalog decides which rules carry an address.** A rule carries one only if all the state that it reads is keyed on the channel instance. `core.StateKind.InstanceScoped` gives the answer for each row of `core/registry.go`: the tier-1 rules (`StateNone`), which judge one datagram, and the six tier-2 rules that judge one path (`StateInstanceCounters`). Five of them read the per-instance trackers: `FRAME.SEQ_DUP_DIVERGENT`, `FRAME.SEQ_RESET_GAP`, `FRAME.SEND_TS_MONOTONIC`, `FRAME.MKTDATA_SEQ_START` and `HEARTBEAT.CADENCE`. The sixth, `MBP.DELTA.ABSOLUTE_APPLY`, reads one message and no state between messages. The market-by-order rules that read the market-by-order state of one publisher (`StateMBOInstance`), which is keyed on `(source IP address, Channel ID)` across the publisher's port roles, also carry one: the per-instrument sequence, Batch ID, snapshot, reset, reconstructed-book and round-robin rules. Each other rule reads state that every path of the channel fills, or state that the engine keys on the instance but whose catalog entry has not moved (the reference-data rules, including the market-by-order price-bound rules; see [Known limitations](#known-limitations)). Its label is always empty.

**An empty value is a statement, not an unknown.** Do not resolve it to a publisher. To read the verdicts of a channel, select `source_addr=""`. To read the verdicts of one path, select its address. To get the total of a rule, sum over the label.

**The label is bounded.** Nothing authorises a source address, and a `CounterVec` keeps each label value until the process stops. The first 32 addresses that a finding or a transport metric names each get a label value (`maxSourceAddrLabels` in `report/prom.go`), from one set that all these metrics share. A sender that only sends heartbeats takes a value too, through `datagrams_total`. Each later address gets `other`. Those findings and datagrams are still counted, so the limit costs attribution and never coverage. A redundant feed has two publishers, so a series with `source_addr="other"` means that addresses change often or that a sender floods the group. A restart of the process clears the set.

**Alerts.** `ConformanceMustViolation` and `ConformanceCoverageLoss` sum over `source_addr` before they test a rule, so the label does not change when they fire. The alert does not carry the label. To find the publisher, query the counter by `rule_id` and read `source_addr`.

**Note:** both `build_info` labels are wired from build vars — set them with `-ldflags "-X main.version=… -X main.commit=…"`. They default to `version="dev"`, `commit="none"`.

## Building

```bash
go build -o dz-conformance .
```

With build info (this is what `--version`, `build_info` and the JSON report show):

```bash
go build -ldflags "-X main.version=v0.1.0 -X main.commit=$(git rev-parse --short=12 HEAD)" -o dz-conformance .
```

## Testing

```bash
go test ./...
```

Most tests use synthetic wire-format bytes (no network). `input/pcapng_test.go` assembles pcapng files block by block rather than with a writer library, because the field under test — `epb_dropcount` — is a per-packet option no Go pcapng writer emits, so a library-produced fixture could not carry it. `golden_test.go` builds conformant pcaps programmatically, runs them through `Run()`, and asserts exit code 0 with zero must-violations. A separate fixture drift guard (`TestGoldenPcapFixtures`) compares the generated pcap bytes against committed `testdata/*.pcap` files byte-for-byte; set `TESTDATA_UPDATE=1` to regenerate fixtures after an intentional protocol change. `input/multicast_test.go` contains a live UDP loopback test that skips automatically in short mode or environments where multicast on loopback is unavailable.

## CI usage

Run against a reference capture in your publisher's release pipeline:

```bash
./dz-conformance \
  --feed mbo \
  --pcap publisher-release.pcap \
  --mktdata-port 7003 \
  --refdata-port 7004 \
  --snapshot-port 7005 \
  --strict \
  --json-report conformance-report.json
# exits 0 on clean, 1 on any violation
```

## Running as a long-running service

The tool has two operating modes:

- **`--pcap` replay = one-shot / CI.** Reads the file (`pcap` or `pcapng`) to EOF, writes the report, and exits with the [exit code](#exit-codes) above. This is the batch gate shown under [CI usage](#ci-usage).
- **Live multicast = long-running daemon.** The read loop runs until `SIGINT`/`SIGTERM` (or a fatal read error), serving Prometheus metrics the whole time. This is the primary production deployment — a persistent per-feed monitor, e.g. on the host that already records the feed.

For a 24/7 deployment:

- **One instance per feed.** `--feed` is singular (each feed has its own frame magic and rule subset). Run separate processes for `tob`, `midpoint`, `mbo`, and `mbp`, each with its own `--metrics-addr`.
- **Supervise it.** A read error exits the process with code `2`; there is no internal reconnect (e.g. on an interface flap). Run under `systemd` or Docker with a restart policy such as `restart: unless-stopped`.
- **Alert on metrics, not the exit code.** The `0/1/2` exit code is a batch artifact and is meaningless for a live instance (which only exits on signal/error). Live alerting watches `dz_conformance_violations_total` (and the `should`-graded `unverifiable`/`suspected` counters) via Prometheus.
- **Tame log volume.** Status-based levels keep the default (`WARN`) stderr stream to confirmed violations plus `Suspected` (oracle candidates) — the `Unverifiable` firehose is suppressed unless `-v` is passed; `--log-throttle` (default `1s`) bounds repeats. See [Structured log](#structured-log).
- **Set `--expect-order-reduce` before an `mbo` instance runs a release with `MSG.ORDER_REDUCE_DECLARED`.** That rule reports every `OrderReduce` on a `(channel, Source ID)` that the flag does not name as a `must` violation, and with the flag unset or empty it names none. On a feed that sends `OrderReduce`, an upgrade without the flag makes `ConformanceMustViolation` fire. Give the pairs that the feed documentation declares: `DZ_MBO_EXPECT_ORDER_REDUCE` in the [demo monitoring stack](#demo-monitoring-stack), or the flag in the deployment that starts the binary. See [Feed documentation declarations](#feed-documentation-declarations).
- **Restarts reset deep verifiability, not structural checks.** Every restart re-enters cold-start: the stateful referential/oracle checks stay `Unverifiable` for an instrument until a snapshot group seeds its book (see [Known limitations](#known-limitations)). A restart inside a snapshot group reports the tail of that group (its SnapshotOrders and the SnapshotEnd that closes it, before the first SnapshotBegin seen from the channel instance) as `unverifiable`, reason `cold_start`. An orphan after that SnapshotEnd, of another Snapshot ID, or on a snapshot series received from Sequence Number 0, is graded; an orphan of an era that a Reset Count change ended is `unverifiable`, reason `transition`. A freeze of a channel instance's definition set keeps an open snapshot group whose instrument stays in the set. **Tier-1 structural rules are restart-immune** — magic, schema, datagram length, message-count, enum/port placement fire on every datagram regardless — so even a freshly (re)started or flapping instance still catches all structural non-conformance immediately; only the deep MBO/oracle coverage needs a stable, from-session-start process.

Memory is bounded for indefinite operation: the per-`(era,seq)` dedup map is FIFO-evicted via a fixed `2×--reorder-window` ring (it does **not** grow with the sequence space), the per-instance tracker map is capped and evicts the least-recently-seen instance (see [Sequencing keys on the channel instance](#sequencing-keys-on-the-channel-instance)), books/trackers are keyed by the live instrument set and pruned on manifest bumps / cleared on era resets, and metric cardinality is fixed — each finding series is keyed by `feed × rule_id × source_addr` plus one small bounded enum (`severity`, `result`, or `reason`), never the free-form `detail`. `source_addr` is bounded too (see [The `source_addr` label](#the-source_addr-label)).

The market-by-price delta journal is the largest of those structures and the one to size a host against. `engine.maxMBPJournal` bounds it at 16,384 entries per instrument, 32 bytes each — 0.5 MiB per instrument, so 39 MiB for a 78-instrument venue and ~500 MiB for a 1,000-instrument one, if every instrument sat at the bound. None do in practice: the journal is pruned at every completed snapshot group, and a 78-instrument Phoenix capture peaked at 9,529 entries on its busiest instrument and 54,631 across all of them at once — 1.7 MiB. What moves that peak is the publisher's snapshot cycle, since a journal must span one rotation: stretching the cycle for bandwidth stretches this too, and an instrument whose delta rate outruns the bound goes `Unverifiable` (`unverifiable_total{reason="overflow"}`) until a snapshot baseline subsumes what was dropped, rather than the journal growing without limit.

The market-by-order book keeps three sets of IDs that left the book or were not tracked in it: removed order IDs, hidden order IDs and the Trade IDs of `OrderExecute` messages. They let `REF.OPERATION_AFTER_REMOVAL`, `REF.*_DANGLING_ORDER` and `TRADE.EXEC_GROUPING` tell a known ID from an unknown one. Each set keeps only its most recent IDs: `engine.maxRemovedIDs` is 16,384 per instrument, `engine.maxHiddenIDs` is 131,072 and `engine.maxExecTradeIDs` is 16,384. A full set costs about 68 bytes for each ID of its limit, so an instrument at all three limits uses about 11 MiB. Size a host against the removed set, because every order leaves the book and the set fills on every feed: at 1.1 MiB per instrument, a 346-instrument feed holds about 370 MiB of removed IDs. On a feed that sends Trade IDs on `OrderExecute` (the spec allows 0 only when the ID is unavailable, so a non-zero Trade ID is the normal case), the Trade ID set fills too, at the same 1.1 MiB per instrument, so add as much again: 2.2 MiB per instrument, about 740 MiB for that feed. Plan for 370 MiB only on a feed whose Trade IDs are all 0. A Trade arrives next to its executes, so that limit costs `TRADE.EXEC_GROUPING` no coverage. The hidden set fills only on a feed that sends hidden orders. When a set is full, it evicts its oldest ID and records the range of evicted IDs. A message for an ID that is not in the set but is in that range gets `Unverifiable` (`unverifiable_total{reason="overflow"}`) on the rules above, not a violation, because the ID may be one the set evicted. An ID out of that range still gets a decision, so a dangling ID above every evicted ID is still a violation. The limit therefore also bounds `REF.CANCEL_DANGLING_ORDER`, `REF.EXEC_DANGLING_ORDER` and `REF.REDUCE_DANGLING_ORDER`: a cancel, an execute or a reduce for an order whose add never arrived is a violation only until evictions pass its ID. On the busiest instrument of the capture above that is about 45 seconds after the missing add, and about 10.5 minutes on an average one. The evicted range only grows until the next Reset Count, so after that the dangling ID is `Unverifiable` for the rest of the era. Before this limit, the sets grew for the full length of a Reset Count era, about 1 GB/h on a busy feed. The first version of the limit still grew by 16 bytes for each removal: an evicted ID stayed in the array that holds the queue, because the queue dropped evicted entries only when it also held stale ones.

## Demo monitoring stack

This directory ships a **self-contained** monitoring demo — the conformance subscriber plus Prometheus (scrape + alerts) and Grafana (the per-rule dashboard):

```bash
cp .env.example .env        # edit DZ_MBO_* / DZ_INTERFACE for your feed
docker compose up --build
open http://127.0.0.1:3000  # admin / GF_ADMIN_PASSWORD
```

| Path | Role |
|------|------|
| [docker-compose.yml](docker-compose.yml) | `dz-conformance` + `prometheus` + `grafana` (build context is this self-contained module) |
| [prometheus/prometheus.yml](prometheus/prometheus.yml) | scrapes `dz-conformance` at `127.0.0.1:9094` |
| [prometheus/alerts/conformance.yml](prometheus/alerts/conformance.yml) | must-violation page + coverage-loss / rule-stopped-verifying / transport-loss / target-down warnings |
| [prometheus/rule_tests/](prometheus/rule_tests/) | `promtool test rules` unit tests for those alerts (run in CI; kept out of `alerts/` because `prometheus.yml` globs that directory as `rule_files`) |
| [grafana/dashboards/conformance.json](grafana/dashboards/conformance.json) | the `dz_conformance_*` dashboard, including the per-rule conformance table |
| [grafana/provisioning/](grafana/provisioning/) | auto-registers the Prometheus datasource and the dashboard |

## Known limitations

The tool is correct (no false `Violation`s) and complete for its primary use case: validating a feed captured from the publisher's **session start**. Two boundaries are deliberately conservative — both fail toward `Unverifiable`, never toward a false violation:

- **The market-by-order state is keyed by instance.** Per-instrument sequencing, the reconstructed book, the snapshot groups, the Batch ID and the Reset Count era are keyed by `(source IP address, Channel ID, …)`, as *Redundant Channel Instances* in the market-by-order spec requires. Two publishers on one Channel ID keep separate books, and the restart of one publisher does not discard the state of the other. The verifiability gate of those rules is the window of the instance itself, so loss on one path does not downgrade the findings on another. `SNAP.ROUND_ROBIN_COVERS_MANIFEST` judges each instance on its own snapshot cycle and its own definition set, and an instance that sent reference data but no market-by-order datagram gets `insufficient_window` for each of its instruments, except on a channel where a market-by-order state reads its set from another address: there it can be the refdata half of that publisher, which is already judged. An instance at an address with no reference data of its own reads the set of another instance, so it follows that set's changes too. Their findings name the publisher in `source_addr` (`StateMBOInstance`), also at end of run and at eviction, where the engine visits the instances one by one. The price-bound rules read reference data and stay with the reference-data rules.
- **A market-by-order publisher sends the mktdata and snapshot ports of a channel from one source address.** The spec keys a subscriber's channel state on `(source IP address, Channel ID)`, and so does the tool. A publisher that sends its snapshots from another address than its mktdata is graded as two instances. The rules that need the mktdata instance's snapshot port (`RESET.SNAPSHOT_FOLLOWS`) report `na` for it, because its snapshots arrive in the other instance. No snapshot seeds the mktdata instance's book, so its `REF.*` rules stay `unverifiable`. `SNAP.ANCHOR_IS_MKTDATA_SEQ` has no mktdata series to compare against in the snapshot instance, so it does not run there. The tool does not join the two addresses: that needs a mapping from addresses to publishers, which the spec leaves to the deployment. The market-by-price state is keyed by channel and has no such limit.
- **The market-by-price state is keyed by channel, not by instance.** Per-instrument sequencing, the reconstructed books and the snapshot groups are keyed by `(channel_id, …)`, so two instances of one channel feed one set of them. Where a spec requires the full `(source IP address, channel, …)` key (*Redundant Channel Instances*), this is a boundary and not conformance to it. It is conservative rather than wrong: the verifiability gate on those rules is the **OR** across the channel's instances, so any instance's loss downgrades them to `Unverifiable` instead of blaming the publisher for an anomaly the loss could explain. `HEARTBEAT.CADENCE` is the exception and gates per instance, because its baseline is per instance. There is a second consequence. A publisher replaced at a new address restarts the instrument when its first delta does not continue the old series, but two paths that serve one Channel ID *at the same time* with the same Per-Instrument Seq series look like a replacement on every delta from the other address. The instrument then restarts again and again, so `MBP.DELTA.PERINSTR_DENSITY` and `MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT` report nothing but `Unverifiable` for that channel: a gap or a mismatch on one path is missed, and none is fabricated. Paths on distinct Channel IDs are not affected. `TestMBPTwoLivePathsOnOneChannelAreNotJudged` pins this until the per-instrument state is keyed by channel instance.
- **A market-by-price instrument restarts on a new publisher session.** Its book stays keyed by channel, because the snapshot and mktdata ports of one channel can be on different addresses. A Reset Count change wipes it. A new source IP address in the same Reset Count does not, so an instrument also restarts when a delta from another address does not continue its series, or when a group from another address is behind the adopted baseline. A group from another address at or past the baseline is adopted and not diffed (`unverifiable`, reason `transition`). Without this, a replacement publisher's deltas were dropped as late duplicates and every group was diffed against the old session's ladder.
- **A market-by-price group is not compared across a hole after its baseline.** The oracle replays the adopted baseline at its `Last Instrument Seq` K and the journal of deltas after K. Three things leave the journal without some of the deltas after K. The first delta of an instrument seeds its Per-Instrument Seq tracker at its own number, after a cold start and after a restart, and a group from before that number can then become the baseline (`cold_start`). Each capture object is a cold start, so this occurs at object boundaries with no loss. A forward gap skips deltas, and a group from before the gap that arrives late can then become the baseline (`loss`). A group behind the adopted baseline becomes the baseline, and the deltas between the two baselines were pruned with the later one (`reorder`). In each case the next group is `unverifiable` with that reason and becomes the baseline. The oracle compares again from the first baseline at or past the hole. Before this, the replay reported the deltas missing from the journal as a `MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT` violation.
- **The reference-data state machine is keyed by instance.** Its state — Manifest Seq, expected count, definition set, Reset Count — is keyed by `(source IP address, Channel ID)`; the refdata destination port is the same for every entry. A replacement publisher at a new address starts cold, so a new era at a lower Manifest Seq is not read as a regression of the publisher it replaced, and two redundant publishers on one Channel ID keep separate sets. A rule that reads reference data for a mktdata or snapshot datagram (`TOB.QUOTE.REFDATA_KNOWN`, the midpoint, MBO and snapshot consumers) uses the instance at the datagram's source IP address, and otherwise the instance that sent refdata most recently. While that address's first refdata datagram is still in its reorder buffer, it uses none, so a replacement publisher's quotes are not judged against the set of the publisher it replaced. The `EndOfSession` mark that `REFDATA.VALID_FLAG_WHILE_SERVING` reads is keyed the same way. When the address that sent it has no refdata instance (a publisher whose mktdata and refdata come from different addresses), the mark covers the whole channel. The refdata rules still report no `source_addr`: their catalog entries are unchanged.
- **`TOB.QUOTE.REFDATA_KNOWN` waits for the refdata sent before the message.** Each port has its own reorder buffer, and the refdata port sends a few datagrams a second, so the checker classifies a `ManifestSummary` seconds after it arrives and classifies a later quote first. A publisher that adds an instrument sends the summary with the new `Manifest Seq` before the first quote for the new Instrument ID. So an Instrument ID that is not in a ready set is not decided at once. The verdict waits until the refdata instance's buffer holds no datagram with a `Send Timestamp` at or before the message's, and is then decided on the set at that point: `pass` when the set holds the ID, `na` when the set changed and is not ready yet, and `violation` when the set is ready and does not hold the ID. When the refdata path sent nothing for 10 s (or two `--expect-manifest-cadence` intervals, if that is more), its buffer is not released before the end of the run, and the verdict is `unverifiable`, reason `loss`, as for `REFDATA.NEVER_REACHES_READY`. An eviction of the refdata instance makes the held verdicts `unverifiable`, reason `truncated`.
- **A market-by-price mismatch waits for the group's `Anchor Seq`.** The snapshot is the state after every mktdata datagram with a `Sequence Number` at or below its `Anchor Seq`. An `InstrumentReset` is one of those datagrams, and it does not move the Per-Instrument Seq. The publisher sends the reset first and the recovery group after it, but the two travel on different ports, so the engine can complete the group before it classifies the reset. When the ladders differ and the mktdata series of the delta address is not yet at the anchor in the group's era, `MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT` holds the result. A reset of the instrument with `New Anchor Seq` at or below the anchor makes it `unverifiable`, reason `transition`. The mktdata series at the anchor with no such reset makes it a violation. A later mktdata era, a new era of the channel, or the end of the run makes it `unverifiable`, reason `pending`. A match does not wait. At most 1,024 results wait; past that, the oldest is `pending` ([#152](https://github.com/malbeclabs/edge-feed-spec/issues/152)).
- **A market-by-price mismatch after market-data loss is `unverifiable`, reason `loss`.** A lost datagram can carry an `InstrumentReset`, which discards the ladder and does not move the Per-Instrument Seq, so its loss leaves no gap in the instrument's series. The recovery group then differs from the ladder the engine still holds. The baseline is the ladder after every mktdata datagram at or below its `Anchor Seq`, and the group is the ladder after every one at or below its own. So the engine records, per channel and era, the mktdata Sequence Numbers that a forward gap or a truncated datagram lost. When one of them is after the baseline's `Anchor Seq` and at or below the group's, `MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT` reports a mismatch as `unverifiable`, reason `loss` (`capture_loss` when the recorder admitted the drop), and not as a violation. The check runs only where the verdict is final: when the group completes after the mktdata series reached its anchor, and when a held mismatch reaches its anchor. A mismatch that can still wait is held, so a reset that arrives late makes it `transition`, not `loss`. The order in which the ports drain does not change the result. A match still passes, and a loss outside that range does not excuse a mismatch. Three limits apply. The ranges are per channel, as the rest of the market-by-price state is, so a gap on any instance of the channel counts. Each channel keeps at most 256 ranges, and a discarded range still counts when it ends after the baseline's anchor. A drop with no Sequence Number (a datagram lost with an evicted instance, or one too short to name its channel) counts when it arrived after the datagram that completed the baseline ([#154](https://github.com/malbeclabs/edge-feed-spec/issues/154)).
- **A book becomes trusted only from a snapshot, and only where the snapshot lines up.** The referential-integrity and snapshot↔delta oracle checks run only on an instrument whose book is *trusted*. A complete, clean snapshot group seeds the book and makes it trusted, as *Cold Start* step 5 of the market-by-order spec prescribes. A first delta at `Per-Instrument Seq = 1` does not, because the book at the start of an era can hold resting orders that only a snapshot announces. The engine applies deltas as they arrive and logs the most recent ones of each instrument, so a group seeds the book when the delta history lines up with the group's `Last Instrument Seq` K: the tracker is at K; the tracker is past K and the log holds every delta after K, which the seed applies to the snapshot book as *Cold Start* step 6 prescribes; or no delta of the instrument has arrived and K is 0, the group is a recovery snapshot, or this subscriber classified every mktdata datagram of the instance after the group's `Anchor Seq`. A per-instrument gap makes a book untrusted until a group after the gap lines up. A gap in the instance's mktdata series makes every book of the instance untrusted the same way, because a lost datagram can carry an `InstrumentReset`, which the Per-Instrument Seq does not show; the next group of each instrument seeds it again, so the order rules and the oracle stop for one snapshot cycle, not for the rest of the era. A group anchored before the gap does not seed, because it can show the book from before a lost `InstrumentReset`, and the oracle waits until the mktdata series reaches the group's `Anchor Seq`. The oracle compares a book past K in the same way, with the snapshot book and the logged deltas after K. A logged delta whose order is in one book and not the other when it applies, or in both with other fields, is a mismatch too, because a later delta can remove the evidence of a snapshot defect. Without `--snapshot-port` no group reads the log, and the engine keeps none. A snapshot cannot carry an order an execute left at zero (a SnapshotOrder has Quantity > 0), so the oracle does not count such an order, and the cancel of one that a seed left out is `unverifiable`, reason `cold_start`. It does not compare a book with the group that seeded it. It reports a book that no group has seeded yet as `cold_start`, and a seeded book that a gap made untrusted as `untrusted`. Without `--snapshot-port` no book is seeded, and the CLI names the rules that then cannot decide.
- **An `InstrumentReset` does not end the open snapshot group.** The reset uses the mktdata port and the group uses the snapshot port. The engine reads each port on its own socket, so it can read the reset before the rest of a group that the publisher sent first. A reset of another instrument does not change the group. A reset of the group's own instrument, with a `New Anchor Seq` after the group's `Anchor Seq`, discards the group (*Subscriber behaviour* step 1). The publisher can complete that group (option a), so the engine keeps it open and grades its structure: a malformed group is still a violation, and an orphan after the group closes is still a violation. The group does not seed a book, is not a recovery snapshot, is not a baseline and does not count for `SNAP.CYCLE_PERIOD`. The oracle reports it `unverifiable`, reason `transition`. The publisher can also stop that group (option b), so a discarded group with no `SnapshotEnd` is `unverifiable`, reason `transition`, at the next `SnapshotBegin`. At the end of the run, market-by-order reports it the same way, and market-by-price reports it as it reports every open group: `unverifiable`, reason `truncated`. The reset can also overtake the whole group, its `SnapshotBegin` included. Each feed then marks a group of the instrument anchored before `New Anchor Seq` in the same way when it opens, until the recovery completes ([#172](https://github.com/malbeclabs/edge-feed-spec/issues/172)). In market-by-order the instrument still waits for its recovery, so a publisher that sends none, or one anchored before the reset, fails `RESET.SNAPSHOT_FOLLOWS`. The two feeds take the recovery snapshot differently. Market-by-price takes a group with an `Anchor Seq` at or after `New Anchor Seq`. Market-by-order takes only a group at `New Anchor Seq`: a group after it stays open, and its `SnapshotEnd` reports `RESET.RECOVERY_SNAPSHOT_ANCHOR_MATCHES_RESET`. A `SnapshotBegin` of the same instrument while its group is open, anchored past the mktdata series read so far, can be that recovery snapshot ahead of its reset, so market-by-order reports the open group `unverifiable`, reason `reorder`, while the mktdata port has a gap or holds unread datagrams ([malbeclabs/hyperliquid#745](https://github.com/malbeclabs/hyperliquid/issues/745)).

One further gap is a **silence** rather than a conservative downgrade: `HEARTBEAT.CADENCE` measures an instance's silence when that instance's *next* mktdata frame arrives, so an arm that dies and stays dead is never reported — the outage a two-arm deployment is most likely to suffer. Nothing fabricates a violation, but nothing reports the outage either, while the surviving arm keeps `checks_total{result="pass"}` climbing. Closing it needs an end-of-observation sweep over the mktdata instances, and that sweep needs a clock of its own: the naive version — measure each instance's last mktdata frame against the last wire timestamp seen — fires on any capture that simply ends mid-silence, reporting 5 s of silence on `nonconformant_mbp.pcap` where nothing died. So it is a follow-up with its own tests, not a rider on a keying change.

Two further boundaries are about **scope** — rules that could be written and have not been, rather than rules that hedge:

- **Market-by-price does not yet cover the whole spec.** What it does cover: datagram, message-length and port-placement checks across the feed's message types through `tier1.go`; the three `MBP.DELTA.*` rules for per-instrument sequencing and absolute-apply semantics; `MBP.SNAP.GROUP_STRUCTURE`; `RESET.ANCHOR_SEQ_IS_CURRENT_FRAME`; `MBP.SNAP.RECONSTRUCTED_BOOK_MATCHES_SNAPSHOT`, the deep one; and, with `--expect-snapshot-cycle`, `MBP.SNAP.CYCLE_PERIOD`, which also reports each instrument of the published set that a window longer than the cycle never snapshotted. Beyond those, several requirements the spec states normatively have no rule behind them: [Crossed-Book Monitoring](../../market-by-price/spec.md#crossed-book-monitoring) and the publisher's matching "not emit a settled crossed book" (`mbpBook.crossed()` exists and is unused — `engine/mbp_book.go` says so at its head), the `Depth Bound` obligations of *Publisher Behavior* item 7 (`0` when the book is complete, and no `Quantity = 0` for a level that merely fell out of a declared depth window), the enum ranges on `LevelUpdate`'s `Side`/`Action` and `BookClear`'s `Clear Side`/`Scope`, price bounds against reference data, the *recovery* half of per-instrument reset handling, and snapshot round-robin coverage and monotonicity. Market-by-order has a rule for each of those last four; they are registered `mboOnly` because their emit paths read market-by-order messages, not because the market-by-price spec is silent. With `--expect-snapshot-cycle`, `MBP.SNAP.CYCLE_PERIOD` covers round-robin coverage too; without it, no market-by-price rule does. Widening one means giving it a market-by-price emit path, not editing its `Feeds` list — a rule listed for a feed whose findings never carry that feed produces the inverse of the starvation trap above. Tracked as [#54](https://github.com/malbeclabs/edge-feed-spec/issues/54) (crossed book), [#55](https://github.com/malbeclabs/edge-feed-spec/issues/55) (enums, `Depth Bound`), [#56](https://github.com/malbeclabs/edge-feed-spec/issues/56) (price bounds) and [#57](https://github.com/malbeclabs/edge-feed-spec/issues/57) (reset recovery, snapshot family).
- **`testdata/` has no conformant market-by-price capture.** `conformant_{mbo,tob,midpoint}.pcap` pin the positive path for their feeds; market-by-price has only `nonconformant_mbp.pcap`, a pre-2.0 fixture that exits 1 by design. So the feed's clean-run behaviour is pinned by synthetic tests in `engine/` and not by a golden capture — [#58](https://github.com/malbeclabs/edge-feed-spec/issues/58).

The [Order-Intent](../../order-intent/spec.md) and [Perp Stats](../../perp-stats/spec.md) feeds have **no checker at all**: `core.Feed` has four values, and neither spec is mentioned anywhere under `tools/`. `--feed` rejects anything else, so this is a visible absence rather than a silent one — [#59](https://github.com/malbeclabs/edge-feed-spec/issues/59) and [#60](https://github.com/malbeclabs/edge-feed-spec/issues/60).

Minor: the `dz_conformance_instruments_state` gauge is registered but not yet populated. This does not affect violation detection or the CI exit code.

## Releasing

Releases are cut from the **conformance release** GitHub Actions workflow
(`.github/workflows/conformance-release.yml`), run via *Run workflow*
(`workflow_dispatch`):

- **version** — `vMAJOR.MINOR.PATCH` or a prerelease like `v0.1.0-rc.1`.
- **ref** — git ref to build from (default `main`).

The workflow lints, runs `go test ./...`, builds a static `linux_amd64`
binary (`-ldflags -X main.version=<version> -X main.commit=<sha>`), pushes the
annotated tag `conformance/<version>`, and publishes a GitHub Release with:

- `dz-conformance_<version-without-v>_linux_amd64.tar.gz`
- `dz-conformance_<version-without-v>_linux_amd64.tar.gz.sha256`

Versions containing `-` are marked as prereleases. The deploy side
(`malbeclabs/infra`, role `dz_conformance`) consumes these assets by name.

**`--version` output is part of that contract.** The role runs the installed binary,
trims a leading `v`, and requires `^[0-9]+\.[0-9]+\.[0-9]+([-+].*)?$` to decide whether
to re-download; build metadata after a `+` is ignored in the semver comparison, but a
space, a parenthesis or a second line is not accepted and makes every Ansible run
re-download the binary and restart every instance. `main_test.go` asserts the shape,
including the `vX.Y.Z-rc.N+<commit>` prerelease form.
