package engine

import (
	"net/netip"
	"testing"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
	wb "github.com/malbeclabs/edge-feed-spec/tools/conformance/wire/wirebuild"
)

// fires decodes raw on the given feed/magic/port, runs it through the engine, and
// reports whether ruleID appears among the findings with Status==Violation (or, for
// Info-severity rules, with any status — Info rules are observability signals).
func fires(t *testing.T, feed core.Feed, magic uint16, raw []byte, port core.Port, ruleID string) bool {
	t.Helper()
	return firesCfg(t, Config{Feed: feed, SourceRegistry: stubRegistry{}}, magic, raw, port, ruleID)
}

// firesCfg is fires with the Config cfg.
func firesCfg(t *testing.T, cfg Config, magic uint16, raw []byte, port core.Port, ruleID string) bool {
	t.Helper()
	f, sf := wire.Decode(raw, magic)
	ac := &allCapture{}
	e := New(cfg, ac)
	e.Process(srcA, f, port, sf)
	e.Flush() // drain reorder buffer before inspecting findings
	meta, ok := core.Lookup(ruleID)
	if !ok {
		t.Fatalf("unknown rule %s", ruleID)
	}
	for _, fn := range ac.findings {
		if fn.RuleID != ruleID {
			continue
		}
		if meta.Severity == core.Info {
			// Info rules: any finding (Pass counts as "fired" for the observable
			// side-effect; for the "bad" vector we just want the rule to appear).
			return true
		}
		if fn.Status == core.Violation {
			return true
		}
	}
	return false
}

// allCapture collects every finding.
type allCapture struct {
	findings []core.Finding
}

func (a *allCapture) Record(f core.Finding)                       { a.findings = append(a.findings, f) }
func (a *allCapture) TransportLoss(core.Port, netip.Addr, uint64) {}
func (a *allCapture) Accepted(core.Port, netip.Addr)              {}
func (a *allCapture) TransportCorruption(core.Port, string)       {}
func (a *allCapture) SnapshotAudit(string)                        {}
func (a *allCapture) SetInstrumentState(string, int)              {}

// stubRegistry allows source IDs 1–1023 (production range), denies 0 and
// anything >= 1024 that is not in the private range check.
type stubRegistry struct{}

func (stubRegistry) Allowed(id uint16) bool { return id >= 1 && id <= 1023 }

// --- body builder helpers ---

// orderAddBody builds a conformant-by-default OrderAdd body.
// side: 0=bid,1=ask; orderFlags: 0 = conformant; qty > 0 for conformant.
func orderAddBody(side, orderFlags uint8, qty uint64) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U32(1)             // InstrumentID (body off 0)
		b.U16(1)             // SourceID (body off 4)
		b.U8(side)           // Side (body off 6)
		b.U8(orderFlags)     // OrderFlags (body off 7)
		b.U32(1)             // PerInstrumentSeq (body off 8)
		b.U64(42)            // OrderID (body off 12)
		b.U64(1_000_000_000) // EnterTimestamp (body off 20)
		b.I64(100)           // Price (body off 28)
		b.U64(qty)           // Quantity (body off 36)
		b.Pad(4)             // Reserved (body off 44) → total body 48 bytes → msg 52
	}
}

// orderExecuteBody builds a conformant-by-default OrderExecute body.
func orderExecuteBody(aggressorSide, execFlags uint8) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U32(1)             // InstrumentID (body off 0)
		b.U16(1)             // SourceID (body off 4)
		b.U8(aggressorSide)  // AggressorSide (body off 6)
		b.U8(execFlags)      // ExecFlags (body off 7)
		b.U32(1)             // PerInstrumentSeq (body off 8)
		b.U64(42)            // OrderID (body off 12)
		b.U64(0)             // TradeID (body off 20)
		b.U64(1_000_000_000) // Timestamp (body off 28)
		b.I64(100)           // ExecPrice (body off 36)
		b.U64(10)            // ExecQuantity (body off 44)
		// total body 52 bytes → msg 56
	}
}

// orderReduceBody builds an OrderReduce body. reduceFlags 0 or 1 and reserved 0
// are conformant, and newQty > 0 is conformant.
func orderReduceBody(reduceFlags, reserved uint8, newQty uint64) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U32(1)             // InstrumentID (body off 0)
		b.U16(1)             // SourceID (body off 4)
		b.U8(reduceFlags)    // ReduceFlags (body off 6)
		b.U8(reserved)       // Reserved (body off 7)
		b.U32(1)             // PerInstrumentSeq (body off 8)
		b.U64(42)            // OrderID (body off 12)
		b.U64(1_000_000_000) // Timestamp (body off 20)
		b.U64(newQty)        // NewQuantity (body off 28)
		// total body 36 bytes → msg 40
	}
}

// instrResetBody builds an InstrumentReset body.
// newAnchorSeq should equal the frame's seq for a conformant message.
func instrResetBody(newAnchorSeq uint64) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U32(1)             // InstrumentID (body off 0)
		b.U8(0)              // Reason (body off 4)
		b.Pad(3)             // Reserved (body off 5)
		b.U64(newAnchorSeq)  // NewAnchorSeq (body off 8)
		b.U64(1_000_000_000) // Timestamp (body off 16)
		// total body 24 bytes → msg 28
	}
}

// snapshotOrderBody builds a conformant-by-default SnapshotOrder body.
func snapshotOrderBody(side, orderFlags uint8, qty uint64) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U32(1)             // SnapshotID (body off 0)
		b.U64(42)            // OrderID (body off 4)
		b.U8(side)           // Side (body off 12)
		b.U8(orderFlags)     // OrderFlags (body off 13)
		b.Pad(2)             // Reserved (body off 14)
		b.U64(1_000_000_000) // EnterTimestamp (body off 16)
		b.I64(100)           // Price (body off 24)
		b.U64(qty)           // Quantity (body off 32)
		// total body 40 bytes → msg 44
	}
}

// heartbeatBody builds a Heartbeat body.
func heartbeatBody(channelID uint8) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U8(channelID)      // ChannelID (body off 0)
		b.Pad(3)             // Reserved (body off 1)
		b.U64(1_000_000_000) // Timestamp (body off 4)
		// total body 12 bytes → msg 16
	}
}

// quoteBody builds a conformant TOB Quote body.
// updateFlags: bit0=bidUpd, bit1=askUpd, bit2=bidGone, bit3=askGone
// bidGone/askGone flags => use 0 price and 0 qty for those sides.
func quoteBody(sourceID uint16, updateFlags uint8, bidPrice, askPrice int64, bidQty, askQty uint64, bidSrc, askSrc uint16) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U32(1)             // InstrumentID (body off 0)
		b.U16(sourceID)      // SourceID (body off 4)
		b.U8(updateFlags)    // UpdateFlags (body off 6)
		b.U8(0)              // Reserved (body off 7)
		b.U64(1_000_000_000) // SourceTimestamp (body off 8)
		b.I64(bidPrice)      // BidPrice (body off 16)
		b.U64(bidQty)        // BidQty (body off 24)
		b.I64(askPrice)      // AskPrice (body off 32)
		b.U64(askQty)        // AskQty (body off 40)
		b.U16(bidSrc)        // BidSourceCount (body off 48)
		b.U16(askSrc)        // AskSourceCount (body off 50)
		b.Pad(4)             // Reserved (body off 52) → total body 56 → msg 60
	}
}

// tradeBody builds a conformant Trade body.
func tradeBody(aggressorSide uint8, price int64, qty uint64) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U32(1)             // InstrumentID
		b.U16(1)             // SourceID
		b.U8(aggressorSide)  // AggressorSide
		b.U8(0)              // TradeFlags
		b.U64(1_000_000_000) // SourceTimestamp
		b.I64(price)         // TradePrice
		b.U64(qty)           // TradeQuantity
		b.U64(0)             // TradeID
		b.U64(0)             // CumulativeVolume
		// total body 48 bytes → msg 52
	}
}

// midpointBody builds a conformant Midpoint body.
func midpointBody(method, qualityFlags uint8, bookTS, computeTS uint64, midPrice int64) func(*wb.Body) {
	return func(b *wb.Body) {
		b.U32(1)           // InstrumentID
		b.U16(1)           // SourceID
		b.U8(method)       // Method
		b.U8(qualityFlags) // QualityFlags
		b.U64(bookTS)      // BookTimestamp
		b.U64(computeTS)   // ComputeTimestamp
		b.I64(midPrice)    // MidPrice
		b.Pad(4)           // Reserved → total body 36 → msg 40
	}
}

// declareOrderReduce returns a goodCfg that sets --expect-order-reduce to v.
func declareOrderReduce(v string) func(*Config) {
	return func(c *Config) {
		if err := c.ExpectOrderReduce.Set(v); err != nil {
			panic(err)
		}
	}
}

// portPtr returns a pointer to p, for the goodPort field of tier1Cases.
func portPtr(p core.Port) *core.Port { return &p }

// tier1Cases is separated out so TestEveryTier1RuleHasCase can reference it.
func tier1Cases() []struct {
	rule  string
	feed  core.Feed
	magic uint16
	port  core.Port
	bad   []byte
	good  []byte
	// goodPort is the port of good, when it is not port.
	goodPort *core.Port
	// goodCfg changes the Config of the good run.
	goodCfg func(*Config)
} {
	// Conformant frame seq for InstrumentReset tests.
	const frameSeq = uint64(10)

	return []struct {
		rule  string
		feed  core.Feed
		magic uint16
		port  core.Port
		bad   []byte
		good  []byte
		// goodPort is the port of good, when it is not port.
		goodPort *core.Port
		// goodCfg changes the Config of the good run.
		goodCfg func(*Config)
	}{
		// ---- Decoder-envelope rules: verify they propagate through Process/Emit ----
		{
			rule:  "FRAME.MAGIC_MISMATCH",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// Send an MBO magic but tell the decoder to expect TOB.
			bad:  wb.Frame(wire.MagicMBO).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		{
			// TOB is at spec 3.x, so Schema Version 3 is conformant and the
			// stale 2 an un-migrated publisher would emit is a violation.
			rule:  "FRAME.SCHEMA_VERSION",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			bad:   wb.Frame(wire.MagicTOB).Schema(2).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
			good:  wb.Frame(wire.MagicTOB).Schema(3).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		{
			// Midpoint stayed at spec 1.x when its siblings went to 3.x, so the
			// expectation is per-feed. This case fails if the check is ever
			// re-hardcoded to a single global value.
			rule:  "FRAME.SCHEMA_VERSION",
			feed:  core.FeedMidpoint,
			magic: wire.MagicMid,
			port:  core.PortMktData,
			bad:   wb.Frame(wire.MagicMid).Schema(2).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
			good:  wb.Frame(wire.MagicMid).Schema(1).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		{
			// Schema 1 is decodable and behind: the feed's spec line is at 3, so a
			// publisher still emitting 1 is readable and stale. This is the signal
			// that replaces what rejecting the older MAJOR used to give for free.
			rule:  "FRAME.SCHEMA_VERSION_SUPERSEDED",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			bad:   wb.Frame(wire.MagicTOB).Schema(1).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
			good:  wb.Frame(wire.MagicTOB).Schema(3).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		{
			rule:  "FRAME.MSG_COUNT_RANGE",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			bad:   wb.Frame(wire.MagicTOB).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).ForgeCount(0).Bytes(),
			good:  wb.Frame(wire.MagicTOB).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		{
			rule:  "FRAME.LENGTH_CONSISTENCY",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// Forge the FrameLength to be too large.
			bad:  wb.Frame(wire.MagicTOB).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).ForgeLength(9999).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		// ---- MSG rules ----
		{
			rule:  "MSG.LENGTH_PER_TYPE",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// Declare wrong length for OrderAdd (should be 52, use 40).
			bad:  wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderAdd, 40, orderAddBody(0, 0, 10)).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderAdd, 52, orderAddBody(0, 0, 10)).Bytes(),
		},
		{
			rule:  "MSG.LENGTH_PER_TYPE",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// OrderReduce is 40 bytes. The bad message is 44 bytes, all of them
			// present, so only the per-type check can report it.
			bad: wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 44, func(b *wb.Body) {
				orderReduceBody(0, 0, 5)(b)
				b.Pad(4)
			}).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 5)).Bytes(),
		},
		{
			rule:  "MSG.WRONG_PORT_PLACEMENT",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortSnapshot,
			// OrderReduce is a mktdata message: the same message on the mktdata
			// port is good.
			bad:      wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 5)).Bytes(),
			good:     wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 5)).Bytes(),
			goodPort: portPtr(core.PortMktData),
		},
		{
			rule:  "MSG.UNKNOWN_TYPE_SKIPPED",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// No 1.x market-by-order release defines OrderReduce: 3.6.0 added it.
			bad:  wb.Frame(wire.MagicMBO).Schema(1).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 5)).Bytes(),
			good: wb.Frame(wire.MagicMBO).Schema(3).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 5)).Bytes(),
		},
		{
			rule:  "MSG.ORDER_REDUCE_DECLARED",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// The bad run has no --expect-order-reduce, so no (channel, Source ID)
			// is declared. The good run declares channel 0, Source ID 1.
			bad:     wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 5)).Bytes(),
			good:    wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 5)).Bytes(),
			goodCfg: declareOrderReduce("0:1"),
		},
		{
			rule:  "MSG.ORDER_REDUCE_DECLARED",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// A message of the wrong length still holds its Source ID.
			bad: wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 44, func(b *wb.Body) {
				orderReduceBody(0, 0, 5)(b)
				b.Pad(4)
			}).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 44, func(b *wb.Body) {
				orderReduceBody(0, 0, 5)(b)
				b.Pad(4)
			}).Bytes(),
			goodCfg: declareOrderReduce("0:1"),
		},
		{
			rule:  "MSG.WRONG_PORT_PLACEMENT",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData, // fires checks on mktdata port
			// SnapshotBegin belongs on snapshot port, not mktdata.
			bad: wb.Frame(wire.MagicMBO).Msg(wire.TypeSnapshotBegin, 36, func(b *wb.Body) { b.Pad(32) }).Bytes(),
			// Heartbeat is valid on mktdata.
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		{
			rule:  "MSG.UNKNOWN_TYPE_SKIPPED",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// Type 0xFF is unknown in TOB.
			bad:  wb.Frame(wire.MagicTOB).Msg(0xFF, 8, func(b *wb.Body) { b.Pad(4) }).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		{
			rule:  "MSG.RESERVED_TYPE_0X03_0X05",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// Type 0x03 is reserved in MBO.
			bad:  wb.Frame(wire.MagicMBO).Msg(0x03, 8, func(b *wb.Body) { b.Pad(4) }).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		{
			rule:  "MSG.RESERVED_TYPE_0X03_0X05",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// Type 0x05 is also reserved in MBO (the reserved check must cover both,
			// and must take precedence over MSG.UNKNOWN_TYPE_SKIPPED).
			bad:  wb.Frame(wire.MagicMBO).Msg(0x05, 8, func(b *wb.Body) { b.Pad(4) }).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
		},
		{
			rule:  "MSG.WRONG_PORT_PLACEMENT",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortSnapshot, // run checks on the snapshot port
			// Heartbeat belongs on mktdata, not snapshot → wrong-port on a 2nd port.
			bad: wb.Frame(wire.MagicMBO).Msg(wire.TypeHeartbeat, 16, heartbeatBody(0)).Bytes(),
			// SnapshotBegin is valid on the snapshot port.
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeSnapshotBegin, 36, func(b *wb.Body) { b.Pad(32) }).Bytes(),
		},
		// ---- Reserved bits ----
		{
			rule:  "RESERVED.FIELD_BITS_ZERO",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// OrderAdd with bits 5-7 of order_flags set (0xE0).
			bad:  wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderAdd, 52, orderAddBody(0, 0xE0, 10)).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderAdd, 52, orderAddBody(0, 0, 10)).Bytes(),
		},
		{
			rule:  "RESERVED.FIELD_BITS_ZERO",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// OrderReduce with Reduce Flags bit 1 set. Bit 0 (position-lost) is defined.
			bad:  wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0x02, 0, 5)).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0x01, 0, 5)).Bytes(),
		},
		{
			rule:  "RESERVED.FIELD_BITS_ZERO",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// OrderReduce with a non-zero Reserved byte.
			bad:  wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0x80, 5)).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 5)).Bytes(),
		},
		// ---- Heartbeat ----
		{
			rule:  "HEARTBEAT.CHANNEL_ID_MATCH",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// Frame channel=0, heartbeat channel=5 → mismatch.
			bad:  wb.Frame(wire.MagicMBO).Channel(0).Msg(wire.TypeHeartbeat, 16, heartbeatBody(5)).Bytes(),
			good: wb.Frame(wire.MagicMBO).Channel(3).Msg(wire.TypeHeartbeat, 16, heartbeatBody(3)).Bytes(),
		},
		// ---- Field enums (MBO) ----
		{
			rule:  "FIELD.SIDE_ENUM",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			bad:   wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderAdd, 52, orderAddBody(2 /*bad side*/, 0, 10)).Bytes(),
			good:  wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderAdd, 52, orderAddBody(0, 0, 10)).Bytes(),
		},
		{
			rule:  "FIELD.AGGRESSOR_SIDE_ENUM",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			bad:   wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderExecute, 56, orderExecuteBody(5 /*bad agg side*/, 0)).Bytes(),
			good:  wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderExecute, 56, orderExecuteBody(1, 0)).Bytes(),
		},
		{
			rule:  "FIELD.QTY_POSITIVE",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			bad:   wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderAdd, 52, orderAddBody(0, 0, 0 /*qty=0*/)).Bytes(),
			good:  wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderAdd, 52, orderAddBody(0, 0, 10)).Bytes(),
		},
		{
			rule:  "FIELD.QTY_POSITIVE",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// A decrease to zero is an OrderCancel, not an OrderReduce.
			bad:  wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 0 /*new qty=0*/)).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeOrderReduce, 40, orderReduceBody(0, 0, 5)).Bytes(),
		},
		// ---- InstrumentReset anchor ----
		{
			rule:  "RESET.ANCHOR_SEQ_IS_CURRENT_FRAME",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortMktData,
			// Frame seq=10, anchor=99 → violation.
			bad:  wb.Frame(wire.MagicMBO).Seq(frameSeq).Msg(wire.TypeInstrReset, 28, instrResetBody(99)).Bytes(),
			good: wb.Frame(wire.MagicMBO).Seq(frameSeq).Msg(wire.TypeInstrReset, 28, instrResetBody(frameSeq)).Bytes(),
		},
		// ---- Snapshot order ----
		{
			rule:  "SNAP.ORDER_STRUCT_VALID",
			feed:  core.FeedMBO,
			magic: wire.MagicMBO,
			port:  core.PortSnapshot,
			// Bad: side=2 (invalid), qty=0 handled separately; use side=2 here.
			bad:  wb.Frame(wire.MagicMBO).Msg(wire.TypeSnapshotOrder, 44, snapshotOrderBody(2 /*bad side*/, 0, 10)).Bytes(),
			good: wb.Frame(wire.MagicMBO).Msg(wire.TypeSnapshotOrder, 44, snapshotOrderBody(0, 0, 10)).Bytes(),
		},
		// ---- MBP: the snapshot flag is normative and port-scoped ----
		{
			rule:  "MSG.SNAPSHOT_FLAG_MATCHES_PORT",
			feed:  core.FeedMBP,
			magic: wire.MagicMBP,
			port:  core.PortRefData,
			// Bad: a refdata message built with the snapshot header — bit 0 set on
			// a port the spec requires it cleared on. This is exactly the shape a
			// publisher produces by reaching for the wrong MsgHeader constructor,
			// and it is invisible to a round-trip test.
			bad: wb.Frame(wire.MagicMBP).
				MsgFlags(wire.TypeManifest, 24, 0x0001, func(b *wb.Body) { b.Pad(20) }).Bytes(),
			good: wb.Frame(wire.MagicMBP).
				MsgFlags(wire.TypeManifest, 24, 0x0000, func(b *wb.Body) { b.Pad(20) }).Bytes(),
		},
		// ---- TOB Quote rules ----
		{
			rule:  "TOB.QUOTE.STRUCT_LEN_TYPE",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// Wrong length for Quote (should be 60).
			bad:  wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 40, func(b *wb.Body) { b.Pad(36) }).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x03, 100, 101, 10, 10, 1, 1)).Bytes(),
		},
		{
			rule:  "TOB.QUOTE.GONE_VS_ZERO_PRICE",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// bid_gone set (bit2) but bid_price != 0 → violation.
			// updateFlags=0x07 (bid_upd|ask_upd|bid_gone), but bid_price=100 (should be 0).
			bad:  wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x07, 100 /*bid non-zero*/, 101, 0, 10, 1, 1)).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x07, 0 /*bid=0 for gone*/, 101, 0, 10, 1, 1)).Bytes(),
		},
		{
			rule:  "TOB.QUOTE.CROSSED_LOCKED",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// bid >= ask (crossed): bid=200, ask=100.
			bad:  wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x03, 200, 100, 10, 10, 1, 1)).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x03, 100, 200, 10, 10, 1, 1)).Bytes(),
		},
		{
			rule:  "TOB.QUOTE.UPDATE_FLAGS_COHERENCE",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// update_flags=0 → no side marked updated or gone.
			bad:  wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x00, 100, 101, 10, 10, 1, 1)).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x03, 100, 101, 10, 10, 1, 1)).Bytes(),
		},
		{
			rule:  "TOB.QUOTE.SOURCE_ID_REGISTRY",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// source_id=0 is always invalid.
			bad:  wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(0 /*invalid*/, 0x03, 100, 101, 10, 10, 1, 1)).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x03, 100, 101, 10, 10, 1, 1)).Bytes(),
		},
		{
			rule:  "TOB.QUOTE.SOURCE_COUNT",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// bid source_count=0 on a live bid → info finding (Pass status).
			bad:  wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x03, 100, 101, 10, 10, 0 /*bidSrc=0*/, 1)).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeQuote, 60, quoteBody(1, 0x03, 100, 101, 10, 10, 1, 1)).Bytes(),
		},
		// ---- TOB Trade ----
		{
			rule:  "TOB.TRADE.FIELDS",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortMktData,
			// aggressor_side=5 → out of range.
			bad:  wb.Frame(wire.MagicTOB).Msg(wire.TypeTrade, 52, tradeBody(5 /*bad agg*/, 100, 10)).Bytes(),
			good: wb.Frame(wire.MagicTOB).Msg(wire.TypeTrade, 52, tradeBody(1, 100, 10)).Bytes(),
		},
		// ---- StrikeInterval (reference-data supplement) ----
		{
			rule:  "STRIKE.FOLLOWS_DEFINITION",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortRefData,
			// A StrikeInterval alone in its datagram: no definition before it.
			bad:  wb.Frame(wire.MagicTOB).Msg(wire.TypeStrikeInterval, 40, strikeBody(100, 0x03, 9279999, 0, 0)).Bytes(),
			good: strikePairTOB(100, 1, strikeBody(100, 0x03, 9279999, 0, 0)),
		},
		{
			rule:  "STRIKE.FIELDS",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortRefData,
			// Bit 1 (lower inclusive) without bit 0 (lower present).
			bad:  strikePairTOB(100, 1, strikeBody(100, 0x02, 0, 0, 0)),
			good: strikePairTOB(100, 1, strikeBody(100, 0x03, 9279999, 0, 0)),
		},
		{
			rule:  "STRIKE.INTERVAL_NOT_EMPTY",
			feed:  core.FeedTOB,
			magic: wire.MagicTOB,
			port:  core.PortRefData,
			// Both bounds present, lower above upper.
			bad:  strikePairTOB(100, 1, strikeBody(100, 0x0F, 9279999, 9270000, 0)),
			good: strikePairTOB(100, 1, strikeBody(100, 0x0F, 9270000, 9279999, 0)),
		},
		// ---- Midpoint rules ----
		{
			rule:  "MID.STRUCT_LEN_TYPE",
			feed:  core.FeedMidpoint,
			magic: wire.MagicMid,
			port:  core.PortMktData,
			// Wrong length for Midpoint (should be 40).
			bad:  wb.Frame(wire.MagicMid).Msg(wire.TypeMidpoint, 20, func(b *wb.Body) { b.Pad(16) }).Bytes(),
			good: wb.Frame(wire.MagicMid).Msg(wire.TypeMidpoint, 40, midpointBody(1, 0, 1000, 2000, 500)).Bytes(),
		},
		{
			rule:  "MID.METHOD_RANGE",
			feed:  core.FeedMidpoint,
			magic: wire.MagicMid,
			port:  core.PortMktData,
			// method=50 is out of defined range (5–254 are unknown non-custom).
			bad:  wb.Frame(wire.MagicMid).Msg(wire.TypeMidpoint, 40, midpointBody(50 /*unknown method*/, 0, 1000, 2000, 500)).Bytes(),
			good: wb.Frame(wire.MagicMid).Msg(wire.TypeMidpoint, 40, midpointBody(1, 0, 1000, 2000, 500)).Bytes(),
		},
		{
			rule:  "MID.QUALITY_FLAGS",
			feed:  core.FeedMidpoint,
			magic: wire.MagicMid,
			port:  core.PortMktData,
			// quality_flags bits 4-7 set (0xF0).
			bad:  wb.Frame(wire.MagicMid).Msg(wire.TypeMidpoint, 40, midpointBody(1, 0xF0 /*reserved bits set*/, 1000, 2000, 500)).Bytes(),
			good: wb.Frame(wire.MagicMid).Msg(wire.TypeMidpoint, 40, midpointBody(1, 0x03 /*only defined bits*/, 1000, 2000, 500)).Bytes(),
		},
		{
			rule:  "MID.TIMESTAMP_ORDERING",
			feed:  core.FeedMidpoint,
			magic: wire.MagicMid,
			port:  core.PortMktData,
			// compute_ts < book_ts → violation.
			bad:  wb.Frame(wire.MagicMid).Msg(wire.TypeMidpoint, 40, midpointBody(1, 0, 2000 /*book*/, 1000 /*compute < book*/, 500)).Bytes(),
			good: wb.Frame(wire.MagicMid).Msg(wire.TypeMidpoint, 40, midpointBody(1, 0, 1000, 2000, 500)).Bytes(),
		},
	}
}

// TestInstrumentDefinitionLengthIsFeedSpecific catches a shared length table
// that either leaves the non-midpoint v3 definition at 128 bytes or changes
// Midpoint's independent 64-byte layout with it.
func TestInstrumentDefinitionLengthIsFeedSpecific(t *testing.T) {
	if got := expectedMsgLen(core.FeedTOB, 3, wire.TypeInstrumentDef); got != 130 {
		t.Fatalf("TOB InstrumentDefinition length = %d, want 130", got)
	}
	if got := expectedMsgLen(core.FeedMidpoint, 1, wire.TypeInstrumentDef); got != 64 {
		t.Fatalf("Midpoint InstrumentDefinition length = %d, want 64", got)
	}
}

// TestTier1Rules is the main table-driven test: each case must fire on `bad`
// and remain silent on `good`.
func TestTier1Rules(t *testing.T) {
	for _, c := range tier1Cases() {
		t.Run(c.rule, func(t *testing.T) {
			if !fires(t, c.feed, c.magic, c.bad, c.port, c.rule) {
				t.Errorf("%s did not fire on violating frame", c.rule)
			}
			goodPort := c.port
			if c.goodPort != nil {
				goodPort = *c.goodPort
			}
			cfg := Config{Feed: c.feed, SourceRegistry: stubRegistry{}}
			if c.goodCfg != nil {
				c.goodCfg(&cfg)
			}
			if firesCfg(t, cfg, c.magic, c.good, goodPort, c.rule) {
				t.Errorf("%s fired on conformant frame", c.rule)
			}
		})
	}
}

// TestEveryTier1RuleHasCase asserts that every Tier-1 rule in the registry has
// at least one test case in the table above.
func TestEveryTier1RuleHasCase(t *testing.T) {
	covered := map[string]bool{}
	for _, c := range tier1Cases() {
		covered[c.rule] = true
	}
	for _, r := range core.Rules {
		if r.Tier == 1 && !covered[r.ID] {
			t.Errorf("Tier-1 rule %s has no test case", r.ID)
		}
	}
}

func TestExpectedMsgLenIsSchemaAware(t *testing.T) {
	// InstrumentDefinition is the only type whose length moves.
	if got := expectedMsgLen(core.FeedTOB, 3, wire.TypeInstrumentDef); got != 130 {
		t.Errorf("tob schema 3 instrdef = %d, want 130", got)
	}
	if got := expectedMsgLen(core.FeedTOB, 1, wire.TypeInstrumentDef); got != 80 {
		t.Errorf("tob schema 1 instrdef = %d, want 80", got)
	}
	if got := expectedMsgLen(core.FeedMidpoint, 1, wire.TypeInstrumentDef); got != 64 {
		t.Errorf("midpoint instrdef = %d, want 64", got)
	}
	// An unsupported pair returns 0, which the callers already treat as
	// "no canonical length known" and skip. It must not fall back to 130.
	if got := expectedMsgLen(core.FeedTOB, 2, wire.TypeInstrumentDef); got != 0 {
		t.Errorf("tob schema 2 instrdef = %d, want 0", got)
	}
	// Every other type is schema-invariant across 1 and 3. Sweep the full uint8
	// type space rather than hand-listing the types expectedMsgLen currently
	// knows about: a hand-picked array stops covering a type the day someone
	// adds a new arm to the switch, and it does so silently — the same
	// coverage-vs-silence failure this tool exists to catch in the feeds it
	// validates (see "Coverage vs. silence" in README.md). A type value with no
	// arm in expectedMsgLen returns 0 for both schemas and compares equal; that
	// is expected and asserts nothing about that type.
	//
	// Run per non-midpoint feed because expectedMsgLen's switch branches on
	// feed as well as type (e.g. TypeQuote, TypeLiquidation, TypeLevelUpdate).
	// Midpoint is excluded: it supports only schema 1, so "schema 1 vs schema
	// 3" isn't a meaningful comparison for it.
	for _, feed := range []core.Feed{core.FeedTOB, core.FeedMBO, core.FeedMBP} {
		for typ := 0; typ <= 0xFF; typ++ {
			if typ == wire.TypeInstrumentDef {
				continue // pinned separately above: 0x02 is expected to differ.
			}
			if typ == wire.TypeStrikeInterval || typ == wire.TypeOrderReduce {
				continue // pinned separately below: 0x09 and 0x15 do not exist at schema 1.
			}
			one := expectedMsgLen(feed, 1, uint8(typ))
			three := expectedMsgLen(feed, 3, uint8(typ))
			if one != three {
				t.Errorf("%s type 0x%02X: schema 1 = %d, schema 3 = %d; only InstrumentDefinition may differ", feed, typ, one, three)
			}
		}
	}
	// StrikeInterval does not move between schemas: it is absent at schema 1. No
	// 1.x release of a feed spec lists 0x09, so there it has no canonical length
	// and is skipped as an unknown type.
	for _, feed := range []core.Feed{core.FeedTOB, core.FeedMBP} {
		if got := expectedMsgLen(feed, 1, wire.TypeStrikeInterval); got != 0 {
			t.Errorf("%s schema 1 StrikeInterval = %d, want 0", feed, got)
		}
		if got := expectedMsgLen(feed, 3, wire.TypeStrikeInterval); got != 40 {
			t.Errorf("%s schema 3 StrikeInterval = %d, want 40", feed, got)
		}
	}
	// OrderReduce is market-by-order only, from 3.6.0. It is absent at schema 1,
	// and no other feed defines 0x15.
	if got := expectedMsgLen(core.FeedMBO, 1, wire.TypeOrderReduce); got != 0 {
		t.Errorf("mbo schema 1 OrderReduce = %d, want 0", got)
	}
	if got := expectedMsgLen(core.FeedMBO, 3, wire.TypeOrderReduce); got != 40 {
		t.Errorf("mbo schema 3 OrderReduce = %d, want 40", got)
	}
	for _, feed := range []core.Feed{core.FeedTOB, core.FeedMBP, core.FeedMidpoint} {
		if got := expectedMsgLen(feed, 3, wire.TypeOrderReduce); got != 0 {
			t.Errorf("%s schema 3 OrderReduce = %d, want 0", feed, got)
		}
	}
}
