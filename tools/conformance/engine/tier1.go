package engine

// tier1.go — Tier-1 structural conformance checks.
//
// checkTier1 is called from Engine.Process after the decoder's StructFindings
// have been mapped.  It does NOT re-check what the decoder already flagged
// (FRAME.MAGIC_MISMATCH, FRAME.SCHEMA_VERSION, FRAME.MSG_COUNT_RANGE,
// FRAME.LENGTH_CONSISTENCY); those are already emitted by Process.
//
// Checks are split into per-message loops over f.Messages, each accessing
// fields via the helpers in fields.go.

import (
	"fmt"

	"github.com/malbeclabs/edge-feed-spec/tools/conformance/core"
	"github.com/malbeclabs/edge-feed-spec/tools/conformance/wire"
)

// expectedMsgLen returns the canonical wire length (including the 4-byte header)
// for message types that have a fixed size at the given feed and schema version.
// Returns 0 for types not defined in a feed, and for a (feed, schema) pair this
// validator does not decode — the callers already skip a zero rather than
// asserting a length.
func expectedMsgLen(feed core.Feed, schema uint8, typ uint8) uint8 {
	switch typ {
	case wire.TypeHeartbeat:
		return 16
	case wire.TypeInstrumentDef:
		l, ok := instrDefLayoutFor(feed, schema)
		if !ok {
			return 0
		}
		return l.MsgLen
	case wire.TypeQuote: // 0x03: Quote (TOB) or Midpoint
		if feed == core.FeedTOB {
			return 60
		}
		if feed == core.FeedMidpoint {
			return 40
		}
		return 0 // MBO: 0x03 is reserved
	case wire.TypeTrade: // 0x04
		if feed == core.FeedMidpoint {
			return 0 // reserved in midpoint
		}
		return 52
	case wire.TypeEndOfSession:
		return 12
	case wire.TypeManifest:
		return 24
	case wire.TypeOrderAdd:
		return 52
	case wire.TypeOrderCancel:
		return 32
	case wire.TypeOrderExecute:
		return 56
	case wire.TypeBatchBoundary:
		return 16
	case wire.TypeInstrReset:
		return 28
	case wire.TypeOrderReduce: // 0x15
		if carriesOrderReduce(feed, schema) {
			return 40
		}
		return 0
	case wire.TypeSnapshotBegin:
		// **MBP is a prefix-superset**: bytes 0-35 are MBO's layout, with
		// `Depth Bound` appended at offset 36. Same Type ID, different length —
		// `InstrumentDefinition` is the precedent for that across siblings.
		if feed == core.FeedMBP {
			return 40
		}
		return 36
	case wire.TypeSnapshotOrder:
		return 44
	case wire.TypeSnapshotEnd:
		return 20
	case wire.TypeLiquidation: // 0x08
		if feed == core.FeedMidpoint {
			return 0 // reserved in midpoint
		}
		return 48
	case wire.TypeStrikeInterval: // 0x09
		if carriesStrikeInterval(feed, schema) {
			return 40
		}
		return 0
	case wire.TypeLevelUpdate: // 0x40
		if feed == core.FeedMBP {
			return 48
		}
		return 0
	case wire.TypeBookClear: // 0x41
		if feed == core.FeedMBP {
			return 36
		}
		return 0
	case wire.TypeSnapshotLevel: // 0x42
		if feed == core.FeedMBP {
			return 32
		}
		return 0
	}
	return 0
}

// carriesStrikeInterval reports whether the feed's spec lists StrikeInterval
// (0x09) in its message table at this schema version. The reference-data
// supplement defines the message; a feed adopts it by listing it. Elsewhere 0x09
// is an unknown type and MSG.UNKNOWN_TYPE_SKIPPED reports it.
//
// Keyed on the schema as well as the feed, because this tool decodes more than
// one MAJOR version per feed. top-of-book lists the type from 3.1.0 and
// market-by-price from 3.2.0. No 1.x release of either does, so a schema-1
// publisher that sends 0x09 sends a type its spec does not define.
func carriesStrikeInterval(feed core.Feed, schema uint8) bool {
	return (feed == core.FeedTOB || feed == core.FeedMBP) && schema == 3
}

// carriesOrderReduce reports whether the feed's spec defines OrderReduce (0x15)
// at this schema version. market-by-order added it in 3.6.0. No 1.x release
// defines it, so a schema-1 publisher that sends 0x15 sends an unknown type, and
// MSG.UNKNOWN_TYPE_SKIPPED reports it.
func carriesOrderReduce(feed core.Feed, schema uint8) bool {
	return feed == core.FeedMBO && schema == 3
}

// knownTypes returns the set of type IDs that are defined (non-reserved) in
// this feed's spec.
func knownTypes(feed core.Feed) map[uint8]bool {
	switch feed {
	case core.FeedTOB:
		return map[uint8]bool{
			wire.TypeHeartbeat:      true,
			wire.TypeInstrumentDef:  true,
			wire.TypeQuote:          true, // 0x03 = Quote
			wire.TypeTrade:          true,
			wire.TypeEndOfSession:   true,
			wire.TypeManifest:       true,
			wire.TypeStrikeInterval: true,
		}
	case core.FeedMidpoint:
		return map[uint8]bool{
			wire.TypeHeartbeat:     true,
			wire.TypeInstrumentDef: true,
			wire.TypeMidpoint:      true, // 0x03 = Midpoint
			wire.TypeEndOfSession:  true,
			wire.TypeManifest:      true,
		}
	case core.FeedMBO:
		return map[uint8]bool{
			wire.TypeHeartbeat:     true,
			wire.TypeInstrumentDef: true,
			// 0x03, 0x05 reserved
			wire.TypeTrade:         true,
			wire.TypeEndOfSession:  true,
			wire.TypeManifest:      true,
			wire.TypeOrderAdd:      true,
			wire.TypeOrderCancel:   true,
			wire.TypeOrderExecute:  true,
			wire.TypeBatchBoundary: true,
			wire.TypeInstrReset:    true,
			wire.TypeOrderReduce:   true,
			wire.TypeSnapshotBegin: true,
			wire.TypeSnapshotOrder: true,
			wire.TypeSnapshotEnd:   true,
		}
	case core.FeedMBP:
		return map[uint8]bool{
			wire.TypeHeartbeat:     true,
			wire.TypeInstrumentDef: true,
			// 0x03 and 0x05 are reserved here too.
			wire.TypeTrade:          true,
			wire.TypeEndOfSession:   true,
			wire.TypeManifest:       true,
			wire.TypeLiquidation:    true,
			wire.TypeStrikeInterval: true,
			wire.TypeBatchBoundary:  true,
			wire.TypeInstrReset:     true,
			wire.TypeSnapshotBegin:  true,
			wire.TypeSnapshotEnd:    true,
			wire.TypeLevelUpdate:    true,
			wire.TypeBookClear:      true,
			wire.TypeSnapshotLevel:  true,
		}
	}
	return nil
}

// portAllowed returns true if the message type is permitted on the given port
// for the given feed.
func portAllowed(feed core.Feed, typ uint8, port core.Port) bool {
	switch feed {
	case core.FeedTOB:
		// Two-port model: mktdata and refdata.
		switch port {
		case core.PortMktData:
			return typ == wire.TypeHeartbeat ||
				typ == wire.TypeQuote ||
				typ == wire.TypeTrade ||
				typ == wire.TypeEndOfSession
		case core.PortRefData:
			return typ == wire.TypeInstrumentDef ||
				typ == wire.TypeManifest ||
				typ == wire.TypeStrikeInterval
		}
	case core.FeedMidpoint:
		// Two-port model: mktdata and refdata.
		switch port {
		case core.PortMktData:
			return typ == wire.TypeHeartbeat ||
				typ == wire.TypeMidpoint ||
				typ == wire.TypeEndOfSession
		case core.PortRefData:
			return typ == wire.TypeInstrumentDef ||
				typ == wire.TypeManifest
		}
	case core.FeedMBO:
		// Three-port model: mktdata, refdata, snapshot.
		switch port {
		case core.PortMktData:
			return typ == wire.TypeHeartbeat ||
				typ == wire.TypeTrade ||
				typ == wire.TypeEndOfSession ||
				typ == wire.TypeOrderAdd ||
				typ == wire.TypeOrderCancel ||
				typ == wire.TypeOrderExecute ||
				typ == wire.TypeOrderReduce ||
				typ == wire.TypeBatchBoundary ||
				typ == wire.TypeInstrReset
		case core.PortRefData:
			return typ == wire.TypeInstrumentDef ||
				typ == wire.TypeManifest
		case core.PortSnapshot:
			return typ == wire.TypeSnapshotBegin ||
				typ == wire.TypeSnapshotOrder ||
				typ == wire.TypeSnapshotEnd
		}
	case core.FeedMBP:
		// Three-port model, per the spec's Message Types table.
		switch port {
		case core.PortMktData:
			return typ == wire.TypeHeartbeat ||
				typ == wire.TypeTrade ||
				typ == wire.TypeLiquidation ||
				typ == wire.TypeEndOfSession ||
				typ == wire.TypeLevelUpdate ||
				typ == wire.TypeBookClear ||
				typ == wire.TypeBatchBoundary ||
				typ == wire.TypeInstrReset
		case core.PortRefData:
			return typ == wire.TypeInstrumentDef ||
				typ == wire.TypeManifest ||
				typ == wire.TypeStrikeInterval
		case core.PortSnapshot:
			return typ == wire.TypeSnapshotBegin ||
				typ == wire.TypeSnapshotLevel ||
				typ == wire.TypeSnapshotEnd
		}
	}
	return false
}

// checkTier1 runs all Tier-1 structural checks that are NOT already handled by
// the decoder (StructFindings).  Called from Engine.Process.
func (e *Engine) checkTier1(f *wire.Frame, port core.Port) {
	known := knownTypes(e.cfg.Feed)
	ch := f.Header.ChannelID
	seq := f.Header.Sequence

	for i, m := range f.Messages {
		// MSG.RESERVED_TYPE_0X03_0X05 (MBO only): types 0x03 and 0x05 are explicitly
		// reserved in MBO. Check this BEFORE the generic unknown-type path, so a reserved
		// type is flagged as a reserved-type violation rather than swallowed as "unknown".
		if e.cfg.Feed == core.FeedMBO && (m.Type == 0x03 || m.Type == 0x05) {
			e.Emit("MSG.RESERVED_TYPE_0X03_0X05", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("reserved type 0x%02X in MBO frame", m.Type))
			continue
		}

		// MSG.UNKNOWN_TYPE_SKIPPED: type not in this feed's defined set (genuinely
		// unassigned/forward-compat). Skipped via Message Length, reported as info.
		if !known[m.Type] ||
			(m.Type == wire.TypeStrikeInterval && !carriesStrikeInterval(e.cfg.Feed, f.Header.SchemaVersion)) ||
			(m.Type == wire.TypeOrderReduce && !carriesOrderReduce(e.cfg.Feed, f.Header.SchemaVersion)) {
			e.Emit("MSG.UNKNOWN_TYPE_SKIPPED", core.Pass, port, seq, ch, 0,
				fmt.Sprintf("type 0x%02X skipped (unknown in feed %s)", m.Type, e.cfg.Feed))
			continue // skip further per-type checks on unknown messages
		}

		// MSG.LENGTH_PER_TYPE: message length must match the canonical fixed size.
		if exp := expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type); exp != 0 && m.Length != exp {
			e.Emit("MSG.LENGTH_PER_TYPE", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("type 0x%02X: length %d, expected %d", m.Type, m.Length, exp))
		}

		// MSG.WRONG_PORT_PLACEMENT: known type on the wrong port.
		if !portAllowed(e.cfg.Feed, m.Type, port) {
			e.Emit("MSG.WRONG_PORT_PLACEMENT", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("type 0x%02X not permitted on %s port", m.Type, port))
		}

		// MSG.SNAPSHOT_FLAG_MATCHES_PORT: bit 0 of the application-header Flags
		// distinguishes snapshot from incremental. The market-by-price spec is the
		// first in the family to give it a normative setting — "Set application
		// header Flags bit 0 on every message emitted on this port, and clear it on
		// every mktdata and refdata message" — precisely so it is verifiable from a
		// capture, and it tells subscribers to count a mismatch as a publisher
		// defect. Checked by port rather than by type, which is what catches a
		// refdata message built with the snapshot header constructor.
		if e.cfg.Feed == core.FeedMBP {
			isSnap := m.Flags&0x0001 != 0
			if want := port == core.PortSnapshot; isSnap != want {
				e.Emit("MSG.SNAPSHOT_FLAG_MATCHES_PORT", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("type 0x%02X on %s port: Flags bit 0 is %d, expected %d",
						m.Type, port, b2i(isSnap), b2i(want)))
			}
		}

		// Per-type field checks.
		e.checkTier1Message(f, m, port, ch, seq)

		// StrikeInterval reads the message before it, so it needs the index.
		if m.Type == wire.TypeStrikeInterval {
			e.checkTier1Strike(f, i, port, ch, seq)
		}
	}
}

// checkTier1Strike runs the StrikeInterval checks on f.Messages[i]. All of them
// are decidable from one intact datagram: the supplement puts the message and
// its InstrumentDefinition in the same datagram, so loss cannot separate them.
func (e *Engine) checkTier1Strike(f *wire.Frame, i int, port core.Port, ch uint8, seq uint64) {
	m := f.Messages[i]
	lengthOK := m.Length == expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type)
	var inst uint32
	if lengthOK {
		inst = strikeInstrumentID(m)
	}

	// STRIKE.FOLLOWS_DEFINITION: the message before it is the InstrumentDefinition
	// of the same instrument. The type of the previous message does not depend on
	// this message's length, so that half runs on a bad length too.
	switch {
	case i == 0:
		e.Emit("STRIKE.FOLLOWS_DEFINITION", core.Violation, port, seq, ch, inst,
			"StrikeInterval is the first message of the datagram: no InstrumentDefinition before it")
	case f.Messages[i-1].Type != wire.TypeInstrumentDef:
		e.Emit("STRIKE.FOLLOWS_DEFINITION", core.Violation, port, seq, ch, inst,
			fmt.Sprintf("StrikeInterval follows type 0x%02X, not an InstrumentDefinition", f.Messages[i-1].Type))
	case lengthOK:
		// A definition with no layout or a bad length already raised its own
		// finding; its Instrument ID cannot be read, so the IDs are not compared.
		if defID, _, _, _, ok := instrDefAllFields(e.cfg.Feed, f.Header.SchemaVersion, f.Messages[i-1]); ok && defID != inst {
			e.Emit("STRIKE.FOLLOWS_DEFINITION", core.Violation, port, seq, ch, inst,
				fmt.Sprintf("StrikeInterval instrument=%d follows the InstrumentDefinition of instrument=%d", inst, defID))
		}
	}

	if !lengthOK {
		return // MSG.LENGTH_PER_TYPE already fired; the body is not readable
	}

	var def *wire.Message
	if i > 0 && f.Messages[i-1].Type == wire.TypeInstrumentDef {
		def = &f.Messages[i-1]
	}
	for _, d := range strikeDefects(e.cfg.Feed, f.Header.SchemaVersion, m, def) {
		e.Emit(d.rule, core.Violation, port, seq, ch, inst, d.detail)
	}
}

// strikeDefect is one STRIKE.FIELDS or STRIKE.INTERVAL_NOT_EMPTY violation.
type strikeDefect struct{ rule, detail string }

// strikeDefects returns the STRIKE.FIELDS and STRIKE.INTERVAL_NOT_EMPTY
// violations of a StrikeInterval of canonical length. def is the
// InstrumentDefinition before it, or nil.
//
// Tier 1 reports them, and the continuity rules use the same function to refuse
// the message as state: a strike that a structural rule rejects is not a pending
// or a fixed strike, and two lists would drift apart.
func strikeDefects(feed core.Feed, schema uint8, m wire.Message, def *wire.Message) []strikeDefect {
	var out []strikeDefect
	fields := func(detail string) { out = append(out, strikeDefect{"STRIKE.FIELDS", detail}) }

	// Source ID equals the Source ID of the definition before it.
	if def != nil {
		if defSrc, ok := instrDefSourceID(feed, schema, *def); ok && defSrc != strikeSourceID(m) {
			fields(fmt.Sprintf("StrikeInterval source_id %d != InstrumentDefinition source_id %d", strikeSourceID(m), defSrc))
		}
	}

	flags := strikeBoundFlags(m)
	lower, upper := strikeLowerBound(m), strikeUpperBound(m)
	hasLower, hasUpper := flags&strikeLowerPresent != 0, flags&strikeUpperPresent != 0

	// The fields agree with Bound Flags.
	if flags&strikeReservedBits != 0 {
		fields(fmt.Sprintf("Bound Flags reserved bits 4-7 non-zero: 0x%02X", flags))
	}
	if !hasLower && flags&strikeLowerInclusive != 0 {
		fields(fmt.Sprintf("Bound Flags 0x%02X: lower bound inclusive but not present", flags))
	}
	if !hasUpper && flags&strikeUpperInclusive != 0 {
		fields(fmt.Sprintf("Bound Flags 0x%02X: upper bound inclusive but not present", flags))
	}
	if !hasLower && lower != 0 {
		fields(fmt.Sprintf("Lower Bound=%d but the lower bound is not present (must be 0)", lower))
	}
	if !hasUpper && upper != 0 {
		fields(fmt.Sprintf("Upper Bound=%d but the upper bound is not present (must be 0)", upper))
	}
	if ft := strikeFixingTime(m); strikePending(flags) && ft != 0 {
		fields(fmt.Sprintf("Fixing Time=%d on a pending strike (must be 0)", ft))
	}
	if r := strikeReserved(m); r != 0 {
		fields(fmt.Sprintf("reserved bytes 36-39 non-zero: 0x%08X", r))
	}

	// STRIKE.INTERVAL_NOT_EMPTY: with both bounds present, some value is inside.
	if hasLower && hasUpper {
		bothInclusive := flags&strikeLowerInclusive != 0 && flags&strikeUpperInclusive != 0
		switch {
		case lower > upper:
			out = append(out, strikeDefect{"STRIKE.INTERVAL_NOT_EMPTY",
				fmt.Sprintf("Lower Bound %d > Upper Bound %d", lower, upper)})
		case lower == upper && !bothInclusive:
			out = append(out, strikeDefect{"STRIKE.INTERVAL_NOT_EMPTY",
				fmt.Sprintf("Lower Bound = Upper Bound = %d with Bound Flags 0x%02X: an exclusive end makes the interval empty", lower, flags)})
		}
	}
	return out
}

// checkTier1Message runs per-type field-level Tier-1 checks.
//
// Body-reading checks are gated on the message being canonical length: when the
// length is wrong, MSG.LENGTH_PER_TYPE already fired in checkTier1, and the field
// accessors would read zero-padded/garbage bytes and emit cascaded false findings.
// The length-based STRUCT_LEN_TYPE rules (Quote/Midpoint) are the exception — they
// fire precisely on a wrong length — and are handled inside the TOB/Mid sub-checks.
func (e *Engine) checkTier1Message(f *wire.Frame, m wire.Message, port core.Port, ch uint8, seq uint64) {
	exp := expectedMsgLen(e.cfg.Feed, f.Header.SchemaVersion, m.Type)
	lengthOK := exp == 0 || m.Length == exp

	if lengthOK {
		switch m.Type {

		case wire.TypeHeartbeat:
			// HEARTBEAT.CHANNEL_ID_MATCH: heartbeat Channel ID must equal frame Channel ID.
			hbCh := heartbeatChannelID(m)
			if hbCh != f.Header.ChannelID {
				e.Emit("HEARTBEAT.CHANNEL_ID_MATCH", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("heartbeat channel_id %d != frame channel_id %d", hbCh, f.Header.ChannelID))
			}

		case wire.TypeOrderAdd:
			// FIELD.SIDE_ENUM: side must be 0 or 1.
			side := orderAddSide(m)
			if side > 1 {
				e.Emit("FIELD.SIDE_ENUM", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("OrderAdd side %d not in {0,1}", side))
			}
			// FIELD.QTY_POSITIVE: quantity must be > 0.
			qty := orderAddQuantity(m)
			if qty == 0 {
				e.Emit("FIELD.QTY_POSITIVE", core.Violation, port, seq, ch, 0, "OrderAdd quantity is 0")
			}
			// RESERVED.FIELD_BITS_ZERO: Order Flags bits 5–7 must be zero.
			flags := orderAddOrderFlags(m)
			if flags&0xE0 != 0 {
				e.Emit("RESERVED.FIELD_BITS_ZERO", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("OrderAdd order_flags reserved bits 5-7 non-zero: 0x%02X", flags))
			}

		case wire.TypeOrderExecute:
			// FIELD.AGGRESSOR_SIDE_ENUM: aggressor side must be 0, 1, or 2.
			agg := orderExecuteAggressorSide(m)
			if agg > 2 {
				e.Emit("FIELD.AGGRESSOR_SIDE_ENUM", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("OrderExecute aggressor_side %d not in {0,1,2}", agg))
			}
			// RESERVED.FIELD_BITS_ZERO: Exec Flags bits 2–7 must be zero.
			ef := orderExecuteExecFlags(m)
			if ef&0xFC != 0 {
				e.Emit("RESERVED.FIELD_BITS_ZERO", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("OrderExecute exec_flags reserved bits 2-7 non-zero: 0x%02X", ef))
			}

		case wire.TypeOrderReduce:
			// FIELD.QTY_POSITIVE: New Quantity must be > 0. A decrease to zero is
			// an OrderCancel.
			if orderReduceNewQuantity(m) == 0 {
				e.Emit("FIELD.QTY_POSITIVE", core.Violation, port, seq, ch, 0,
					"OrderReduce new_quantity is 0 (a decrease to zero is an OrderCancel)")
			}
			// RESERVED.FIELD_BITS_ZERO: Reduce Flags bits 1-7 and the Reserved byte
			// must be zero.
			if rf := orderReduceFlags(m); rf&^reducePositionLost != 0 {
				e.Emit("RESERVED.FIELD_BITS_ZERO", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("OrderReduce reduce_flags reserved bits 1-7 non-zero: 0x%02X", rf))
			}
			if r := orderReduceReserved(m); r != 0 {
				e.Emit("RESERVED.FIELD_BITS_ZERO", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("OrderReduce reserved byte non-zero: 0x%02X", r))
			}

		case wire.TypeTrade:
			// FIELD.AGGRESSOR_SIDE_ENUM also covers the MBO Trade message (the TOB feed's
			// Trade is validated separately by TOB.TRADE.FIELDS in checkTier1TOB).
			if e.cfg.Feed == core.FeedMBO {
				agg := tradeAggressorSide(m)
				if agg > 2 {
					e.Emit("FIELD.AGGRESSOR_SIDE_ENUM", core.Violation, port, seq, ch, 0,
						fmt.Sprintf("Trade aggressor_side %d not in {0,1,2}", agg))
				}
			}

		case wire.TypeInstrReset:
			// RESET.ANCHOR_SEQ_IS_CURRENT_FRAME: new_anchor_seq must equal the
			// mktdata frame's Sequence Number (the reset takes effect immediately).
			anchorSeq := instrResetNewAnchorSeq(m)
			if anchorSeq != seq {
				e.Emit("RESET.ANCHOR_SEQ_IS_CURRENT_FRAME", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("InstrumentReset new_anchor_seq %d != frame seq %d", anchorSeq, seq))
			}

		case wire.TypeSnapshotOrder:
			// SNAP.ORDER_STRUCT_VALID: Side in {0,1}, reserved bits zero, qty > 0.
			side := snapshotOrderSide(m)
			if side > 1 {
				e.Emit("SNAP.ORDER_STRUCT_VALID", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("SnapshotOrder side %d not in {0,1}", side))
			}
			flags := snapshotOrderFlags(m)
			if flags&0xE0 != 0 {
				e.Emit("SNAP.ORDER_STRUCT_VALID", core.Violation, port, seq, ch, 0,
					fmt.Sprintf("SnapshotOrder order_flags reserved bits 5-7 non-zero: 0x%02X", flags))
			}
			qty := snapshotOrderQuantity(m)
			if qty == 0 {
				e.Emit("SNAP.ORDER_STRUCT_VALID", core.Violation, port, seq, ch, 0, "SnapshotOrder quantity is 0")
			}
		}
	}

	// MSG.ORDER_REDUCE_DECLARED also runs on a bad length: it needs only the
	// Source ID, at body offset 4.
	if m.Type == wire.TypeOrderReduce && carriesOrderReduce(e.cfg.Feed, f.Header.SchemaVersion) {
		e.checkOrderReduceDeclared(m, port, ch, seq)
	}

	// TOB-specific checks (the STRUCT_LEN_TYPE rule fires even on a bad length).
	if e.cfg.Feed == core.FeedTOB {
		e.checkTier1TOB(m, port, ch, seq, lengthOK)
	}

	// Midpoint-specific checks (likewise).
	if e.cfg.Feed == core.FeedMidpoint {
		e.checkTier1Mid(m, port, ch, seq, lengthOK)
	}
}

// checkOrderReduceDeclared is MSG.ORDER_REDUCE_DECLARED for one OrderReduce.
// market-by-order/spec.md, 0x15 OrderReduce: a publisher MUST NOT send
// OrderReduce on a (channel, Source ID) that its feed documentation does not
// declare. The declaration is not on the wire, so the operator gives it with
// --expect-order-reduce. Each OrderReduce is one opportunity: pass when the flag
// names its (channel, Source ID), violation otherwise.
//
// A message of the wrong length is checked too, because the rule reads only the
// Source ID. A message too short to hold the Source ID is a violation when no
// item names its channel, and unverifiable with reason superseded otherwise:
// MSG.LENGTH_PER_TYPE reports the message.
//
// With the flag unset the rule still runs, and every OrderReduce is a
// violation. A publisher that sends OrderReduce must have made the declaration,
// and the operator who checks that publisher must give it to the tool. The
// detail says which flag value covers the message.
func (e *Engine) checkOrderReduceDeclared(m wire.Message, port core.Port, ch uint8, seq uint64) {
	const rule = "MSG.ORDER_REDUCE_DECLARED"
	var inst uint32
	if len(m.Body) >= 4 {
		inst = deltaInstrumentID(m)
	}
	if len(m.Body) < 6 {
		if !e.cfg.ExpectOrderReduce.CoversChannel(ch) {
			e.Emit(rule, core.Violation, port, seq, ch, inst,
				fmt.Sprintf("OrderReduce on channel %d, for which no --expect-order-reduce item declares a Source ID "+
					"(the message is too short to hold its own Source ID)", ch))
			return
		}
		e.unverified(rule, core.ReasonSuperseded, port, seq, ch, inst,
			fmt.Sprintf("OrderReduce on channel %d is too short to hold its Source ID (MSG.LENGTH_PER_TYPE reports it)", ch))
		return
	}
	src := orderReduceSourceID(m)
	if e.cfg.ExpectOrderReduce.Covers(ch, src) {
		e.passed(rule, port, seq, ch, inst,
			fmt.Sprintf("OrderReduce on channel %d, Source ID %d, which --expect-order-reduce declares", ch, src))
		return
	}
	e.Emit(rule, core.Violation, port, seq, ch, inst,
		fmt.Sprintf("OrderReduce on channel %d, Source ID %d, which no --expect-order-reduce item declares. "+
			"A publisher must not send OrderReduce on a (channel, Source ID) that its feed documentation does not declare. "+
			"If the documentation declares it, run with --expect-order-reduce=%d:%d", ch, src, ch, src))
}

// checkTier1TOB runs TOB-only Tier-1 checks (Quote and Trade). lengthOK is false
// when the message length is non-canonical; in that case the STRUCT_LEN_TYPE rule
// still fires but the body-reading semantic checks are skipped to avoid cascaded
// false findings from zero-padded reads.
func (e *Engine) checkTier1TOB(m wire.Message, port core.Port, ch uint8, seq uint64, lengthOK bool) {
	switch m.Type {
	case wire.TypeQuote: // 0x03 in TOB feed

		// TOB.QUOTE.STRUCT_LEN_TYPE: a Quote must be exactly 60 bytes.
		if m.Length != 60 {
			e.Emit("TOB.QUOTE.STRUCT_LEN_TYPE", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("Quote length %d != 60", m.Length))
		}
		if !lengthOK {
			return // body would be zero-padded — skip semantic field checks
		}

		upd := quoteUpdateFlags(m)
		bidGone := upd&0x04 != 0
		askGone := upd&0x08 != 0
		bidPrice := quoteBidPrice(m)
		askPrice := quoteAskPrice(m)

		// TOB.QUOTE.GONE_VS_ZERO_PRICE: the spec requires only gone => price 0
		// (bit 2 bid-gone => bid_price 0; bit 3 ask-gone => ask_price 0). The reverse
		// (price 0 => gone) is NOT mandated by the spec, so it is not checked here.
		if bidGone && bidPrice != 0 {
			e.Emit("TOB.QUOTE.GONE_VS_ZERO_PRICE", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("bid_gone set but bid_price=%d (must be 0)", bidPrice))
		}
		if askGone && askPrice != 0 {
			e.Emit("TOB.QUOTE.GONE_VS_ZERO_PRICE", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("ask_gone set but ask_price=%d (must be 0)", askPrice))
		}

		// TOB.QUOTE.CROSSED_LOCKED (info): a crossed/locked book (bid >= ask, both
		// sides present) is surfaced for visibility, but the spec does NOT declare it
		// illegal — this feed carries Bid/Ask Source Count, i.e. aggregated
		// multi-source BBOs, where transient crossed/locked is normal and conformant.
		// Hence info severity (see registry), not a violation that fails CI.
		if !bidGone && !askGone && bidPrice >= askPrice {
			e.Emit("TOB.QUOTE.CROSSED_LOCKED", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("bid_price %d >= ask_price %d (crossed/locked)", bidPrice, askPrice))
		}

		// TOB.QUOTE.UPDATE_FLAGS_COHERENCE: a quote should flag at least one side as
		// updated or gone (bits 0-3); all-zero update flags signal a quote that
		// claims nothing changed.
		//
		// The spec defines bits 0-3 independently. It does NOT couple "gone" to
		// "updated", and a gone side mandates only price=0 (GONE_VS_ZERO_PRICE
		// above), never qty=0. Those couplings are intentionally not asserted —
		// flagging them would false-positive on spec-conformant publishers.
		if upd&0x0F == 0 {
			e.Emit("TOB.QUOTE.UPDATE_FLAGS_COHERENCE", core.Violation, port, seq, ch, 0,
				"update_flags bits 0-3 all zero: no side updated or gone")
		}

		// TOB.QUOTE.SOURCE_ID_REGISTRY: source_id == 0 is always invalid (reserved
		// by spec).  Range check via SourceRegistry only when non-nil.
		srcID := quoteSourceID(m)
		if srcID == 0 {
			e.Emit("TOB.QUOTE.SOURCE_ID_REGISTRY", core.Violation, port, seq, ch, 0,
				"Quote source_id is 0 (reserved)")
		} else if e.cfg.SourceRegistry != nil && !e.cfg.SourceRegistry.Allowed(srcID) {
			e.Emit("TOB.QUOTE.SOURCE_ID_REGISTRY", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("Quote source_id %d not in registry", srcID))
		}

		// TOB.QUOTE.SOURCE_COUNT: bid/ask source counts are informational; a value of
		// 0 when the side is live (not gone) is noteworthy (info).
		bidCnt := quoteBidSourceCount(m)
		askCnt := quoteAskSourceCount(m)
		if !bidGone && bidPrice != 0 && bidCnt == 0 {
			e.Emit("TOB.QUOTE.SOURCE_COUNT", core.Pass, port, seq, ch, 0,
				"bid_source_count is 0 for a live bid (unavailable)")
		}
		if !askGone && askPrice != 0 && askCnt == 0 {
			e.Emit("TOB.QUOTE.SOURCE_COUNT", core.Pass, port, seq, ch, 0,
				"ask_source_count is 0 for a live ask (unavailable)")
		}

	case wire.TypeTrade: // 0x04
		if !lengthOK {
			return // length already flagged by MSG.LENGTH_PER_TYPE; skip body reads
		}
		// TOB.TRADE.FIELDS: Aggressor Side in {0,1,2}; Trade Flags use only bits 0-2
		// (block/sweep/cross) so bits 3-7 must be 0; Source ID must be non-zero and,
		// when a registry is configured, within it (0 is reserved for all price messages).
		agg := tradeAggressorSide(m)
		if agg > 2 {
			e.Emit("TOB.TRADE.FIELDS", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("Trade aggressor_side %d not in {0,1,2}", agg))
		}
		if tf := tradeFlags(m); tf&0xF8 != 0 {
			e.Emit("TOB.TRADE.FIELDS", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("Trade flags reserved bits 3-7 non-zero: 0x%02X", tf))
		}
		src := tradeSourceID(m)
		if src == 0 {
			e.Emit("TOB.TRADE.FIELDS", core.Violation, port, seq, ch, 0, "Trade source_id is 0 (reserved)")
		} else if e.cfg.SourceRegistry != nil && !e.cfg.SourceRegistry.Allowed(src) {
			e.Emit("TOB.TRADE.FIELDS", core.Violation, port, seq, ch, 0,
				fmt.Sprintf("Trade source_id %d not in registry", src))
		}
	}
}

// checkTier1Mid runs Midpoint-only Tier-1 checks. lengthOK is false on a
// non-canonical length; STRUCT_LEN_TYPE still fires but body reads are skipped.
func (e *Engine) checkTier1Mid(m wire.Message, port core.Port, ch uint8, seq uint64, lengthOK bool) {
	if m.Type != wire.TypeMidpoint { // 0x03 in Midpoint feed
		return
	}

	// MID.STRUCT_LEN_TYPE: canonical length is 40.
	if m.Length != 40 {
		e.Emit("MID.STRUCT_LEN_TYPE", core.Violation, port, seq, ch, 0,
			fmt.Sprintf("Midpoint length %d != 40", m.Length))
	}
	if !lengthOK {
		return // body would be zero-padded — skip semantic field checks
	}

	method := midpointMethod(m)
	// MID.METHOD_RANGE: defined values are 0–4 and 255; values 5–254 are
	// technically unknown but the spec says treat as Custom (255).  Emit info
	// for unknown non-zero, non-custom values.
	if method > 4 && method != 255 {
		e.Emit("MID.METHOD_RANGE", core.Pass, port, seq, ch, 0,
			fmt.Sprintf("Midpoint method %d outside defined range (treating as custom)", method))
	}

	// MID.QUALITY_FLAGS: bits 4–7 must be zero (reserved).
	qf := midpointQualityFlags(m)
	if qf&0xF0 != 0 {
		e.Emit("MID.QUALITY_FLAGS", core.Violation, port, seq, ch, 0,
			fmt.Sprintf("Midpoint quality_flags reserved bits 4-7 non-zero: 0x%02X", qf))
	}

	// MID.TIMESTAMP_ORDERING: compute_ts must be >= book_ts.
	bookTS := midpointBookTS(m)
	computeTS := midpointComputeTS(m)
	if computeTS < bookTS {
		e.Emit("MID.TIMESTAMP_ORDERING", core.Violation, port, seq, ch, 0,
			fmt.Sprintf("compute_ts %d < book_ts %d", computeTS, bookTS))
	}
}

// b2i renders a bool as the 0/1 the wire uses, for message text.
func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
