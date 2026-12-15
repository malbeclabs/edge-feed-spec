# DoubleZero Market-by-Order Feed

The DoubleZero Market-by-Order Feed is a wire format for market-by-order (MBO) book data delivered over the DoubleZero Edge service. It defines a fixed-size, multicast-native binary protocol for publishing individual resting orders and their lifecycle events as a continuous snapshot + delta stream, from any venue with an order book that exposes order-level state to the publisher.

This is a sibling protocol to the DoubleZero Top-of-Book & Trades Feed and the DoubleZero Midpoint Feed, not a layer on top. Where the top-of-book feed carries two-sided BBO data and trades and the midpoint feed carries a single derived price per instrument, this feed carries the full resting-order population of each instrument, plus a continuous in-band snapshot mechanism that lets subscribers bootstrap and recover from packet loss over multicast alone.

This document specifies version **3.8.0**: the frame header, application message header, the message types sufficient to operate a working publisher and subscriber, and the sequence-number-anchored snapshot/delta recovery model that is the core of the design.

---

## Design Principles

1. **Little-endian.** Native for x86-64 and ARM64.
2. **Fixed-size messages.** Every message type has a constant length. No variable-length fields, no repeating groups. Simple to parse in any language.
3. **Schema-versioned.** The frame header carries a version byte. New fields append to messages; old decoders ignore trailing bytes. Unknown message types are skipped using the Message Length field.
4. **Multicast-native.** UDP multicast delivery. One frame per UDP datagram. The protocol defines application messages only; transport, addressing, and group membership are out of scope.
5. **Instrument-ID based.** Numeric `u32` IDs on the market data path. Human-readable strings only in reference data.
6. **Source-attributed.** Every price-carrying message carries a `u16` Source ID. With a single publisher this is redundant; with many it is essential. `Source ID` distinguishes matching engines, not channel instances; redundant instances of one channel emit the same values and are told apart by transport ([Redundant Channel Instances](#redundant-channel-instances)).
7. **Domain-agnostic.** Anything with a two-sided book of resting limit orders — crypto spot, equities, futures, FX, prediction markets — is a valid instrument.
8. **In-band recovery only.** Subscribers bootstrap and recover from packet loss via a continuous publisher-driven snapshot stream. No TCP replay, no out-of-band snapshot service, no subscriber-initiated requests.
9. **Recovery blast radius minimised.** A single lost multicast packet invalidates only the specific instruments whose deltas were in the lost frame, not the whole channel. A per-instrument sequence number carried on every delta message lets subscribers localise the loss.

---

## Data Types

| Type | Size | Description |
|------|------|-------------|
| `u8` | 1 | Unsigned 8-bit integer |
| `u16` | 2 | Unsigned 16-bit integer, little-endian |
| `u32` | 4 | Unsigned 32-bit integer, little-endian |
| `u64` | 8 | Unsigned 64-bit integer, little-endian |
| `i64` | 8 | Signed 64-bit integer, little-endian |
| `i8` | 1 | Signed 8-bit integer |
| `char[N]` | N | Fixed-length UTF-8 text, left-justified, null-padded on right. See [Text fields](#text-fields). |
| `ts_ns` | 8 | Nanoseconds since Unix epoch (`u64`) |
| `price` | 8 | Signed 64-bit integer with per-instrument implied exponent (`i64`) |
| `qty` | 8 | Unsigned 64-bit integer with per-instrument implied exponent (`u64`) |

### Text fields

A `char[N]` field holds UTF-8 text. ASCII is a subset of UTF-8, so an ASCII value is also a valid value. The publisher writes the text from the first byte of the field and sets each remaining byte to `0x00`.

- The publisher MUST write valid UTF-8.
- The publisher MUST NOT write a `0x00` byte inside the text. The first `0x00` byte ends the text.
- If the text is longer than `N` bytes, the publisher MUST truncate it at a code point boundary: the first byte it drops MUST NOT be in the range `0x80` to `0xBF`.
- The publisher SHOULD write the text in Unicode Normalization Form C (NFC), the composed form, so that one name has one byte sequence and a cut does not separate a letter from its accent.
- A decoder MUST NOT assume that one byte is one character. A decoder MUST NOT reject a field because it contains bytes above `0x7F`.
- A decoder MUST NOT discard a message because a `char[N]` field holds invalid UTF-8. A decoder MAY replace each invalid sequence with U+FFFD.

---

## Transport Framing

One UDP datagram = one frame. Frames do not span packet boundaries. Multiple application messages may be packed into a single frame. The maximum frame size is **1,232 bytes** to leave room for GRE encapsulation headers used by the DoubleZero network's last-mile delivery.

### Three-Port Channel Model

Each channel is delivered to **one multicast group on three destination ports**, extending the two-port model of the [Reference Data Distribution supplement](../reference-data/spec.md) with a dedicated snapshot stream:

| Port | Carries |
|------|---------|
| mktdata | `OrderAdd`, `OrderCancel`, `OrderExecute`, `OrderReduce`, `Trade`, `BatchBoundary`, `InstrumentReset`, `Heartbeat`, `EndOfSession` |
| refdata | `InstrumentDefinition`, `ManifestSummary` |
| snapshot | `SnapshotBegin`, `SnapshotOrder`, `SnapshotEnd` |

The frame header and application message header are identical on all three ports. A single decoder implementation handles all three. Concrete port assignments are out of scope for this spec; each deployment publishes its port mapping out of band.

A subscriber bootstrapping from a cold start MUST bind all three ports. A subscriber with an out-of-band snapshot mechanism (e.g., proprietary replay or a historical database) MAY bind only `mktdata` + `refdata` and skip `snapshot`; in that case it forfeits the in-band recovery mechanism.

The snapshot stream has a fundamentally different traffic shape from the delta stream — continuous and steady versus bursty and event-driven — and separating them lets subscribers opt out, lets operators rate-limit the two streams independently at the network layer, and keeps per-port sequence-number diagnostics clean.

### Frame Header (24 bytes)

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|     Magic (0x4444)            |  Schema Ver   |  Channel ID   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                      Sequence Number (u64)                    |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|        Send Timestamp (ts_ns, u64)                            |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|    Msg Count  | Reset Count   |        Frame Length (u16)     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0 | Magic | `u16` | `0x4444`. Frame delimiter. Distinct from the top-of-book feed's `0x445A` and the midpoint feed's `0x4D44` to prevent cross-protocol misrouting. |
| 2 | Schema Version | `u8` | Wire format generation, equal to this spec's MAJOR version. `3` for all `3.x.y` releases. A subscriber MUST discard frames whose version it does not implement. |
| 3 | Channel ID | `u8` | Logical channel for instrument sharding. |
| 4 | Sequence Number | `u64` | Monotonically increasing **per channel instance** — per source IP address, per channel, per destination port — starting from 0. Resets to 0 when `Reset Count` changes. Used for per-port gap detection. The `mktdata`, `refdata`, and `snapshot` ports each have an independent `Sequence Number` series; see [Sequence Numbers and Recovery](#sequence-numbers-and-recovery) for how the series relate, and [Redundant Channel Instances](#redundant-channel-instances) where more than one instance serves a channel. |
| 12 | Send Timestamp | `ts_ns` | When the publisher sent this frame. |
| 20 | Message Count | `u8` | Number of application messages in this frame (1–255). |
| 21 | Reset Count | `u8` | Incremented each time the publisher resets the channel. Subscribers detect a reset by comparing against their last-seen value **for that channel instance**, testing for inequality — any change, including the `255`→`0` wrap, is a reset; never compare for ordering. The `Reset Count` is shared across all three ports of the channel, and is scoped to the emitting instance — see [Redundant Channel Instances](#redundant-channel-instances). |
| 22 | Frame Length | `u16` | Total frame length in bytes, including this header. |

---

## Application Message Header (4 bytes)

Every application message begins with:

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0 | Message Type | `u8` | See Message Types table. |
| 1 | Message Length | `u8` | Total message length including this header. Max 255. |
| 2 | Flags | `u16` | Bit 0: snapshot (1) vs. incremental (0). Bits 1–15: reserved. |

---

## Identity Model

### Instrument IDs

The unique key for an instrument in this feed is the tuple **`(channel_id, instrument_id)`**. `instrument_id` is a `u32` scoped to its channel; it need not be globally unique across channels. Subscribers consuming multiple channels MUST key their internal instrument map by the tuple. Where several instances serve one channel redundantly, the full key is `(source IP address, channel_id, instrument_id)` — see [Redundant Channel Instances](#redundant-channel-instances).

Operators running multiple publishers that share a single `source_id` (as defined in the [Source ID Registry](../sources/spec.md)) MAY assign globally unique `instrument_id`s as an operational convenience, in which case the `channel_id` component of the key becomes informational only. The spec does not require this.

### Redundant Channel Instances

An operator MAY run more than one publisher emitting the **same** channel — same `Channel ID`, same instrument set — for redundancy, or to observe one matching engine over two paths. The protocol permits this and does not require it. This is distinct from [Channel Sharding](#channel-sharding) below, where each publisher owns a *different* channel.

Each such path is a **channel instance** as [GLOSSARY.md](../GLOSSARY.md) defines it, keyed `(source IP address, Channel ID, destination port)`. Every sequencing and snapshot identifier this specification calls "per channel" is process-local, so where instances are redundant each is minted **per instance**:

| Identifier | Minted per |
|---|---|
| `Sequence Number` (datagram header) | source IP address, channel, destination port |
| `Reset Count` (datagram header) | source IP address, channel |
| `Per-Instrument Seq` | source IP address, channel, instrument |
| `Snapshot ID` | source IP address, channel, instrument |
| `Manifest Seq` | source IP address, channel |
| `Anchor Seq` | source IP address, channel (it is a `mktdata` `Sequence Number`) |

Only `Sequence Number` keys on the full tuple, because only it is per port role. `Reset Count`, `Manifest Seq`, and the `channel_state` they govern span the three port roles one publisher serves the channel on — one source IP address, three destination ports — consistent with `Reset Count` being shared across all three ports of the channel.

**A subscriber consuming more than one instance of a channel MUST key all channel and instrument state by `(source IP address, Channel ID, …)`, not by `Channel ID` alone.** Otherwise two independent sequence spaces interleave into one state machine, two instances mint the same `(channel_id, instrument_id, snapshot_id)` for unrelated snapshots, and — the case that bites first — one publisher restarting bumps only *its* `Reset Count`, which a `Channel ID`-keyed subscriber reads as a channel reset and answers by discarding every instance's state, healthy ones included.

**Beyond that tuple, telling instances apart is a deployment concern, out of scope here**, exactly as concrete port assignments are ([Three-Port Channel Model](#three-port-channel-model)); a deployment running redundant instances MUST publish out of band how a subscriber distinguishes them. `Source ID` cannot serve: it names the matching engine, so redundant instances of one channel emit the same values (Design Principle 6, [Source ID Registry](../sources/spec.md)), and the snapshot path carries none at all. The [Order Intent feed](../order-intent/spec.md) already works this way, and is the precedent for both halves of this rule: its `Sequence Number` is defined *"per publisher host, per channel, per port"* with subscribers required to *"track them keyed by transport origin"*, and its `Reset Count` change re-latches only *"that `(host, channel)`'s"* state.

**Merging instances is consumer policy this specification does not constrain.** A subscriber MAY hold each instance's book independently, or select one as authoritative and suppress the others, or race them. What it MUST NOT do is apply two instances' deltas to one book: their `Per-Instrument Seq` series are unrelated, so interleaving them corrupts the book while every per-instance sequence check still passes.

### Channel Sharding

Sharding the published instrument set across multiple publishers — each on its own channel — is supported natively via `Channel ID` in the frame header. Each channel is an independent state machine with its own `Reset Count`, `Sequence Number` series per port, `Manifest Seq`, and snapshot cycle. Grouping criteria (by asset class, by liquidity tier, by venue) and discovery mechanisms are deployment-level concerns and out of scope for this spec.

---

## Message Types

| Type ID | Name | Size | Port | Description |
|---------|------|------|------|-------------|
| `0x01` | Heartbeat | 16 | mktdata | Channel liveness signal. Inherited; identical to siblings. |
| `0x02` | InstrumentDefinition | 130 | refdata | Reference data for an instrument. Inherited from the top-of-book feed. |
| `0x03` | *(reserved)* | — | — | Quote in the top-of-book feed, Midpoint in the midpoint feed. Intentionally unused here to prevent accidental cross-decoding if a frame is misrouted. |
| `0x04` | Trade | 52 | mktdata | Venue-level trade summary. **Identical byte-for-byte to the top-of-book feed's Trade**, carried here as a convenience for consumers who want a trade-tape view without re-aggregating from `OrderExecute`. |
| `0x05` | *(reserved)* | — | — | |
| `0x06` | EndOfSession | 12 | mktdata | Inherited. No more data for this session. |
| `0x07` | ManifestSummary | 24 | refdata | Published instrument set summary. Inherited; see the [Reference Data Distribution supplement](../reference-data/spec.md). |
| `0x08` | Liquidation | 48 | mktdata | Trade-companion annotation. **Identical byte-for-byte to the top-of-book feed's Liquidation.** Emitted in the same frame as its `Trade`. |
| `0x10` | OrderAdd | 52 | mktdata | A new resting order entered the book. |
| `0x11` | OrderCancel | 32 | mktdata | An order left the book without further execution. |
| `0x12` | OrderExecute | 56 | mktdata | A resting order was hit (partially or fully) by an aggressor. |
| `0x13` | BatchBoundary | 16 | mktdata | Optional atomic-batch delimiter. |
| `0x14` | InstrumentReset | 28 | mktdata | Per-instrument surgical resync signal. |
| `0x15` | OrderReduce | 40 | mktdata | The quantity of a resting order decreased with no trade. |
| `0x20` | SnapshotBegin | 36 | snapshot | Start of a per-instrument snapshot group. |
| `0x21` | SnapshotOrder | 44 | snapshot | One resting order in a snapshot. |
| `0x22` | SnapshotEnd | 20 | snapshot | End of a per-instrument snapshot group. |

A decoder encountering an unknown type MUST skip the message using its `Message Length` field and continue parsing the frame.

### Cross-Spec Type ID Policy

A message Type ID that appears in more than one feed in the DoubleZero Edge family MUST carry the same semantic meaning in each. The shared Type IDs at this writing are `0x01` (Heartbeat), `0x02` (InstrumentDefinition), `0x04` (Trade), `0x06` (EndOfSession), `0x07` (ManifestSummary), `0x08` (Liquidation), and `0x09` (StrikeInterval). This feed does not carry StrikeInterval: `0x09` is reserved here for that payload, which the [Reference Data Distribution supplement](../reference-data/spec.md) defines. Heartbeat, EndOfSession, and ManifestSummary are byte-for-byte identical across every feed in the family that carries them. Trade is byte-for-byte identical between the top-of-book feed and this feed (the midpoint feed leaves `0x04` reserved). Liquidation is byte-for-byte identical between the top-of-book feed and this feed. InstrumentDefinition shares the Type ID but each feed in the family defines its own layout — market-by-order, top-of-book, market-by-price, order-intent, perp-stats, and midpoint share the 130-byte layout. Feed-specific payloads live in `0x10` and above. A Type ID used by one feed in the family for a given payload MUST NOT be reassigned to a different payload in another feed in the family; where a feed in the family does not carry that payload, the slot is reserved.

---

## Message Definitions

### 0x01 Heartbeat (16 bytes)

Inherited from the top-of-book feed; reproduced here for convenience. Sent every N seconds on the `mktdata` port when there is no other traffic. Receivers use this for stale-connection detection.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0 | Header | 4B | Type=`0x01`, Length=16 |
| 4 | Channel ID | `u8` | Redundant with frame header; useful for standalone logging |
| 5 | Reserved | 3B | Padding |
| 8 | Timestamp | `ts_ns` | Current time |

The `snapshot` port's continuous round-robin stream and the `refdata` port's `ManifestSummary` cadence are their own liveness signals; `Heartbeat` is emitted on `mktdata` only.

### 0x02 InstrumentDefinition (130 bytes)

Inherited from the top-of-book feed verbatim. Reproduced in full below for standalone readability.

Maps a numeric Instrument ID to human-readable metadata. Carried on the `refdata` port and retransmitted continuously per the [Reference Data Distribution supplement](../reference-data/spec.md). Not on the market data path.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0 | Header | 4B | Type=`0x02`, Length=130 |
| 4 | Instrument ID | `u32` | Unique numeric ID for this instrument |
| 8 | Source ID | `u16` | Originating venue, as assigned by the [Source ID Registry](../sources/spec.md). |
| 10 | Symbol | `char[64]` | Human-readable label, left-justified and null-padded (e.g., `"BTC-USDT"`). Truncate only if the venue's symbol exceeds 64 bytes. |
| 74 | Leg1 | `char[8]` | First leg/component. Context-dependent: base currency, underlying, outcome name. |
| 82 | Leg2 | `char[8]` | Second leg/component. Context-dependent: quote/settlement currency. |
| 90 | Asset Class | `u8` | See Asset Class table. |
| 91 | Price Exponent | `i8` | Implied decimal exponent for price fields. e.g., `-2` means divide raw value by 100. |
| 92 | Qty Exponent | `i8` | Implied decimal exponent for quantity fields. |
| 93 | Market Model | `u8` | See Market Model table. |
| 94 | Tick Size | `price` | Minimum price increment (interpreted via Price Exponent). |
| 102 | Lot Size | `qty` | Minimum quantity increment (interpreted via Qty Exponent). |
| 110 | Contract Value | `u64` | Notional per contract. 0 if not applicable (e.g., spot). |
| 118 | Expiry | `ts_ns` | Expiration timestamp. 0 for non-expiring. |
| 126 | Settle Type | `u8` | 0=N/A, 1=Cash, 2=Physical |
| 127 | Price Bound | `u8` | 0=Unbounded, 1=Bounded [0,1] (binary outcomes), 2=Non-negative only |
| 128 | Manifest Seq | `u16` | The publisher's `Manifest Seq` at the time this definition was emitted. See supplement. |

#### Asset Class Values

| Value | Name |
|-------|------|
| 0 | Unknown |
| 1 | Crypto Spot |
| 2 | Prediction Binary |
| 3 | Prediction Scalar |
| 4 | Prediction Categorical |
| 5 | Perpetual Future |
| 6 | Dated Future |

Publishers SHOULD use the most accurate value available; receivers MUST accept any `u8` value and treat unknown values as `0` (Unknown).

`6` (Dated Future) has the meaning that the [top-of-book feed](../top-of-book/spec.md) gives it. The top-of-book publisher rules for `Expiry` and `Settle Type` apply to a publisher that sends `6` on this feed.

#### Market Model Values

| Value | Name |
|-------|------|
| 0 | Unknown |
| 1 | CLOB |
| 2 | AMM |

Publishers SHOULD use the most accurate value available; receivers MUST accept any `u8` value and treat unknown values as `0` (Unknown).

### 0x04 Trade (52 bytes)

Identical to the top-of-book feed's Trade message, byte-for-byte. Carried on the `mktdata` port as a venue-level summary of a single trade. For consumers that also need the per-resting-order impact of a trade, each `Trade` is accompanied by one or more `OrderExecute` messages sharing the same `Trade ID`.

A future shared supplement is anticipated to factor `Trade` out of both specs and carry it independently; until then the message is duplicated.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0 | Header | 4B | Type=`0x04`, Length=52 |
| 4 | Instrument ID | `u32` | Instrument traded |
| 8 | Source ID | `u16` | Originating `source_id`, as assigned by the [Source ID Registry](../sources/spec.md). |
| 10 | Aggressor Side | `u8` | 1=Buy, 2=Sell, 0=Unknown |
| 11 | Trade Flags | `u8` | Bit 0: block, bit 1: sweep, bit 2: cross. Set to 0 if not applicable. |
| 12 | Source Timestamp | `ts_ns` | Venue timestamp of execution |
| 20 | Trade Price | `price` | Execution price |
| 28 | Trade Quantity | `qty` | Execution size |
| 36 | Trade ID | `u64` | Venue-assigned trade ID. 0 if unavailable. |
| 44 | Cumulative Volume | `qty` | Session cumulative volume. 0 if unavailable. |

### 0x06 EndOfSession (12 bytes)

Inherited. No more data on this channel for the current session.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0 | Header | 4B | Type=`0x06`, Length=12 |
| 4 | Timestamp | `ts_ns` | |

### 0x07 ManifestSummary (24 bytes)

Inherited. Periodic summary of the published instrument set on this channel. Carried on the `refdata` port. Defined in the [Reference Data Distribution supplement](../reference-data/spec.md); reproduced here for convenience.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0  | Header | 4B | Type=`0x07`, Length=24 |
| 4  | Channel ID | `u8` | Redundant with frame header; useful for standalone logging |
| 5  | Valid | `u8` | `1` when the channel has an established instrument set; `0` when the publisher is uninitialized or the channel is inactive. See supplement. |
| 6  | Reserved | 2B | Padding |
| 8  | Manifest Seq | `u16` | Increments every time the published instrument set changes on this channel |
| 10 | Reserved | 2B | Padding |
| 12 | Instrument Count | `u32` | Number of instruments currently in the published set |
| 16 | Timestamp | `ts_ns` | When the publisher emitted this summary |

### 0x10 OrderAdd (52 bytes)

A new resting order entered the book.

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  Type (0x10)  |  Length (52)  |            Flags              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Instrument ID (u32)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         Source ID (u16)       |     Side      |  Order Flags  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     Per-Instrument Seq (u32)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Order ID (u64)                          |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                   Enter Timestamp (ts_ns)                     |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Price (price, i64)                      |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                      Quantity (qty, u64)                      |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                          Reserved                             |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0  | Header | 4B | Type=`0x10`, Length=52 |
| 4  | Instrument ID | `u32` | Instrument this order applies to |
| 8  | Source ID | `u16` | Originating `source_id`, as assigned by the [Source ID Registry](../sources/spec.md). |
| 10 | Side | `u8` | `0`=Bid/Buy, `1`=Ask/Sell |
| 11 | Order Flags | `u8` | See Order Flags table. |
| 12 | Per-Instrument Seq | `u32` | See [Per-Instrument Delta Sequence](#per-instrument-delta-sequence). |
| 16 | Order ID | `u64` | Venue-assigned order identifier. MUST be unique per `(channel_id, instrument_id)` within the current `Reset Count` era. |
| 24 | Enter Timestamp | `ts_ns` | Venue time when the order entered the book. Subscribers MAY use this for queue-position modelling. It does not order two orders with the same side, price and Enter Timestamp. See [Queue Position](#queue-position). |
| 32 | Price | `price` | Order price. Uses instrument's Price Exponent. |
| 40 | Quantity | `qty` | Resting quantity at entry. For non-IOC/FOK orders this equals the original submitted quantity. For orders that partially-filled on entry and rested the remainder, this is the remainder (the fills are reported via `OrderExecute` with the same `Order ID`). |
| 48 | Reserved | 4B | Padding to 52 bytes. |

#### Order Flags

| Bit | Name | Meaning |
|-----|------|---------|
| 0 | post-only | Order is post-only / add-liquidity-only (rejected on cross) |
| 1 | reduce-only | Order is reduce-only (will not increase position) |
| 2 | hidden | Order is hidden / iceberg; `Quantity` reports only the visible tip |
| 3 | stop | Order was triggered by a stop / trigger condition |
| 4 | twap-child | Order is a child of a TWAP or other scheduled parent |
| 5–7 | reserved | Publishers MUST set to 0; receivers MUST ignore |

Publishers SHOULD set the flags accurately based on venue metadata; receivers MUST treat unknown-bit-pattern flags as informational only and not use them to filter the book state.

### 0x11 OrderCancel (32 bytes)

A resting order left the book without further execution.

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  Type (0x11)  |  Length (32)  |            Flags              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Instrument ID (u32)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         Source ID (u16)       |    Reason     |   Reserved    |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     Per-Instrument Seq (u32)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Order ID (u64)                          |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                      Timestamp (ts_ns)                        |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0  | Header | 4B | Type=`0x11`, Length=32 |
| 4  | Instrument ID | `u32` | |
| 8  | Source ID | `u16` | |
| 10 | Reason | `u8` | See Cancel Reason table. |
| 11 | Reserved | `u8` | Padding |
| 12 | Per-Instrument Seq | `u32` | |
| 16 | Order ID | `u64` | Identifies the cancelled resting order |
| 24 | Timestamp | `ts_ns` | Venue time of cancellation |

A subscriber MAY receive `OrderCancel` for an Order ID it does not have in its book (e.g., after a per-instrument gap prior to the cancel, before recovery). Such cancels SHOULD be discarded silently.

#### Cancel Reason

| Value | Name | Meaning |
|-------|------|---------|
| 0 | Unknown | No reason available |
| 1 | UserCancel | Explicit user cancel action |
| 2 | VenueExpire | Venue-enforced expiration (e.g., post-only rejected on cross, TTL, IOC unfilled remainder) |
| 3 | SelfTrade | Cancelled by venue-side self-trade prevention |
| 4 | Margin | Cancelled by venue-side margin enforcement |
| 5 | RiskLimit | Cancelled by venue-side risk-limit enforcement (e.g., open-interest cap) |
| 6 | SiblingFilled | Cancelled because a linked child/sibling order filled |
| 255 | Other | Venue-specific; documented out of band |

Publishers SHOULD use the most accurate value available; receivers MUST accept any `u8` value and treat unknowns as `0` (Unknown). New values MAY be defined in future schema versions without a Schema Version bump.

### 0x12 OrderExecute (56 bytes)

A single resting order was hit (partially or fully) by an aggressor. On a `(channel, Source ID)` whose feed documentation declares `OrderReduce`, a decrease in quantity with no trade is an `OrderReduce`, not an `OrderExecute`. On a `(channel, Source ID)` without the declaration, a decrease in quantity with no trade that keeps the queue position of the order is an `OrderExecute` with `Trade ID` = `0` and `Aggressor Side` = `0`. See [0x15 OrderReduce](#0x15-orderreduce-40-bytes). For a trade that hits N resting orders, the publisher emits N `OrderExecute` messages, all sharing the same `Trade ID`. A venue-level `Trade` summary MAY accompany them.

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  Type (0x12)  |  Length (56)  |            Flags              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Instrument ID (u32)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         Source ID (u16)       |Aggressor Side |  Exec Flags   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     Per-Instrument Seq (u32)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Order ID (u64)                          |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Trade ID (u64)                          |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                      Timestamp (ts_ns)                        |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    Exec Price (price, i64)                    |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    Exec Quantity (qty, u64)                   |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0  | Header | 4B | Type=`0x12`, Length=56 |
| 4  | Instrument ID | `u32` | |
| 8  | Source ID | `u16` | |
| 10 | Aggressor Side | `u8` | `1`=Buy aggressor hit the ask; `2`=Sell aggressor hit the bid; `0`=Unknown |
| 11 | Exec Flags | `u8` | See Exec Flags table. |
| 12 | Per-Instrument Seq | `u32` | |
| 16 | Order ID | `u64` | The resting order impacted by this execution |
| 24 | Trade ID | `u64` | Matches the accompanying `Trade` message's Trade ID when grouped; `0` if this publisher does not group executions into trades |
| 32 | Timestamp | `ts_ns` | Venue time of the execution |
| 40 | Exec Price | `price` | Price at which the execution occurred. Not guaranteed to equal the resting order's price; some venue models allow price improvement. |
| 48 | Exec Quantity | `qty` | Quantity filled in this execution |

Subscribers maintaining book state MUST update the resting order's remaining quantity by subtracting `Exec Quantity`. The order is removed from the book if `Exec Flags` bit 0 is set. Subscribers MAY also remove the order when remaining quantity reaches zero even if the flag is not set, as a consistency guard.

#### Exec Flags

| Bit | Name | Meaning |
|-----|------|---------|
| 0 | full-fill | The resting order is fully consumed by this execution and removed from the book |
| 1 | self-match | Aggressor and maker have the same account (venue allowed the cross; not self-trade-prevented) |
| 2–7 | reserved | Publishers MUST set to 0; receivers MUST ignore |

### 0x13 BatchBoundary (16 bytes)

Optional delimiter marking an atomic batch of updates. Publishers whose upstream has natural batch semantics (blockchain blocks, matching-engine rounds, exchange message-group boundaries) MAY emit this message after every batch of deltas. Publishers whose upstream streams continuously MAY omit it entirely. Subscribers MUST tolerate its absence.

A publisher that emits `BatchBoundary` on a channel SHOULD emit one for every batch, including a batch that has no deltas on that channel. If a publisher omits `BatchBoundary` for a batch, `Batch ID` can then skip a value. A subscriber MUST NOT treat a skipped `Batch ID` as loss. The `Sequence Number` shows loss, including a lost `BatchBoundary`.

Semantics: *all `mktdata` deltas arriving between the previous `BatchBoundary` (or the start of the channel) and this `BatchBoundary` apply atomically. Book states observed between the previous and this boundary are not guaranteed to be consistency points; the state at the boundary is.*

Subscribers with strict atomicity requirements MAY buffer deltas between boundaries and apply them as a group.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0 | Header | 4B | Type=`0x13`, Length=16 |
| 4 | Batch ID | `u32` | Publisher-defined, monotonically increasing within the current `Reset Count` era. It can skip values. For blockchain venues, SHOULD be the block number truncated to `u32`. |
| 8 | Batch Time | `ts_ns` | Venue time of the batch |

`BatchBoundary` is informational; a subscriber that ignores it MUST still produce a correct book state.

### 0x14 InstrumentReset (28 bytes)

Publisher signal that one instrument's on-wire state is being discarded and re-bootstrapped. Used when the publisher detects that its internal book state for a single instrument has diverged from the upstream source (e.g., a periodic consistency check against a re-read of the upstream book, or a detected gap in the upstream event stream) and wants to force subscribers to re-bootstrap that instrument only, without tearing down the channel.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0  | Header | 4B | Type=`0x14`, Length=28 |
| 4  | Instrument ID | `u32` | |
| 8  | Reason | `u8` | See Reset Reason table. |
| 9  | Reserved | 3B | Padding |
| 12 | New Anchor Seq | `u64` | The `mktdata`-port `Sequence Number` from which the next snapshot for this instrument will be valid. The publisher MUST emit a snapshot for this instrument on the `snapshot` port with `Anchor Seq` equal to this value before resuming delta emission. |
| 20 | Timestamp | `ts_ns` | |

**Subscriber behaviour:** on receipt of `InstrumentReset(I, new_anchor_seq=S')`:
1. Discard all resting-order state for instrument `I`, including any in-flight snapshot for `I`.
2. Discard any buffered deltas for `I` with `mktdata_seq ≤ S'`.
3. Mark `I` as awaiting a snapshot with `Anchor Seq == S'`.
4. Buffer further deltas for `I` with `mktdata_seq > S'` until the recovery snapshot arrives, then apply per [Cold Start](#cold-start) steps 4–6.

**Publisher behaviour during active snapshot:** if the publisher issues `InstrumentReset(I)` while a snapshot for `I` is in flight on the `snapshot` port, it MUST either (a) complete and invalidate the in-flight snapshot (subscribers will detect the `Anchor Seq` mismatch and discard), or (b) abort the in-flight snapshot on the publisher side. Publishers MUST then emit a fresh snapshot with the new `Anchor Seq`. The choice between (a) and (b) is publisher-defined.

#### Reset Reason

| Value | Name | Meaning |
|-------|------|---------|
| 0 | Unspecified | No reason given |
| 1 | PublisherInconsistency | Publisher-side integrity check detected divergence |
| 2 | VenueResync | Upstream venue reset or resync'd this instrument |
| 3 | UpstreamGap | Publisher detected a gap in its upstream event stream |
| 255 | Other | Publisher-specific; documented out of band |

Publishers SHOULD use the most accurate value available; receivers MUST accept any `u8` value.

### 0x15 OrderReduce (40 bytes)

The quantity of a resting order decreased, and no trade occurred. Examples: a user decreased the order's size, or the matching engine decreased a reduce-only order to fit the position.

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  Type (0x15)  |  Length (40)  |            Flags              |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Instrument ID (u32)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|         Source ID (u16)       | Reduce Flags  |   Reserved    |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     Per-Instrument Seq (u32)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       Order ID (u64)                          |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                      Timestamp (ts_ns)                        |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    New Quantity (qty)                         |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0  | Header | 4B | Type=`0x15`, Length=40 |
| 4  | Instrument ID | `u32` | |
| 8  | Source ID | `u16` | |
| 10 | Reduce Flags | `u8` | See Reduce Flags table. |
| 11 | Reserved | `u8` | Publishers MUST set to 0; receivers MUST ignore |
| 12 | Per-Instrument Seq | `u32` | See [Per-Instrument Delta Sequence](#per-instrument-delta-sequence). |
| 16 | Order ID | `u64` | Identifies the resting order |
| 24 | Timestamp | `ts_ns` | Venue time of the decrease |
| 32 | New Quantity | `qty` | Remaining quantity of the order after the decrease. Uses the instrument's Qty Exponent. |

#### Reduce Flags

| Bit | Name | Meaning |
|-----|------|---------|
| 0 | position-lost | The matching engine moved the order to the back of the queue at its price |
| 1–7 | reserved | Publishers MUST set to 0; receivers MUST ignore |

Subscribers maintaining book state MUST set the resting order's remaining quantity to `New Quantity`. If `Reduce Flags` bit 0 is clear, the order keeps its queue position. If bit 0 is set, a subscriber that keeps queue position moves the order to the back of the queue at its price. A subscriber MAY receive `OrderReduce` for an Order ID it does not have in its book, or with a `New Quantity` that is not less than the order's remaining quantity (e.g., after a per-instrument gap, before recovery). Such messages SHOULD be discarded silently.

A publisher MAY declare that its feed carries `OrderReduce`. The declaration is published out of band, in the feed's documentation. It names each `(channel, Source ID)` that it covers. A publisher MUST NOT send `OrderReduce` on a `(channel, Source ID)` that its feed documentation does not declare.

On a declared `(channel, Source ID)`, a publisher that knows that a decrease has no trade SHOULD send it as `OrderReduce`. It MUST set `Reduce Flags` bit 0 when the matching engine moves the order to the back of the queue, and MUST clear it when the order keeps its position.

On a `(channel, Source ID)` without the declaration, a publisher that knows that a decrease has no trade MUST send it as follows:

1. If the order keeps its queue position, send `OrderExecute` with `Trade ID` = `0` and `Aggressor Side` = `0` (Unknown).
2. If the order loses its queue position, send `OrderCancel` for the order and then `OrderAdd`, as in [Queue Position](#queue-position) rule 3.

On every `(channel, Source ID)`, declared or not, a publisher that cannot tell a decrease with no trade from a fill MAY send `OrderExecute`, and MUST state this in its feed documentation. That `OrderExecute` MUST carry `Trade ID` = `0` and `Aggressor Side` = `0` (Unknown).

A subscriber can use `Trade ID` = `0` with `Aggressor Side` = `0` to keep such an `OrderExecute` out of trade statistics only on a feed whose fills do not carry both values. A publisher that does not group executions into trades sends `Trade ID` = `0` on every fill, and it sends `Aggressor Side` = `0` on a fill when it does not know the aggressor. On such a feed, the two values do not tell a decrease with no trade from a fill.

A decoder built to a version before 3.6.0 skips `0x15`, as unknown types are skipped. The next delta of the instrument then has a `Per-Instrument Seq` gap, and the decoder loses that instrument's book until it recovers from a snapshot. The wire does not carry the `MINOR` version, and a multicast publisher cannot know its subscribers' decoders. The declaration tells a subscriber to implement `OrderReduce` before it joins a declared `(channel, Source ID)`.

`New Quantity` MUST be greater than zero and less than the order's remaining quantity before the decrease. A decrease to zero is an `OrderCancel`. An increase in quantity is not an `OrderReduce`: the publisher sends `OrderCancel` and then `OrderAdd`.

### 0x20 SnapshotBegin (36 bytes)

Opens a per-instrument snapshot group on the `snapshot` port.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0  | Header | 4B | Type=`0x20`, Length=36 |
| 4  | Instrument ID | `u32` | |
| 8  | Anchor Seq | `u64` | The `mktdata`-port `Sequence Number` at the moment the publisher captured the book state for this snapshot. See [Snapshot Anchor Seq](#snapshot-anchor-seq) for the precise semantics. |
| 16 | Total Orders | `u32` | Number of `SnapshotOrder` messages that will follow before the matching `SnapshotEnd`. MAY be `0` for an instrument with no resting orders at capture time. |
| 20 | Snapshot ID | `u32` | Monotonically increasing per `(channel_id, instrument_id)` within the current `Reset Count` era, **and per channel instance** ([Redundant Channel Instances](#redundant-channel-instances)). Identifies this snapshot instance, so that subscribers can associate `SnapshotOrder` messages with the correct `SnapshotBegin` and detect stale or out-of-order snapshot fragments. |
| 24 | Last Instrument Seq | `u32` | The `Per-Instrument Seq` of the last `OrderAdd`/`OrderCancel`/`OrderExecute`/`OrderReduce` that was applied to this instrument at or before `Anchor Seq`. Subscribers MUST initialise their `last_applied_instrument_seq` tracker to this value after applying the snapshot. `0` if no deltas have been applied for this instrument in the current `Reset Count` era. |
| 28 | Timestamp | `ts_ns` | Publisher wall-clock at capture. |

Publishers MUST NOT interleave two snapshot groups for different instruments **within a channel**. A `SnapshotBegin` for instrument A is always followed by exactly `Total Orders` `SnapshotOrder` messages for A and then a `SnapshotEnd` for A, before any `SnapshotBegin` for a different instrument on that channel.

**Scoped to the channel, not to the port.** A channel is an independent state machine with its own snapshot cycle, and the frame header carries `Channel ID` precisely so a deployment may carry more than one on a `snapshot` port. Two channels whose groups alternate there are each conformant, and a subscriber tracks the open group per `Channel ID` — reading this as a port-wide constraint makes a conformant sharded publisher look like an interleaving one.

An instrument with no resting orders at capture time is represented by `SnapshotBegin(total_orders=0)` immediately followed by `SnapshotEnd` with no intervening `SnapshotOrder` messages.

### 0x21 SnapshotOrder (44 bytes)

One resting order in a snapshot. The Instrument ID is implied by the containing `SnapshotBegin`; it is not repeated on each order.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0  | Header | 4B | Type=`0x21`, Length=44 |
| 4  | Snapshot ID | `u32` | MUST match the containing `SnapshotBegin`'s Snapshot ID. Subscribers MUST discard any `SnapshotOrder` whose `Snapshot ID` does not match the currently-open `SnapshotBegin`. |
| 8  | Order ID | `u64` | Venue-assigned order identifier |
| 16 | Side | `u8` | `0`=Bid, `1`=Ask |
| 17 | Order Flags | `u8` | Same semantics as `OrderAdd`'s Order Flags field |
| 18 | Reserved | 2B | Padding |
| 20 | Enter Timestamp | `ts_ns` | Venue time when the order entered the book. See [Queue Position](#queue-position). |
| 28 | Price | `price` | |
| 36 | Quantity | `qty` | Remaining quantity at capture |

### 0x22 SnapshotEnd (20 bytes)

Closes a per-instrument snapshot group.

| Offset | Field | Type | Description |
|--------|-------|------|-------------|
| 0  | Header | 4B | Type=`0x22`, Length=20 |
| 4  | Instrument ID | `u32` | MUST match the opening `SnapshotBegin` |
| 8  | Anchor Seq | `u64` | MUST match the opening `SnapshotBegin` |
| 16 | Snapshot ID | `u32` | MUST match the opening `SnapshotBegin` |

If a subscriber receives a `SnapshotEnd` whose `Instrument ID`, `Anchor Seq`, or `Snapshot ID` does not match the currently-open `SnapshotBegin`, or whose number of intervening `SnapshotOrder` messages does not equal `Total Orders`, the subscriber MUST discard the partial book and await a fresh snapshot for the instrument.

---

## Sequence Numbers and Recovery

The market-by-order feed carries three independent sequence-number series plus a derived anchor, together defining the snapshot/delta composition rules.

### Per-Port Channel Sequence

Each of the three ports — `mktdata`, `refdata`, `snapshot` — carries its own `Sequence Number` in the frame header. The three series are independent of each other and all reset to 0 when the channel's `Reset Count` changes. Semantically:

- The `mktdata` channel seq detects gaps in the delta stream. Any gap invalidates the `mktdata`-path state only.
- The `refdata` channel seq detects gaps in the reference-data stream; gap handling is specified in the [Reference Data Distribution supplement](../reference-data/spec.md).
- The `snapshot` channel seq detects gaps within a snapshot group. A gap mid-snapshot invalidates that specific snapshot instance; the subscriber discards the partial book and awaits a fresh `SnapshotBegin` for the instrument.

### Per-Instrument Delta Sequence

`OrderAdd`, `OrderCancel`, `OrderExecute`, and `OrderReduce` each carry a `u32` `Per-Instrument Seq`, monotonically increasing per `(channel_id, instrument_id)` within the current `Reset Count` era, and per channel instance where more than one serves the channel ([Redundant Channel Instances](#redundant-channel-instances)). The first delta for an instrument after a channel reset carries `Per-Instrument Seq = 1`; each subsequent delta for that instrument increments by exactly 1.

**The `Per-Instrument Seq` MUST NOT be reset at snapshot boundaries.** It restarts at 1 only on `Reset Count` change. Publishers MUST emit per-instrument sequence numbers densely — no skips — so that subscribers can detect gaps unambiguously.

The purpose of `Per-Instrument Seq` is to narrow the blast radius of a `mktdata` channel gap. A channel-level gap tells the subscriber a frame was lost but not which instruments' deltas were in the lost frame. On the next delta arriving for each instrument, the subscriber compares the `Per-Instrument Seq` to its `last_applied_instrument_seq` for that instrument: continuity confirms the instrument is clean; a skip reveals an instrument that needs re-snapshotting.

If `Per-Instrument Seq` reset at snapshots, a subscriber that missed a snapshot but then saw a delta with `Per-Instrument Seq = 1` would be unable to distinguish "fresh post-snapshot delta" from "late duplicate of an old delta". Keeping the counter monotonic within the reset-count era makes `Per-Instrument Seq ≤ last_applied` unambiguously mean *duplicate* and `Per-Instrument Seq > last_applied + 1` unambiguously mean *gap*.

### Snapshot Anchor Seq

`SnapshotBegin` carries an `Anchor Seq` (`u64`) that MUST equal the `mktdata`-port `Sequence Number` at the moment the publisher captured the book state for the snapshot. The meaning is:

> *This snapshot is the exact state of the instrument after every delta that appeared in `mktdata` frames with `Sequence Number ≤ Anchor Seq` has been applied, and before any delta in frames with `Sequence Number > Anchor Seq`.*

`SnapshotEnd` carries the same `Anchor Seq` as its matching `SnapshotBegin`.

`Anchor Seq` is **always a `mktdata`-port sequence number**. The `snapshot` port's own frame-level seq is unrelated.

A subscriber applying a snapshot for instrument `I` with `Anchor Seq = S` and `Last Instrument Seq = K` initialises its per-instrument tracking state as:

- `last_applied_mktdata_seq[I] = S`
- `last_applied_instrument_seq[I] = K`

It then replays any buffered deltas for `I` whose `mktdata_seq > S`, incrementing the trackers as each delta applies.

---

## Subscriber Algorithm

A subscriber adopting this feed maintains the following state per channel:

### Channel State

A subscriber holds one `channel_state` per channel it consumes — or, where a deployment runs redundant publishers, **one per `(source IP address, channel_id)`** ([Redundant Channel Instances](#redundant-channel-instances)). Every field below is process-local to the emitting instance, so a single `channel_state` shared across instances is incorrect rather than merely coarse.

```
channel_state = {                     // keyed by channel_id, or by (source IP, channel_id)
  reset_count:        u8    = 0,      //   where redundant instances serve the channel
  mktdata_seq_last:   u64   = null,
  refdata_seq_last:   u64   = null,
  snapshot_seq_last:  u64   = null,
  refdata:            <reference-data supplement state>,
  instruments:        map<instrument_id, instrument_state>,
  delta_buffer:       ordered list of (mktdata_seq, delta_message)
}

instrument_state = {
  status: "awaiting-refdata" | "awaiting-snapshot" | "building-snapshot" | "ready" | "gap",
  book: { bids: map<order_id, RestingOrder>, asks: map<order_id, RestingOrder> },
  last_applied_mktdata_seq:    u64 = null,
  last_applied_instrument_seq: u32 = null,
  open_snapshot:               null | { snapshot_id, anchor_seq, received_orders, total_orders,
                                        last_instrument_seq }
}
```

### Cold Start

A subscriber bootstrapping from scratch MUST:

1. Bind all three ports. On the first frame received from any port, record `reset_count` from the frame header and initialise the per-port `seq_last` trackers.
2. Build reference-data state per the [Reference Data Distribution supplement](../reference-data/spec.md). As each `InstrumentDefinition` arrives under the current `Manifest Seq`, the corresponding `instrument_state` moves from `awaiting-refdata` to `awaiting-snapshot`. Instruments not yet in the manifest are ignored.
3. Buffer every `mktdata` delta message (`OrderAdd`, `OrderCancel`, `OrderExecute`, `OrderReduce`, `InstrumentReset`) tagged with its frame `mktdata_seq`. Discard deltas for instruments not present in the current manifest.
4. On receipt of `SnapshotBegin(I, anchor_seq=S, snapshot_id=N, total_orders=T, last_instrument_seq=K)`:
   - If `I.status == "ready"`, see [Snapshot while ready](#snapshot-while-ready); the rest of step 4 does not apply.
   - Otherwise (`I` is `awaiting-snapshot`, `gap`, or `building-snapshot`):
     - If `I` was already in `building-snapshot` (a previous snapshot for `I` was in flight), discard the partial book from the previous snapshot.
     - Move `I` to `building-snapshot`.
     - Set `I.open_snapshot = {snapshot_id: N, anchor_seq: S, received_orders: 0, total_orders: T, last_instrument_seq: K}`.
5. On receipt of `SnapshotOrder(snapshot_id=N, ...)` for `I`:
   - If `I.open_snapshot.snapshot_id != N`, discard.
   - Otherwise insert the order into `I.book` on the correct side; increment `I.open_snapshot.received_orders`.
6. On receipt of `SnapshotEnd(I, anchor_seq=S, snapshot_id=N)`:
   - If `N` or `S` does not match `I.open_snapshot`, or `received_orders != total_orders`, discard the partial book and revert `I` to `awaiting-snapshot`.
   - Otherwise:
     - Set `I.last_applied_mktdata_seq = S` and `I.last_applied_instrument_seq = I.open_snapshot.last_instrument_seq`.
     - Discard buffered deltas for `I` with `mktdata_seq ≤ S`.
     - Replay buffered deltas for `I` with `mktdata_seq > S` in ascending `mktdata_seq` order. Each delta's `Per-Instrument Seq` MUST equal `I.last_applied_instrument_seq + 1` on replay; otherwise the subscriber MUST discard the book and revert `I` to `awaiting-snapshot`. After each successful apply, advance `I.last_applied_mktdata_seq` and `I.last_applied_instrument_seq` to the values carried by the applied delta (the same tracker update as Steady State).
     - Mark `I` as `ready`.
7. Once every instrument in the current manifest is `ready`, the channel is fully bootstrapped. Application-level readiness policies — whether individual `ready` instruments may be consumed before channel-wide readiness — are not specified by this document.

#### Snapshot while ready

A subscriber with `I` in `ready` status can receive a periodic round-robin snapshot for `I` even though its delta stream has been continuous. Two cases:

- If `anchor_seq > I.last_applied_mktdata_seq`, the subscriber is behind (possibly an undetected gap). The subscriber MUST re-bootstrap `I` by processing the current `SnapshotBegin` as if `I.status` were `awaiting-snapshot` (the short-circuit at the top of [Cold Start](#cold-start) step 4 does not apply) and then continuing with steps 5–6 on the subsequent `SnapshotOrder` and `SnapshotEnd` messages. The resulting book replaces the current one.
- If `anchor_seq ≤ I.last_applied_mktdata_seq`, the subscriber has advanced past the snapshot. The snapshot MAY be ignored, or MAY be used as a consistency check (reconstruct `I`'s book as of `anchor_seq` by rewinding applied deltas and compare). The spec does not mandate consistency checking.

### Steady State

For each live `mktdata` delta arriving for instrument `I`:

- If `I.status == "ready"` and the delta's `Per-Instrument Seq == I.last_applied_instrument_seq + 1`, apply the delta to the book; update `I.last_applied_mktdata_seq` and `I.last_applied_instrument_seq`.
- If `Per-Instrument Seq > I.last_applied_instrument_seq + 1`, a per-instrument gap has occurred on `I`. Mark `I` as `gap`, buffer further deltas for `I`, and await the next `SnapshotBegin` for `I` (or an `InstrumentReset` followed by a recovery snapshot).
- If `Per-Instrument Seq ≤ I.last_applied_instrument_seq`, the message is a duplicate or late; discard.

On a feed that declares queue position ([Queue Position](#queue-position)), a subscriber that keeps queue position keeps the orders of one side and one price in a sequence. It inserts `SnapshotOrder` messages in the sequence that it receives them, and it puts each `OrderAdd`, live or replayed from the buffer, at the back. This is informative: the rules are in [Queue Position](#queue-position).

On a `mktdata` channel-level seq gap (detected via the frame-header `Sequence Number`), the subscriber need not proactively mark any instrument as `gap`. The per-instrument seq check on the next arrival for each instrument is what reveals which instruments were in the lost frame. A subscriber MAY mark all instruments at-risk and require per-instrument seq continuity on the next delta before trusting the instrument again; the spec neither requires nor forbids this.

### Gap Recovery

An instrument in `gap` status is recovered by the next `SnapshotBegin` for it, via the same flow as [Cold Start](#cold-start) steps 4–6. Worst-case recovery time equals one snapshot cycle period. The spec provides no in-band mechanism to request an expedited snapshot.

### Instrument Reset

On receipt of `InstrumentReset(I, new_anchor_seq=S', reason=R)`:
1. Discard `I`'s resting-order state and any open snapshot for `I`.
2. Discard buffered deltas for `I` with `mktdata_seq ≤ S'`.
3. Mark `I` as `awaiting-snapshot`, expecting the next snapshot for `I` to carry `Anchor Seq == S'`.
4. Continue buffering deltas for `I` with `mktdata_seq > S'` until the recovery snapshot arrives, then apply per cold-start steps 4–6.

### Channel Reset

On `Reset Count` change observed on any port, the subscriber MUST discard all channel state — reference data, instruments, delta buffer, sequence trackers — and restart from the [Cold Start](#cold-start) procedure.

**Scope this to the channel instance that emitted the change.** Where redundant instances serve one channel, a `Reset Count` bump is that publisher restarting its own session and says nothing about the others. Discarding every instance's state on it is the failure mode [Redundant Channel Instances](#redundant-channel-instances) exists to prevent: routine restart of one publisher would tear down healthy, current books held for the rest, and the subscriber would then wait a full snapshot cycle to recover data it never lost.

### Manifest Seq Change

Handled per the [Reference Data Distribution supplement](../reference-data/spec.md). When `Manifest Seq` bumps on the `refdata` port:
- Reference-data state is reinitialised per the supplement.
- Market-by-order `instrument_state` entries for instruments that are no longer in the manifest are discarded.
- New instruments enter `awaiting-snapshot` and are bootstrapped on the next snapshot cycle.
- Existing `ready` instruments that remain in the manifest retain their state.

---

## Publisher Behavior

### Delta Stream

A publisher operating the `mktdata` port MUST:

1. Emit every book-affecting event as one of `OrderAdd`, `OrderCancel`, `OrderExecute`, or `OrderReduce`.
2. On each such message for instrument `I`, set `Per-Instrument Seq` to exactly one greater than the last `Per-Instrument Seq` emitted for `I` in the current `Reset Count` era. `Per-Instrument Seq` starts at 1 after each `Reset Count` change and is NOT reset at snapshot boundaries.
3. Pack multiple messages into a single frame where the total does not exceed the MTU.
4. Emit `Heartbeat` every N seconds when the `mktdata` path is otherwise idle, where N is operator-defined (recommended 1 s).
5. Emit `Trade` on `mktdata` in addition to `OrderExecute` when the upstream has a venue-level trade concept. `Trade` is not strictly required for subscribers to reconstruct book state.
6. `BatchBoundary` MAY be emitted on `mktdata` when the upstream has natural batch semantics, as described in [0x13 BatchBoundary](#0x13-batchboundary-16-bytes).

### Snapshot Stream

A publisher operating the `snapshot` port MUST:

1. Maintain an ordered list of active instruments (matching the manifest on `refdata`) and emit snapshots round-robin across them.
2. For each instrument `I` in the rotation:
   - Capture the current resting-order state of `I` and the current `mktdata` `Sequence Number` atomically — the publisher MUST NOT allow new deltas to apply to `I`'s book state while reading it for a snapshot.
   - Increment the local `Snapshot ID` counter for `I`.
   - Emit `SnapshotBegin(I, anchor_seq=S, snapshot_id=N, total_orders=T, last_instrument_seq=K, timestamp=now)` on the `snapshot` port, where `K` is the most recent `Per-Instrument Seq` emitted for `I` at or before `anchor_seq`.
   - Emit `T` `SnapshotOrder` messages, packed into frames.
   - Emit `SnapshotEnd(I, S, N)`.
3. NOT interleave two snapshot groups for different instruments. All frames on the `snapshot` port carrying orders for one instrument MUST precede the first frame carrying orders for another instrument.
4. Complete one full round-robin cycle (one snapshot per active instrument) within the configured **snapshot cycle period**. Recommended cycle period: 15 s for channels carrying up to ~100k resting orders; the value is operator-tunable and deployment-specific.
5. Include an instrument with no resting orders at capture time as `SnapshotBegin(total_orders=0) → SnapshotEnd`, with no intervening `SnapshotOrder` messages. An empty book is a valid snapshot.

The snapshot cycle period is not advertised in-band in this version of the spec. Subscribers MUST NOT assume a specific cycle period; worst-case gap recovery time is whatever the deployment operates at.

### Queue Position

`Enter Timestamp` does not give the queue position of two orders that have the same side, price and `Enter Timestamp`. At a matching engine that matches in blocks, every order that one block adds at one price has the same `Enter Timestamp`.

A publisher MAY declare that its feed carries queue position. The declaration is published out of band, in the feed's documentation. It names each `(channel, Source ID)` that it covers, and it applies to every instrument of each `(channel, Source ID)` that it names. A publisher MUST NOT make the declaration unless rules 1 to 3 give the queue position of every order.

A publisher that makes the declaration MUST:

1. In each snapshot group, send the `SnapshotOrder` messages of one side and one price in queue position. The order at the front of the queue goes first. The sequence of the `SnapshotOrder` messages is the `snapshot`-port `Sequence Number` of their frames, then their position in the frame.
2. Give the `OrderAdd` messages of one instrument their `Per-Instrument Seq` values in the sequence that the orders go to the back of the queue. Each `OrderAdd` puts its order at the back of the queue at its price.
3. Keep the queue position of an order until the order leaves the book. An `OrderExecute` that leaves quantity does not change the position, and an `OrderReduce` with `Reduce Flags` bit 0 clear does not change it. An `OrderReduce` with bit 0 set moves the order to the back of the queue at its price. When the matching engine changes an order in another way so that the order loses its position, send `OrderCancel` for the order and then `OrderAdd`.

On a feed with the declaration, the sequence of the messages gives the queue position. `Enter Timestamp` does not change it. On a feed without the declaration, the sequence of the messages does not give the queue position of two orders with the same side, price and `Enter Timestamp`.

### Inconsistency Detection and Per-Instrument Reset

If the publisher detects that its internal book state has diverged from the upstream source for one or more instruments, it MUST:

1. Emit `InstrumentReset(I, new_anchor_seq=S', reason=R)` on `mktdata`, where `S'` is the `mktdata` `Sequence Number` of the frame carrying this `InstrumentReset` message (i.e., the reset takes effect immediately; no delta with `mktdata_seq ≤ S'` for `I` applies to the post-reset state). The `InstrumentReset` message itself lives on the frame with seq `S'`; the subscriber's `discard deltas with mktdata_seq ≤ S'` rule therefore discards it from any replay buffer after the reset semantic has been captured, which is the intended behaviour.
2. Pause emission of further deltas for `I` until an out-of-cycle snapshot for `I` with `Anchor Seq = S'` has been emitted.
3. Emit the recovery snapshot for `I` on the `snapshot` port. If another snapshot for a different instrument is currently in flight on the `snapshot` port, the publisher MUST let it complete before beginning the recovery snapshot.
4. Resume delta emission for `I` after `SnapshotEnd` is emitted.

For channel-wide inconsistency (not localised to one instrument), the publisher MUST bump `Reset Count` and restart the session rather than emit many `InstrumentReset` messages.

---

## Session Lifecycle

A typical publisher session proceeds as follows:

1. Publisher starts → increments `Reset Count` in the frame header and resets `Sequence Number` to 0 on each of the three ports.
2. Begins emitting `InstrumentDefinition` on the `refdata` port, paced evenly across the definition cycle period (recommended 30 s per the [Reference Data Distribution supplement](../reference-data/spec.md)).
3. Begins emitting `ManifestSummary` with `Valid = 1` on the `refdata` port at the manifest cadence (recommended 1 s).
4. Begins emitting `SnapshotBegin` / `SnapshotOrder` / `SnapshotEnd` on the `snapshot` port, round-robin across active instruments, at the configured snapshot cycle period.
5. Begins emitting `OrderAdd`, `OrderCancel`, `OrderExecute`, `OrderReduce`, `Trade`, and (optionally) `BatchBoundary` on the `mktdata` port as venue events arrive. Emits `Heartbeat` on `mktdata` when idle.
6. When the published instrument set changes → bumps `Manifest Seq`, retags subsequent `InstrumentDefinition` retransmissions, emits an updated `ManifestSummary`, and ensures the next snapshot cycle includes the new set.
7. On shutdown → emits `EndOfSession` on the `mktdata` port.

The publisher MUST follow the cadence and atomicity rules in the [Reference Data Distribution supplement](../reference-data/spec.md).

---

## Wire Efficiency and Bandwidth

Per-message wire costs:

| Message | Size | Per-frame packing |
|---------|-----:|-------------------|
| OrderAdd | 52 B | ~23 per 1,232-byte frame |
| OrderCancel | 32 B | ~37 per frame |
| OrderExecute | 56 B | ~21 per frame |
| OrderReduce | 40 B | ~30 per frame |
| Trade | 52 B | ~23 per frame |
| BatchBoundary | 16 B | ~75 per frame |
| InstrumentReset | 28 B | ~43 per frame |
| SnapshotBegin | 36 B | Negligible |
| SnapshotOrder | 44 B | 27 per frame |
| SnapshotEnd | 20 B | Negligible |

### Snapshot Stream

For a channel with `N` active instruments, total resting-order count `R` across those instruments, snapshot cycle period `T` seconds:

- Cycle wire volume ≈ `R × 44 B + N × (36 B + 20 B)` (orders plus SnapshotBegin/SnapshotEnd overhead per instrument).
- Continuous snapshot bandwidth ≈ cycle wire volume / `T`.

Worked example at reference scale (`N = 350`, `R = 100,000`, `T = 15 s`):

- Cycle wire volume ≈ `100,000 × 44 + 350 × (36 + 20) ≈ 4.4 MB`.
- Continuous bandwidth ≈ `4.4 MB / 15 s ≈ 293 KB/s ≈ 2.3 Mbps`.

Shorter cycle periods trade bandwidth for worst-case gap recovery time; longer cycle periods do the reverse. Channel sharding (splitting `R` across multiple channels) compounds favorably because per-channel cycle bandwidth falls and per-channel gap recovery time falls, at the cost of aggregate bandwidth going up modestly.

### Delta Stream

Delta-stream bandwidth depends on venue activity and is not bounded by this spec. For a block-batched venue emitting ~2 Hz with ~1,000–2,000 book-affecting events per block, converting to per-message primitives averaging ~50 B each yields approximately 1–2 Mbps.

The format is fixed-size and binary; parsing requires no allocation, no string handling, and no schema negotiation on the market data path.

---

## Versioning and Forward Compatibility

This document is version **3.8.0**, versioned independently of the other feed specs. The Schema Version byte in the frame header is `3` and equals this spec's MAJOR version, so it stays `3` for every `3.x.y` release and changes only on a breaking wire change. See the [Versioning Policy](../VERSIONING.md) for the full rule, the change classification, and the tag scheme.

Future `3.x` versions of this specification MAY, without a Schema Version bump:

- Append new fields to existing messages (old decoders ignore trailing bytes within the declared Message Length).
- Define new message types in currently-reserved type ID ranges (old decoders skip unknown types using the Message Length field).
- Define new values for enumerated fields such as Cancel Reason, Reset Reason, Order Flags, and Exec Flags. Decoders MUST accept any `u8` value.
- Introduce an optional `OrderModify` message type for venues with true in-place modification semantics, for a change of price or an increase in quantity. `OrderReduce` covers a decrease.
- Promote `Trade` to a shared cross-spec supplement. This is editorial if the layout is unchanged, but requires a coordinated release of this spec and the top-of-book feed.
- Widen the allowed values of a `char[N]` field, where every ASCII value keeps its meaning (decoders MUST accept bytes above `0x7F`).

Existing field layouts and semantics will not change within the `3.x` line. The following are known candidates that would be **breaking**, and each requires a MAJOR release and a Schema Version bump:

- Widen `Per-Instrument Seq` to `u64` if `u32` wraparound becomes a practical concern within a single `Reset Count` era.

A subscriber MUST reject a frame whose Schema Version it does not implement rather than attempt a best-effort parse.

### Changes

**3.8.0** — a publisher that emits `BatchBoundary` on a channel SHOULD emit one for every batch, including a batch with no deltas on that channel. `Batch ID` can skip values, and a subscriber MUST NOT treat a skipped `Batch ID` as loss: the `Sequence Number` shows loss. 3.7.0 did not say whether a publisher sends `BatchBoundary` for a batch with no deltas, or whether `Batch ID` can skip. No wire-layout change. Schema Version remains `3`.

**3.7.0** — a publisher MUST NOT send `OrderReduce` on a `(channel, Source ID)` unless its feed documentation declares that it does, as for queue position. On a declared `(channel, Source ID)`, the publisher SHOULD send a decrease with no trade as `OrderReduce`. Without the declaration, the publisher MUST send a decrease with no trade that keeps the queue position of the order as an `OrderExecute` with `Trade ID` = `0` and `Aggressor Side` = `0`, and a decrease with no trade that loses the queue position as `OrderCancel` and then `OrderAdd`. The `OrderExecute` section states the same rule. On every `(channel, Source ID)`, a publisher that cannot tell a decrease with no trade from a fill MAY send `OrderExecute` with `Trade ID` = `0` and `Aggressor Side` = `0`, and MUST state this in its feed documentation, as in 3.6.0. On a feed whose fills can carry `Trade ID` = `0` and `Aggressor Side` = `0`, the two values do not tell a decrease from a fill. This replaces the 3.6.0 SHOULD NOT, which no publisher could check: the wire does not carry the `MINOR` version. No wire-layout change. Schema Version remains `3`.

**3.6.0** — added `0x15` [OrderReduce](#0x15-orderreduce-40-bytes): a decrease in the quantity of a resting order with no trade. `Reduce Flags` bit 0 (position-lost) tells whether the matching engine moved the order to the back of the queue. A publisher that knows that a decrease has no trade SHOULD send `OrderReduce` and not `OrderExecute`. A publisher that cannot tell the two apart MAY send `OrderExecute` with `Trade ID` = `0` and `Aggressor Side` = `0`, and MUST state this in its feed documentation. A subscriber that maintains book state MUST apply `OrderReduce`. Queue Position rule 3 covers `OrderReduce`. A new message type in the reserved range, under the forward-compatibility rules above. A decoder built to an earlier version skips it, then sees a `Per-Instrument Seq` gap and loses the instrument's book until a snapshot, so a publisher SHOULD NOT send it until its subscribers' decoders implement 3.6.0. No other message changes. Schema Version remains `3`.

**3.5.0** — added [Queue Position](#queue-position). A publisher MAY declare, for each `(channel, Source ID)`, that its feed carries queue position, and MUST NOT make the declaration unless its messages give the queue position of every order. A publisher that makes the declaration MUST send `SnapshotOrder` messages in queue position, MUST give `OrderAdd` messages their `Per-Instrument Seq` values in the sequence that the orders go to the back of the queue, and MUST keep an order's position until the order leaves the book. On a feed with the declaration, the sequence of the messages gives the queue position and `Enter Timestamp` does not change it. On a feed without it, the sequence of the messages does not give the queue position of tied orders. No wire-layout change. No requirement changes for a publisher that does not make the declaration. Schema Version remains `3`.

**3.4.0** — added Asset Class value `6` (Dated Future) to the value table, as top-of-book defines it. The top-of-book publisher rules for `Expiry` and `Settle Type` apply. Additive: receivers already MUST accept any `u8` and treat unknown values as `0`. No wire-layout change; Schema Version remains `3`. Also in this release: `char[N]` is UTF-8 text in place of ASCII, under the new [Text fields](#text-fields) rules. Every ASCII value stays valid. A publisher MUST write valid UTF-8, MUST truncate at a code point boundary and MUST NOT write `0x00` inside the text, and SHOULD write NFC. A decoder MUST accept bytes above `0x7F` and MUST NOT discard a message over invalid UTF-8. This is additive: it adds allowed values, and no field moves or changes size or meaning. A decoder that rejected bytes above `0x7F` must now accept them.

**3.3.2** — editorial. The Cross-Spec Type ID Policy now lists the midpoint feed with the feeds that use the 130-byte `InstrumentDefinition`. The midpoint feed uses it from its `3.0.0`. No wire change.

**3.3.1** — editorial. Added `0x09` (StrikeInterval) to the list of shared Type IDs in the Cross-Spec Type ID Policy, and recorded that this feed does not carry it and reserves the ID for that payload. The [Reference Data Distribution supplement](../reference-data/spec.md) defines the message at its `1.1.0`. No wire change and no new requirement: the policy already forbids a different payload on a Type ID that a feed in the family uses. The policy now names the DoubleZero Edge family where it said `sibling feed`, as `GLOSSARY.md` requires. The rule is the same.

**3.3.0** — added Asset Class value `5` (Perpetual Future) to the value table, which this spec omitted while top-of-book and market-by-price carried it. Additive: receivers already MUST accept any `u8` and treat unknown values as `0`. No wire-layout change; Schema Version remains `3`.

**3.2.0** — scoped the snapshot non-interleaving rule to the channel rather than the `snapshot` port, adopting the market-by-price wording and matching what the conformance checker has always enforced. This relaxes a publisher constraint and adds a subscriber one: a subscriber MUST now track the open snapshot group per `Channel ID` rather than per port, so a subscriber built to `3.1.0` reports false interleaving against a conformant sharded publisher. It is therefore a `MINOR` release rather than editorial. No wire-layout change; Schema Version remains `3`.

Also editorial in this release: removed the *Relationship to Sibling Feeds* enumeration, qualified the bare uses of "source", and adopted the glossary's "published set".

**3.1.0** — scoped channel and instrument state to the **channel instance** (`(source IP address, Channel ID, destination port)`) rather than to `Channel ID` alone, for deployments running redundant instances of one channel. Adds the [Redundant Channel Instances](#redundant-channel-instances) section and a subscriber MUST to key state by it; a `Channel ID`-keyed subscriber otherwise reads one instance's `Reset Count` bump as a channel reset and discards every instance's state. No wire change: no field layout, message type, `Magic`, or size moves, and no new publisher obligation, so the Schema Version byte stays `3` and a single-instance deployment is unaffected.

**3.0.0** — added `Source ID` (`u16`) after `Instrument ID` in `InstrumentDefinition`. `Symbol` and every later field move two bytes, and the message grows from 128 to 130 bytes. This is a breaking change: the Schema Version byte is now `3`, and a decoder built for `2.x` MUST reject these frames rather than parse them at the old offsets. The midpoint feed remains unchanged at Schema Version `1`.

**2.0.0** — widened the `InstrumentDefinition` `Symbol` field from `char[16]` to `char[64]`. Every field after `Symbol` moves and the message grows from 80 to 128 bytes, so this is a breaking change: the Schema Version byte is now `2`, and a decoder built for `1.x` MUST reject these frames rather than parse them at the old offsets. Nothing else on the wire changed. The midpoint feed keeps its 64-byte variant and stays at Schema Version `1`.

**1.0.0** — first stable release. Promoted from draft with no wire change; Schema Version was `1` before and after. Includes the `0x08 Liquidation` shared trade-companion type added during the draft period.
