# Source ID Registry

This supplement is the canonical registry of `Source ID` values carried in the `u16` Source ID field of DoubleZero Edge feed messages.

A Source ID identifies the **matching engine** whose activity the message describes, as [GLOSSARY.md](../GLOSSARY.md) defines it. An ID for an aggregated book or for aggregated trades is an exception, and the rules for it are below. Every price message and every event message carries exactly one Source ID, as does every `InstrumentDefinition` from Schema Version 3 onward. The midpoint feed's `InstrumentDefinition` carries it from midpoint `3.0.0`; the 64-byte layout of midpoint `1.x` does not. IDs assigned here are stable: once allocated, an ID MUST NOT be reused for a different matching engine, aggregated book or set of aggregated trades.

**A Source ID names a matching engine, not a venue.** Two exceptions follow this paragraph. One venue may run several matching engines and therefore hold several Source IDs. Two engines are distinct where their order-matching rules differ, and equally where they match independently over disjoint instrument sets under identical rules; a capacity shard the venue can rebalance is a channel rather than an engine. [GLOSSARY.md](../GLOSSARY.md) carries the full test and is the authority for it. A new engine at an already-registered venue is a new ID rather than a reuse of that venue's existing one. Because IDs are never renumbered, this only ever adds, and an ID already assigned keeps the meaning it was given: an engine, an aggregated book or aggregated trades. Venues split their own engines on their own schedule, so treat the set as open rather than assuming the current table is final.

**First exception: a second interface.** An engine holds a second ID where a publisher reads it through a different interface of the venue, and the two interfaces differ in the fields that a subscriber orders or deduplicates messages on, such as `Source Timestamp` or `Venue Update ID`, so that copies under one ID could not be arbitrated against each other. Other differences between two interfaces, such as an extra field, a different precision or a different latency, do not qualify. Each such ID names the engine and the interface, and its section says what the interface does not carry. Two such IDs describe the same books and the same instruments. A subscriber MUST NOT merge their messages as copies by `Source ID`, and MUST NOT read them as two engines. ID `10` is the only use of this exception, and its section gives the case.

**Second exception: an aggregated book.** An [aggregated book](../GLOSSARY.md) holds an ID of its own. The ID names the book, not a matching engine. The rules are:

- The exception applies only to a book that a provider derives from two or more matching engines. Each message for that book that has a `Source ID` field carries the ID of the book. A publisher that sends the messages of several engines side by side MUST stamp each message with the ID assigned to the engine and the interface that it came from.
- Each aggregated book holds its own ID. A provider with two aggregated books holds two IDs.
- The provider does not have to name the engines that feed the book. It MUST confirm that there are two or more.
- The ID stays the same if the set of engines that feed the book changes and two or more remain. It also stays the same while an outage leaves fewer than two engines. If the provider permanently derives the book from fewer than two engines, the publisher MUST stop publishing the book. It MUST NOT publish the book under the ID of the engine that remains, and the ID of the book is not reused. The rules here apply to every message that carries the ID.
- `Name` names the book. `Venue` and `Code` name the provider that derives it.
- A subscriber MUST NOT read the ID as a matching engine.
- A subscriber MUST NOT merge messages under the ID, as copies, with messages under any other ID. It MUST NOT add quantities under the ID to quantities under any other ID, because the same resting orders can be in both. These two rules do not depend on which engines feed the book, so a subscriber can obey them when the provider does not name the engines.
- Where a feed spec says that a `Source ID` names a matching engine, an ID under this exception names the aggregated book instead. Every other requirement of that feed spec still applies.

**Aggregated trades.** The same exception applies to [aggregated trades](../GLOSSARY.md): the trades of two or more matching engines that a provider combines into one price, such as a VWAP over several venues. The provider derives no book from them. The rules above apply to them, with "aggregated trades" in place of "aggregated book". In addition:

- An ID for aggregated trades is valid only on the midpoint feed, and only with a trade method.
- Where the midpoint feed says "the trades in the window", under such an ID it means the trades that the price uses, under the rules that the section for the ID states.

The section for each such ID states whether the provider names the engines that feed the book or the trades. If the provider names them, the section says where the provider publishes the list, or lists them. A list in this registry changes when the set changes. If the provider does not name them, the section says so, and a subscriber MUST treat the engines as unknown. The section also states which clock gives `Source Timestamp`, or `Input Timestamp` on the midpoint feed, and what the field carries when that clock is not available.

This document specifies version **1.12.0**: the reserved ranges, the current assignment set, and the process for requesting a new ID.

## Reserved Ranges

| Range | Purpose |
|-------|---------|
| `0` | Reserved. MUST NOT be used on the wire. |
| `1` – `1023` | Production matching engines, aggregated books and aggregated trades assigned in this registry. |
| `1024` – `32767` | Reserved for future assignment. |
| `32768` – `65535` | Private / experimental. Publishers MAY use these for internal testing; subscribers MUST NOT assume any meaning. |

## Assigned Source IDs

| ID | Name | Code | Venue | Kind | Notes |
|----|------|------|-------|------|-------|
| `1` | Hyperliquid | `HYPERLIQUID` | Hyperliquid | Perpetual DEX | Currently stamped on the venue's native perps and on its HIP-3 builder-deployed DEXes alike. Each builder DEX is a separate matching engine and takes its own ID; this row narrows to the native perps once the ID `1` publishers filter, and records the current state until then. See `7`, `11` and `12`. Spot is a separate matching engine at this venue and holds ID `13`. |
| `2` | Phoenix | `PHOENIX` | Phoenix | Perpetual DEX | |
| `3` | Kalshi | `KALSHI` | Kalshi | Perpetual Futures, Prediction Market | Registered under the codename `Lashay` until the venue launched. Carries two matching engines and is due to split; see below. |
| `4` | Setai Financials | `SETAI_FINANCIALS` | Setai | Futures | Interface versioned separately from `5`. |
| `5` | Setai Commodities | `SETAI_COMMODITIES` | Setai | Futures, Options on Futures | Interface versioned separately from `4`. |
| `6` | Binance USD-Margined Futures | `BINANCE` | Binance | Perpetual Futures, Dated Futures | The venue's own `futuresType` for this engine is `U_MARGINED`. Spot is a separate matching engine at this venue and holds ID `8`. Coin-margined futures is one too and holds ID `9`. Options is one too, unclaimed, and will share this `Code`. |
| `7` | XYZ | `HYPERLIQUID` | Hyperliquid | Perpetual DEX | HIP-3 builder-deployed DEX. Matches the `xyz:`-prefixed perps on real-world assets, a set disjoint from ID `1`'s native perps. Shares ID `1`'s `Code`. The other builder DEXes at this venue are separate matching engines; IDs `11` and `12` claim two of them and the rest are unclaimed; see below. |
| `8` | Binance Spot | `BINANCE` | Binance | Spot | The spot matching engine at the venue that holds ID `6`. Different order-matching rules. Shares ID `6`'s `Code`. Read through a second interface under ID `10`. |
| `9` | Binance Coin-Margined Futures | `BINANCE` | Binance | Perpetual Futures, Dated Futures | The venue's own `futuresType` for this engine is `COIN_MARGINED`. Matches an instrument set disjoint from ID `6`'s; see below. Shares ID `6`'s `Code`. |
| `10` | Binance Spot, JSON Interface | `BINANCE` | Binance | Spot | The engine that holds ID `8`, read through its keyless JSON interface. A second interface, not a second engine; see below. Shares ID `6`'s `Code`. |
| `11` | EntropyIO | `HYPERLIQUID` | Hyperliquid | Perpetual DEX | HIP-3 builder-deployed DEX. Matches the `io:`-prefixed perps, a set disjoint from ID `1`'s native perps and from the sets of IDs `7` and `12`. Shares ID `1`'s `Code`. See below. |
| `12` | Paragon | `HYPERLIQUID` | Hyperliquid | Perpetual DEX | HIP-3 builder-deployed DEX. Matches the `para:`-prefixed perps, a set disjoint from ID `1`'s native perps and from the sets of IDs `7` and `11`. Shares ID `1`'s `Code`. See below. |
| `13` | Hyperliquid Spot | `HYPERLIQUID` | Hyperliquid | Spot | The spot matching engine at the venue that holds ID `1`. Different order-matching rules. Shares ID `1`'s `Code`. See below. |
| `14` | Blocksize Aggregated Bid/Ask | `BLOCKSIZE` | Blocksize | Aggregated Book | An aggregated book that two or more matching engines feed. Not a matching engine. See below. |
| `15` | Blocksize Real-Time VWAP | `BLOCKSIZE` | Blocksize | Aggregated Trades | The trades of two or more matching engines, combined into a midpoint method `5` price. Not a matching engine. See below. |
| `16` | Blocksize Aggregated DEX Book | `BLOCKSIZE` | Blocksize | Aggregated Book | An aggregated book that the books of two or more decentralized exchanges feed, for midpoint method `6`. Not a matching engine. See below. |

`Code` is the machine-readable short name **for the venue**. It matches the `Venue` column and takes the same name TradingView uses. Uppercase, never an abbreviation, each space and hyphen a single underscore. For an aggregated book or aggregated trades, `Code` is the short name for the provider.

**Several matching engines at one venue share a `Code`.** It names the venue, not the engine, so `Code` alone cannot key an engine: `Source ID` is the engine key, and anything carrying `Code` as a stable identifier — a metric label value, a composed product identifier — needs `source_id` beside it to name an engine. `Name` is where a human reader tells two engines apart. `Source ID` is the key for an aggregated book or aggregated trades in the same way.

IDs `4` and `5` predate this rule and still carry engine-level Codes, `SETAI_FINANCIALS` and `SETAI_COMMODITIES`. They are left alone here: a `Code` already in use downstream cannot be changed without coordinating with whoever carries it.

Downstream systems already carry these values, so this column documents what exists rather than introducing anything new. This registry is the authority for it; any table of these values held elsewhere is a [registry mirror](../GLOSSARY.md) and is derived, never authoritative.

`Venue` is the external exchange or market operator running the engine, as [GLOSSARY.md](../GLOSSARY.md) defines it. For an aggregated book or aggregated trades, this column names the provider instead. It is recorded separately from `Name` so that several engines at one venue are legible as such, which is the case the `Name` column alone cannot show.

Name the venue as TradingView does, where TradingView lists it. Its [data coverage list](https://www.tradingview.com/data-coverage/) is the reference. That is one fewer name for a subscriber to map. This governs `Venue` and `Code`, which carry the same name. TradingView has one name per venue and distinguishes products in the symbol, so it cannot name a matching engine, and neither column tries to: `Source ID` and `Name` do that. If TradingView does not list the provider of an aggregated book or aggregated trades, use the name that the provider uses for itself.

Note that `Venue` is deliberately not `Operator`. The glossary reserves **Operator** for the person or organization running a *publisher*, which is a different question from which exchange runs the engine, and one this registry does not currently record.

`Name` on IDs `1` through `3` predates the rule that an ID names an engine, and each is currently the venue's name because each venue published one engine when its ID was assigned. Those names stand, because assigned rows are stable. A new row names the **engine**, the aggregated book or the aggregated trades, and not the venue. Where a venue runs more than one engine each engine takes its own row and its own `Name`, sharing the venue's uppercase `Code`.

### ID `3` carries two engines

Source ID `3` is currently stamped on four Kalshi feeds: crypto perpetuals on top-of-book and market-by-price, and sports event markets on top-of-book and market-by-price. Perpetual futures settled by funding and binary or scalar event contracts are different sets of order-matching rules, so by the rule above they are two matching engines and want two IDs.

Splitting them assigns a new ID to one engine and changes what that engine's publisher stamps, so it is a deployment change rather than a registry edit, and this row records the current state rather than pre-empting it. The registry moves first when it happens, per the codename and re-registration sequencing in [GLOSSARY.md](../GLOSSARY.md). Until then a subscriber MUST NOT infer which of the two engines a message came from out of `Source ID` alone; distinguishing them is a deployment concern, out of scope here, exactly as group and port assignment is.

### ID `6` is one of a venue's four matching engines

Binance runs at least four: spot, USD-margined futures, coin-margined futures, options. Spot runs on a separate stack under different order-matching rules and separate rate limits, and offers a binary SBE market data interface where the USD-margined stack is JSON only. The two futures engines share a deployment; see ID `9`. Four engines, four Source IDs, one shared `Code`. This claims the USD-margined engine. ID `8` claims spot. ID `9` claims coin-margined futures. Options are unclaimed rather than overlooked.

The `Name` is not "Perpetual". This engine also matches dated quarterly and weekly futures, and a Source ID names the matching engine rather than the subset a publisher chooses to carry. "USD-Margined" expands the venue's own machine-readable `futuresType` of `U_MARGINED`, and names the coin-margined engine for free.

The operator of record is Nest Exchange Limited, licensed in the Abu Dhabi Global Market as a Recognised Investment Exchange for derivatives since 5 January 2026. `Venue` carries `Binance` because that is the name the market uses.

### IDs `4` and `5` are one venue's two platforms

These two engines report the **same** order-matching algorithm, so differing rules — the first half of the rule above — does not separate them. They are distinct under the second half: they match independently of each other over disjoint sets of instruments, and the venue treats that boundary as durable rather than as a shard it can rebalance, versioning each platform's interface separately and running each on its own trading calendar.

Recorded because it is the first assignment resting on the second half of the rule rather than the first. [GLOSSARY.md](../GLOSSARY.md) `1.3.0` widened the definition to cover it, and this assignment is the case that prompted the widening.

### ID `7` is a second engine at an already-registered venue

Hyperliquid matches its own native perps on the engine that holds ID `1`. It also hosts HIP-3 builder-deployed DEXes. A builder deploys a perp DEX on the venue, and lists its own instruments under its own name prefix. `XYZ` is one such DEX.

The order-matching rules are the venue's in both cases, so the first half of the rule above does not separate the two. They are distinct under the second half: they match independently over disjoint instrument sets. On 17 September 2026 the venue API listed 234 bare-symbol native perps and 122 `xyz:`-prefixed perps on real-world assets: equities, metals, currencies, indices and commodities. No instrument appeared in both sets.

The boundary is durable rather than a capacity shard the venue can rebalance. The builder holds its own deployer keys for this engine, and controls asset registration, the oracle updater, trading halts, margin tables and funding multipliers for its own instrument set alone. The venue publishes each builder DEX with its own such controls, so an instrument does not cross between the two engines. Several of those controls are microstructure parameters, which [GLOSSARY.md](../GLOSSARY.md) places under the first half of the rule; they are recorded here as evidence that the instrument-set boundary is durable, not as a claim that the two engines match by different rules. The assignment rests on the second half alone.

This is the same basis as IDs `4` and `5`, which this document records as the first assignment resting on the second half of the rule. [GLOSSARY.md](../GLOSSARY.md) `1.3.0` already counts each HIP-3 builder DEX as an engine of its own, so the definition needs no change; its worked example named a fixed total that this assignment outgrows, corrected in glossary `1.3.1`.

**The set of engines at this venue is open.** On 17 September 2026 the venue API listed ten builder DEXes. This row claims one of them. The other nine are separate matching engines, as are HIP-4 prediction markets, and each is unclaimed rather than overlooked. No ID is reserved for them here: each takes the next unused ID when a publisher is ready, exactly as this one did. The count grows whenever a builder deploys, which is the open set the Source ID definition above describes. IDs `11` and `12` later claimed two more on the same basis.

Until the ID `1` publishers filter, the two IDs overlap rather than partition: an `xyz:` instrument is on the wire under ID `1` and under ID `7` at the same time. For as long as that holds, a subscriber MUST NOT treat ID `1` as native-only, and MUST expect the `xyz:` instruments under either ID. This is the counterpart to ID `3`'s rule above, and it lifts when those publishers filter, not when this row merges.

`Name` is `XYZ`, which is the builder name the venue itself publishes. It is not a codename, so it needs no later retirement.

### ID `8` is the spot engine at the venue that holds ID `6`

This is the second of that venue's four matching engines to be claimed. The ID `6` section lists all four. This ID is distinct from ID `6` under the **first** half of the engine rule: the order-matching rules differ. The spot engine matches an exchange of two assets, and settles it at the match. The USD-margined engine matches margined contracts, with funding payments and liquidation. The two run on separate stacks under separate rate limits, and spot offers a binary SBE market data interface where the USD-margined stack is JSON only.

The assignment does **not** rest on the second half of the rule. The engines can expose the same symbol strings: `BTCUSDT` names a spot pair on one engine and a perpetual contract on the other. These are different instruments even though they use the same symbol, so a symbol cannot establish whether the instrument sets are disjoint; `Source ID` remains the engine key.

`Name` is `Binance Spot`. It says spot and nothing narrower, because the engine matches every spot pair whatever the quote asset. On 18 September 2026 the venue listed 1,368 pairs in the `TRADING` state, against 566 instruments on the engine that holds ID `6`. `Code` is `BINANCE`, which ID `6` already carries, under the rule that a `Code` names the venue.

A publisher stamps this ID. The registry assigned the ID before a publisher needed it, so that the number was fixed first. Which instruments a publisher carries under it is a deployment concern and out of scope here, exactly as group and port assignment is.

### ID `9` is the coin-margined futures engine at the venue that holds IDs `6` and `8`

This ID is distinct from ID `6` under the **second** half of the engine rule alone: the two engines match independently over disjoint instrument sets.

The boundary is durable. A coin-margined contract is margined and settled in its base asset, and a USD-margined contract in its quote asset. These contract terms fix which set an instrument is in, so no instrument crosses between them. They are evidence of the boundary, not different order-matching rules, as with the ID `7` controls. The venue also versions the two interfaces separately, and labels each engine on the wire with its `futuresType`. Both engines trade continuously, so a trading calendar or session lifecycle does not separate them.

The two engines share gateways, a book update ID counter and a REST rate limit. That is the shape of the deployment, which [GLOSSARY.md](../GLOSSARY.md) says not to read. IDs `1` and `7` are the precedent. No DoubleZero Edge feed carries the counter, and an order on one engine cannot change a book on the other, so a message from one engine tells a subscriber nothing about the other.

`Name` expands the venue's `futuresType` of `COIN_MARGINED`, as ID `6`'s `Name` expands `U_MARGINED`. `Code` is `BINANCE`.

No publisher stamps this ID today. Which instruments a publisher carries under it is a deployment concern and out of scope here.

### ID `10` is the engine that holds ID `8`, read through a second interface

This ID is not a second engine. It names the spot engine that holds ID `8`, read through the venue's JSON market data interface, which needs no credential. ID `8`'s publishers read the binary SBE interface, which needs a key that the venue can revoke. This is the case the exception for a second interface exists for.

The two interfaces differ in the fields that a subscriber orders quotes on. The JSON best bid and offer carries no time, so a quote under this ID has `Source Timestamp` `0`. It carries the venue's book update counter, which a publisher writes as `Venue Update ID` (top-of-book `3.2.0`). The SBE best bid and offer carries a time in microseconds. Quotes under the two IDs therefore cannot be ordered against each other by `Source Timestamp`, and a subscriber that dedupes by `Source ID` would mix the two interfaces' limitations under one number.

The instruments are the same. An instrument under this ID and one under ID `8` with the same `Symbol` are the same instrument, and their books are the same book.

`Name` is `Binance Spot, JSON Interface`: ID `8`'s `Name` and the interface. `Code` is `BINANCE`.

No publisher stamps this ID today. Which instruments a publisher carries under it is a deployment concern and out of scope here.

### IDs `11` and `12` are two more builder DEXes at the venue that holds IDs `1` and `7`

These rest on the same basis as ID `7`, set out in its section above. Each is a HIP-3 builder-deployed DEX at Hyperliquid. Its order-matching rules are the venue's, so the first half of the engine rule does not separate it from IDs `1` or `7`. Under the second half, it matches independently over its own instrument set. Its builder holds its own deployer keys and controls asset registration, the oracle updater, trading halts, margin tables and funding multipliers for that set alone.

On 17 November 2026 the venue API listed ten builder DEXes. Each count below gives the listed perps and the live perps. A listed perp that is not live is delisted.
- `io` listed 24 `io:`-prefixed perps, 16 of them live, mostly on equities;
- `para` listed 40 `para:`-prefixed perps, 33 of them live, on equities, exchange-traded funds, interest rates and crypto market indices;
- the native engine listed 235 bare-symbol perps, 179 of them live;
- `xyz` (ID `7`) listed 145 `xyz:`-prefixed perps, 122 of them live.

Each builder DEX puts its own prefix on its instruments, and native perps carry no prefix. So no instrument appears in more than one of the four sets.

**Two instruments can share an underlying and still be separate instruments.** Several builder DEXes list instruments on the same underlying: `io:NVDA` and `xyz:NVDA` are both perps on one equity. They are separate instruments with separate books, prices, funding and oracles, matched by separate engines. Each has its own `Instrument ID`. Each also has its own `Source ID` when a publisher stamps ID `11` or `12`. A subscriber MUST NOT treat two such instruments as one book because their underlying matches.

Until the ID `1` publishers filter, an `io:` or `para:` instrument is on the wire under ID `1`. For as long as that holds, a subscriber MUST expect those instruments under ID `1`. If a publisher starts to stamp ID `11` or `12` before the ID `1` publishers filter, these IDs overlap with ID `1` rather than partition, as ID `7` does. The instrument is then on the wire under ID `1` and under its own ID at the same time, and a subscriber MUST expect it under either ID. This lifts when the ID `1` publishers filter, not when these rows merge.

`Name` is the builder name the venue itself publishes for each DEX: `EntropyIO` for `io` and `Paragon` for `para`. Neither is a codename, so neither needs a later retirement. The other builder DEXes listed on that date remain unclaimed rather than overlooked, as ID `7`'s section describes.

No publisher stamps these IDs today. Which instruments a publisher carries under each is a deployment concern and out of scope here.

### ID `13` is the spot engine at the venue that holds IDs `1`, `7`, `11` and `12`

This ID is distinct from ID `1` under the **first** half of the engine rule: the order-matching rules differ. The spot engine matches an exchange of two tokens, and settles it at the match. The engine that holds ID `1` matches margined perpetual contracts, with funding payments and liquidation. IDs `7`, `11` and `12` also match perpetual contracts, so the same rule separates this ID from them. This is the same basis as ID `8`, the spot engine at the venue that holds ID `6`.

The assignment does **not** rest on the second half of the rule. A spot pair and a perpetual contract can have the same base token: the venue lists the pair of HYPE against USDC as `@107`, and the perpetual contract on HYPE as `HYPE`. They are different instruments with separate books, matched by separate engines. Each has its own `Instrument ID`, and its own `Source ID` when a publisher stamps ID `13`.

On 1 December 2026 the venue API listed 359 spot pairs over 523 tokens. 342 pairs had the quote token USDC, 11 had USDH, 5 had USDT0 and 1 had USDE. 123 pairs had traded volume in the previous 24 hours. On the same date the engine that holds ID `1` listed 235 bare-symbol perps, 179 of them live.

`Name` is `Hyperliquid Spot`. It says spot and nothing narrower, because the engine matches every spot pair whatever the quote token. `Code` is `HYPERLIQUID`, which ID `1` already carries, under the rule that a `Code` names the venue.

No publisher stamps a spot pair under ID `1`, so this ID does not overlap with ID `1`. No publisher stamps this ID today. Which instruments a publisher carries under it is a deployment concern and out of scope here.

### ID `14` is the Blocksize aggregated book

Two or more matching engines feed this aggregated book. The contributing matching engines are not named.

`Source Timestamp` is the Unix-nanosecond reading of Blocksize's system wall clock when the newest input quote for the instrument was received. When that timestamp is unavailable, `Source Timestamp` is `0`.

### ID `15` is the Blocksize Real-Time VWAP

Blocksize combines the trades of two or more spot matching engines into one VWAP for each instrument. Every price under this ID uses midpoint method `5`. The engines are at centralized and decentralized exchanges. Blocksize does not name them. Blocksize describes the method in its [Real-Time VWAP Methodology](https://blocksize.info/market-data/methodology/real-time-vwap/). This section does not state the thresholds of the filters or of the window.

- **Admitted trades.** A trade with the base asset and the quote asset of the instrument. Blocksize also admits a trade against a stand-in for the quote asset. For USD, the stand-ins are USDT, USDC, USDG and USDON. Blocksize admits a trade in a wrapped asset, such as WETH or WBTC, as a trade in the asset that it wraps.
- **Conversion.** Blocksize converts the price of a USDT, USDC or USDG trade to USD with its own VWAP of that asset against USD. It does not convert the price of a USDON trade or of a trade in a wrapped asset.
- **Trades left out.** A price filter leaves out a trade with a price far from the mean price of the trades in the window. An exchange filter then leaves out all trades of one engine when the VWAP of that engine is far from the VWAP of the others. The exchange filter does not run when fewer than three engines have trades in the window, or when it finds more than one such engine. Neither filter runs when the window has too few trades or too little volume. The price then uses every admitted trade in the window.
- **Window.** The price uses the newest admitted trades. Blocksize drops the oldest trade from the window while the window still has the minimum number of trades and the minimum volume. The window also has a maximum age and a maximum number of trades. So the length of the window changes from message to message, and `Window` states it for each price. "The trades in the window" means the trades that the price uses, and `Volume` is the sum of their quantities.
- **Window length.** `Window` is the smallest whole number of milliseconds for which the interval holds every trade that the price uses. It is at least `1`, also when the trades span less than 1 ms.
- **Carry-over.** Blocksize computes a price only when it receives a trade for the instrument, and the publisher sends each price once. It does not send a price again without a new trade. So `Volume` is never `0`, and the publisher does not set the `synthetic` bit.
- **Input Timestamp** is the latest venue timestamp among the trades that the price uses. The engines do not share one clock, so a subscriber cannot check the window against the venue timestamps of the trades. The publisher does not send a price without that timestamp.
- **InstrumentDefinition.** `Market Model` is `0` (Unknown), because the engines include CLOB and AMM engines. `Tick Size` is `0`.

### ID `16` is the Blocksize aggregated DEX book

Blocksize derives this aggregated book from the books of two or more matching engines at decentralized exchanges on several chains. Most of the engines are AMMs, and the state of an AMM pool is its book. Blocksize does not name the engines. Every price under this ID uses midpoint method `6`. This section does not state the thresholds of the bands or of the distance from the reference price.

- **Mids.** This section defines the mid of every book, as method `6` permits. Blocksize reads the mid of an AMM pool from the pool's state at the newest block that it processed for that chain. For most AMMs, the mid is the price that the state gives for a marginal trade. For some AMMs, the mid is the mean of the prices of a small trade in each direction, so the fees of the two trades almost cancel. For other AMMs, the mid is the price of a trade in one direction. That price includes the AMM's fee and the price impact of the trade. For some CLOBs, the mid is `(best_bid + best_ask) / 2`. One of them uses the price of the side that has orders when the book is one-sided. For other CLOBs, the mid is the price of a small market buy, or the mid that the venue publishes. A venue can publish the last trade price as its mid when its book is empty.
- **Quality Flags.** Bit 1 (one-sided) and bit 2 (crossed-or-locked) are always `0`. Blocksize does not report a one-sided or a crossed book.
- **Conversion.** The mid of a pool is in the pool's quote token. Blocksize converts it to the quote asset of the instrument with the [Blocksize Real-Time VWAP](#id-15-is-the-blocksize-real-time-vwap) of the quote token. If that VWAP is stale, or far from the CoinGecko price, Blocksize uses the CoinGecko price.
- **Weights.** The weight of a pool is its trading volume in USD over the previous 24 hours, from GeckoTerminal. If that volume is `0`, the weight is the pool's reserve in USD. Blocksize updates the weights once a day.
- **Books left out.** The price leaves out a pool with no weight. It leaves out a pool whose converted mid is far from the reference price of the base asset, which is the Blocksize Real-Time VWAP or the CoinGecko price. It leaves out a pool whose mid is outside both a fixed band and an adaptive band around the weighted median of recent pool mids. On an EVM chain, it leaves out a pool that Blocksize could not read at the current block.
- **Other chains.** Blocksize computes a price when a block arrives on any chain where the instrument has pools. A pool on another chain keeps its last mid until the next block on that chain.
- **Input Timestamp** is the Unix-nanosecond reading of Blocksize's system wall clock when it received the newest block whose pool state the price uses. For a CLOB, it is the time Blocksize read the mid. When that time is not available, the publisher does not send a price.
- **InstrumentDefinition.** `Market Model` is `0` (Unknown), because the engines include AMM and CLOB engines. `Tick Size` is `0`.

## Adding a New Source ID

To request a new Source ID, open a pull request against this file that:

1. Adds a row to the **Assigned Source IDs** table with the next unused ID in the production range.
2. For a matching engine: names the engine in `Name`, gives the venue's uppercase `Code`, names the exchange running it in `Venue`, and fills in `Kind` and (optionally) `Notes`. Where the venue already holds rows, the `Code` is the one those rows carry, where they agree; IDs `4` and `5` predate this rule and keep their engine-level Codes. For an aggregated book or aggregated trades: names the book or the trades in `Name`, names the provider in `Venue`, gives the provider's uppercase `Code`, and fills in `Kind` and (optionally) `Notes`. Where the provider already holds rows, the `Code` is the one those rows carry, where they agree.
3. States what makes the engine distinct from any already-registered engine at the same venue, where there is one. A second ID for an engine already registered states instead what its interface carries that the first does not, or the reverse, under the exception for a second interface. An ID for an aggregated book or aggregated trades states instead that two or more engines feed it, and adds the section that the exception requires.
4. Does not renumber, reorder, or remove existing rows.

## Versioning

This registry is a supplement with no wire format of its own. It carries no `Magic` and no `Schema Version`; the `u16` Source ID field it governs is defined by each feed spec. Its version tracks the assignment set, independently of every feed spec. See the [Versioning Policy](../VERSIONING.md) for the full scheme.

Assigning a new Source ID is an additive change and is therefore a **MINOR** release, as is adding a column to the assignment table or recording an exception to what a newly assigned ID can name. The meaning of an ID already assigned does not change. Editorial changes to the `Name`, `Code`, `Venue`, `Kind`, or `Notes` of an existing row, updates to the facts in the section of an existing ID, and editorial changes to this document's prose, are **PATCH** releases.

Because assigned IDs are stable and MUST NOT be renumbered, reordered, removed, or reused, this registry has no mechanism by which a MAJOR release could arise. A subscriber pinned to any `1.x` version of this registry will find that every ID it knows still names the same matching engine, aggregated book or aggregated trades; the set of instruments a publisher stamps with it is a deployment concern and may be corrected. A later version adds IDs that it has not seen, and can add rules for those IDs. Subscribers MUST treat an unrecognized Source ID as an unknown matching engine, aggregated book or aggregated trades rather than an error, exactly as if they were running against an older copy of this registry. An unrecognized ID can name an aggregated book, aggregated trades, or a second interface of an engine that the subscriber knows. A subscriber therefore SHOULD NOT add its quantities to the quantities under any other ID, and SHOULD NOT merge its messages with messages under any other ID, until it knows what the ID names. This is a SHOULD NOT because subscribers of an earlier version did not have the rule. When the subscriber knows what the ID names, the rules for that ID apply.

### Changes

**1.12.0** — extended the exception for an aggregated book to aggregated trades: the trades of two or more matching engines that a provider combines into one price on the midpoint feed. Such an ID is valid only with a trade method. Under it, "the trades in the window" of midpoint method `5` means the trades that the price uses, under the rules that the section for the ID states. Assigned Source ID `15` to `Blocksize Real-Time VWAP`, the first ID under the extension, and Source ID `16` to `Blocksize Aggregated DEX Book`, an aggregated book that the books of two or more decentralized exchanges feed, for midpoint method `6`. Added the section for each ID. The rules for the `Code`, `Venue` and `Name` columns and the compatibility paragraph now name aggregated trades too. No existing assignment changed.

**1.11.0** — assigned Source ID `14` to `Blocksize Aggregated Bid/Ask`, an aggregated book that two or more matching engines feed. It is the first ID under the exception for an aggregated book. Added the section for ID `14`, which states that the engines are not named and which clock gives `Source Timestamp`. No existing assignment changed.

**1.10.0** — recorded a second exception to the rule that an ID names a matching engine: an aggregated book holds an ID of its own, and `Venue` and `Code` name its provider. The provider does not have to name the engines that feed the book. A subscriber that adds quantities across Source IDs can count the same resting orders twice if it does not recognize such an ID, so this release tells it not to add quantities under an unrecognized ID. Added a stamping rule: a publisher that sends the messages of several engines side by side MUST stamp each message with the ID assigned to the engine and the interface that it came from. No assignment changed.

**1.9.0** — assigned Source ID `13` to the spot matching engine at Hyperliquid (`Hyperliquid Spot`). It shares ID `1`'s `Code`. Distinct from ID `1` under the first half of the engine rule, as ID `8` is from ID `6`: spot matches an exchange of two tokens settled at the match, and ID `1` matches margined perpetual contracts with funding and liquidation. No publisher stamps a spot pair under ID `1`, so the IDs do not overlap. Updated ID `1`'s row to point to the new ID. No existing assignment changed.

**1.8.0** — assigned Source ID `11` to the `io` builder DEX at Hyperliquid (`EntropyIO`) and ID `12` to the `para` builder DEX (`Paragon`). Both share ID `1`'s `Code`. Both are distinct from IDs `1` and `7` under the second half of the engine rule alone, as ID `7` is. Recorded that instruments on the same underlying at different builder DEXes are separate instruments. Recorded that `io:` and `para:` instruments are on the wire under ID `1` until its publishers filter, and that both IDs overlap with ID `1` if a publisher stamps them before then. Updated ID `1`'s and ID `7`'s rows, and ID `7`'s section, which recorded the other builder DEXes as unclaimed. No existing assignment changed.

**1.7.0** — assigned Source ID `10` to the spot engine at Binance that holds ID `8`, read through its keyless JSON interface. Recorded an exception to the rule that an ID names one engine: an engine holds a second ID where a publisher reads it through a second interface that differs in the fields a subscriber orders or deduplicates messages on. ID `10` is the only use. It shares ID `6`'s `Code`. ID `8`'s row points at it. No existing assignment changed.

**1.6.1** — editorial. The midpoint feed's `InstrumentDefinition` carries `Source ID` from midpoint `3.0.0`. No assignment changed.

**1.6.0** — assigned Source ID `9` to the coin-margined futures matching engine at Binance. It shares ID `6`'s `Code`. Distinct from ID `6` under the second half of the engine rule alone. Recorded that the two futures engines share a deployment, and corrected the ID `6` section, which said all four of the venue's engines run on separate stacks under separate rate limits. Updated ID `6`'s row, which recorded coin-margined futures as unclaimed.

**1.5.1** — editorial. ID `8`'s row and section said no publisher stamps the ID. A publisher stamps it at this release. The section records this. The row no longer records publisher status, because that status is a deployment concern. No assignment changed and no ID was renumbered.

**1.5.0** — assigned Source ID `8` to the spot matching engine at Binance. It is the second engine registered at that venue, so it shares ID `6`'s `Code` under the `1.3.0` rule. Distinct from ID `6` under the first half of the engine rule, which is the rules-differ test: spot matches an exchange of two assets settled at the match, and the USD-margined engine matches margined contracts with funding and liquidation. Stated that the assignment does not rest on the second half, because the two engines share symbol strings and their instrument sets are therefore not disjoint as strings. Updated ID `6`'s row and its section, which recorded spot as unclaimed. No publisher stamps ID `8` today.

**1.4.0** — assigned Source ID `7` to the `XYZ` HIP-3 builder-deployed matching engine at Hyperliquid. It is the second engine registered at that venue, so it shares ID `1`'s `Code` under the `1.3.0` rule. ID `1` is not redefined here: its publishers stamp it on the builder DEXes today, so its row records that current scope and notes that it narrows to the native perps once those publishers filter. That narrowing is a deployment change and a later release, per the sequencing ID `3` follows. Distinct from ID `1` under the second half of the engine rule: the same order-matching rules over a disjoint instrument set, which is the basis IDs `4` and `5` rest on. Recorded that this venue lists ten builder DEXes today, and that the other nine and HIP-4 prediction markets are unclaimed. Repaired two sentences that `1.3.0` left behind: a new engine at a known venue shares that venue's `Code` rather than taking its own, which this row is the first to exercise. Separated what an ID means from what a publisher stamps with it in the compatibility paragraph, which promised only the former but read as promising both. Stated that ID `1` and ID `7` overlap rather than partition until those publishers filter, and what a subscriber MUST do meanwhile, which is the counterpart to ID `3`'s rule. Brought the [VERSIONING.md](../VERSIONING.md) row for this registry current: it still read `1.2.0`, because neither `1.2.1` nor `1.3.0` updated it.

**1.3.0** — assigned Source ID `6` to the USD-margined futures matching engine at Binance, and made `Code` name the venue rather than the matching engine. Several engines at one venue now share a `Code`, so `Code` alone no longer keys an engine and `Source ID` is stated as the engine key. This supersedes `1.2.1`'s statement that `Code` names the matching engine and stays unique. IDs `4` and `5` keep their engine-level Codes, because a `Code` already carried downstream cannot be changed without coordination.

**1.2.1** — editorial. Name the venue as TradingView does. `Code` is unaffected, because TradingView cannot name a matching engine.

**1.2.0** — assigned Source IDs `4` (Setai Financials) and `5` (Setai Commodities), and conformed the Source ID definition above to [GLOSSARY.md](../GLOSSARY.md) `1.3.0`. Two IDs rather than one because they match independently over disjoint instrument sets against separately versioned interfaces, which is the case the glossary widening covers; they report the **same** order-matching algorithm, so the rules-differ test alone would not have separated them. Both carry `Venue` `Setai`, which is the case that column was added for. Stated the underscore rule for a multi-word `Code`.

**1.1.0** — added the `Code` and `Venue` columns, and retired the `Lashay` codename on ID `3` now that the venue has launched. Restated the Source ID definition to name the matching engine rather than the venue, matching the glossary, and to cover event messages and `InstrumentDefinition` rather than price messages alone. Recorded that ID `3` currently carries two matching engines and is due to split. No assignment changed and no ID was renumbered.

**1.0.1** — editorial. Renamed the *Assigned Sources* and *Adding a New Source* headings to name Source IDs rather than bare sources. No assignment changed.

**1.0.0** — first stable release. Covers Source IDs `1` (Hyperliquid), `2` (Phoenix), and `3` (then under the codename `Lashay`).
