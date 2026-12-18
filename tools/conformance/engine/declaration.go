package engine

import (
	"fmt"
	"strconv"
	"strings"
)

// Declarations is the set of (channel, Source ID) pairs that a publisher's feed
// documentation names in one declaration. market-by-order/spec.md has two
// declarations of this kind: OrderReduce (0x15 OrderReduce) and queue position
// (Queue Position). The wire does not carry them, so the operator gives them to
// the tool with a flag.
//
// The zero value names no pair. It implements flag.Value. The flag value is a
// comma-separated list of items. An item is CHANNEL:SOURCE_ID, and either half
// can be "*" for every value. A bare "*" is "*:*". Spaces around an item are
// ignored, and a space inside an item is an error. An empty value names no pair,
// so that a deployment can pass an empty variable. The flag can be given more
// than once.
type Declarations struct {
	items []declaration
}

// declaration is one CHANNEL:SOURCE_ID item. A nil half is "*".
type declaration struct {
	channel  *uint8
	sourceID *uint16
}

// Any reports whether the declaration names at least one pair.
func (d Declarations) Any() bool { return len(d.items) > 0 }

// CoversChannel reports whether the declaration names channel ch with at least
// one Source ID.
func (d Declarations) CoversChannel(ch uint8) bool {
	for _, it := range d.items {
		if it.channel == nil || *it.channel == ch {
			return true
		}
	}
	return false
}

// Covers reports whether the declaration names (channel ch, Source ID src).
func (d Declarations) Covers(ch uint8, src uint16) bool {
	for _, it := range d.items {
		if (it.channel == nil || *it.channel == ch) && (it.sourceID == nil || *it.sourceID == src) {
			return true
		}
	}
	return false
}

// String gives the items in the form Set reads.
func (d *Declarations) String() string {
	if d == nil {
		return ""
	}
	parts := make([]string, 0, len(d.items))
	for _, it := range d.items {
		ch, src := "*", "*"
		if it.channel != nil {
			ch = strconv.Itoa(int(*it.channel))
		}
		if it.sourceID != nil {
			src = strconv.Itoa(int(*it.sourceID))
		}
		parts = append(parts, ch+":"+src)
	}
	return strings.Join(parts, ",")
}

// Set adds the items of one flag value.
func (d *Declarations) Set(s string) error {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	for _, item := range strings.Split(s, ",") {
		item = strings.TrimSpace(item)
		if item == "*" {
			item = "*:*"
		}
		chStr, srcStr, ok := strings.Cut(item, ":")
		if !ok {
			return fmt.Errorf("%q: want CHANNEL:SOURCE_ID (for example 1:7), with * in either half for every value, or a bare * for every pair", item)
		}
		var it declaration
		if chStr != "*" {
			v, err := strconv.ParseUint(chStr, 10, 8)
			if err != nil {
				return fmt.Errorf("%q: Channel ID must be 0-255 or *", item)
			}
			c := uint8(v)
			it.channel = &c
		}
		if srcStr != "*" {
			v, err := strconv.ParseUint(srcStr, 10, 16)
			if err != nil {
				return fmt.Errorf("%q: Source ID must be 0-65535 or *", item)
			}
			src := uint16(v)
			it.sourceID = &src
		}
		d.items = append(d.items, it)
	}
	return nil
}
