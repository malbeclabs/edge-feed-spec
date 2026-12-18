package engine

import "testing"

func TestDeclarationsSet(t *testing.T) {
	var d Declarations
	if d.Any() || d.Covers(0, 0) {
		t.Fatal("the zero value must name no pair")
	}
	if err := d.Set("1:7, *:9"); err != nil {
		t.Fatal(err)
	}
	if err := d.Set("3:*"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		ch   uint8
		src  uint16
		want bool
	}{
		{1, 7, true}, {2, 7, false}, {1, 8, false},
		{0, 9, true}, {255, 9, true},
		{3, 0, true}, {3, 65535, true}, {4, 1, false},
	} {
		if got := d.Covers(tc.ch, tc.src); got != tc.want {
			t.Errorf("Covers(%d, %d) = %v, want %v", tc.ch, tc.src, got, tc.want)
		}
	}
	if got, want := d.String(), "1:7,*:9,3:*"; got != want {
		t.Errorf("String() = %q, want %q", got, want)
	}
	if !d.CoversChannel(4) || !d.CoversChannel(1) {
		t.Error("*:9 names every channel")
	}

	var empty Declarations
	if err := empty.Set(" "); err != nil || empty.Any() {
		t.Errorf("an empty value: err %v, Any() %v; want no error and no pair", err, empty.Any())
	}
	var all Declarations
	if err := all.Set("*"); err != nil || !all.Covers(200, 4000) {
		t.Errorf("a bare *: err %v; want every pair", err)
	}
	var one Declarations
	if err := one.Set("1:7"); err != nil || one.CoversChannel(2) || !one.CoversChannel(1) {
		t.Errorf("1:7: err %v; want channel 1 only", err)
	}
	for _, bad := range []string{"1", "x:1", "256:1", "1:65536", "-1:1", "1 :7", "1: 7", "1:7,,2:7", "**"} {
		var b Declarations
		if err := b.Set(bad); err == nil {
			t.Errorf("Set(%q) accepted a malformed item", bad)
		}
	}
}
