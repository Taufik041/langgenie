package admin

import "testing"

func TestMicro(t *testing.T) {
	for in, want := range map[string]int64{"500": 500_000_000, "0.01": 10_000, "-12.5": -12_500_000, "0.000001": 1} {
		if got, err := micro(in); got != want || err != nil {
			t.Errorf("micro(%q) = %d, %v", in, got, err)
		}
	}
	for _, in := range []string{"", "ten", "0", "0.0000001", "1e30", "NaN"} {
		if got, err := micro(in); err == nil {
			t.Errorf("micro(%q) = %d", in, got)
		}
	}
}
