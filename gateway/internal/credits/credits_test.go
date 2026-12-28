package credits

import "testing"

func TestPriceRoundsHalfUp(t *testing.T) {
	for _, c := range []struct{ ms, perHour, want int64 }{
		{3_600_000, 30 * Rupee, 30 * Rupee},
		{4200, 30 * Rupee, 35_000},
		{4200, 45 * Rupee, 52_500},
		{1, 30 * Rupee, 8},  // 8.33
		{1, 45 * Rupee, 13}, // 12.5
		{1, 1_800_000, 1},   // 0.5
		{1, 1_799_999, 0},   // just under
		{1_800_000, 45 * Rupee, 22_500_000},
	} {
		if got := Price(c.ms, c.perHour); got != c.want {
			t.Errorf("Price(%d, %d) = %d, want %d", c.ms, c.perHour, got, c.want)
		}
	}
}
