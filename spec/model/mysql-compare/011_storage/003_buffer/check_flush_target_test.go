package buffer

import "testing"

func TestTarget(t *testing.T) {
	metrics := func(pctDirty, pctLSN, pageRate, byAge int) sample {
		return sample{roundMetrics: roundMetrics{pctDirty: pctDirty, pctLSN: pctLSN, pageRate: pageRate, byAge: byAge}}
	}

	t.Run("大きい方の割合、平均、上限の 2 倍までの見積もりを平均する", func(t *testing.T) {
		// WHEN
		got := target(metrics(20, 50, 10, 1000))

		// THEN
		if got != (50+10+400)/3 {
			t.Errorf("target = %d, want %d", got, (50+10+400)/3)
		}
	})

	t.Run("割合によるページ数は、浮動小数の計算の端数を切り捨てる", func(t *testing.T) {
		// WHEN
		got := target(metrics(0, 114, 100, 71))

		// THEN
		if got != (113+100+71)/3 {
			t.Errorf("target = %d, want %d", got, (113+100+71)/3)
		}
	})

	t.Run("I/O 容量の上限を超えない", func(t *testing.T) {
		// WHEN
		got := target(metrics(100, 0, 900, 0))

		// THEN
		if got != ioCapacityMax {
			t.Errorf("target = %d, want %d", got, ioCapacityMax)
		}
	})
}

func TestBetween(t *testing.T) {
	t.Run("2 つの値の順によらず、前後に 1 までの差を許す", func(t *testing.T) {
		for value, want := range map[int]bool{1: false, 2: true, 6: true, 7: false} {
			// WHEN
			got := between(value, 5, 3)

			// THEN
			if got != want {
				t.Errorf("between(%d, 5, 3) = %v, want %v", value, got, want)
			}
		}
	})
}

func TestAgedPages(t *testing.T) {
	t.Run("最も古い変更から、3 周で進む LSN までのページを数える", func(t *testing.T) {
		// WHEN
		got, none := agedPages(sample{oldest: []int{10, 40, 41}}, 10), agedPages(sample{}, 10)

		// THEN
		if got != 2 || none != 0 {
			t.Errorf("agedPages = %d, %d, want 2, 0", got, none)
		}
	})
}
