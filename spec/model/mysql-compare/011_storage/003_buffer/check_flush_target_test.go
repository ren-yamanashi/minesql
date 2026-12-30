package buffer

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTarget(t *testing.T) {
	t.Run("大きい方の割合、平均、上限の 2 倍までの見積もりを平均する", func(t *testing.T) {
		// WHEN
		got := target(sample{roundMetrics: roundMetrics{pctDirty: 20, pctLSN: 50, pageRate: 10, byAge: 1000}})

		// THEN
		assert.Equal(t, (50+10+400)/3, got)
	})

	t.Run("割合によるページ数は、浮動小数の計算の端数を切り捨てる", func(t *testing.T) {
		// WHEN
		got := target(sample{roundMetrics: roundMetrics{pctLSN: 114, pageRate: 100, byAge: 71}})

		// THEN
		assert.Equal(t, (113+100+71)/3, got)
	})

	t.Run("I/O 容量の上限を超えない", func(t *testing.T) {
		// WHEN
		got := target(sample{roundMetrics: roundMetrics{pctDirty: 100, pageRate: 900}})

		// THEN
		assert.Equal(t, ioCapacityMax, got)
	})
}

func TestBetween(t *testing.T) {
	t.Run("2 つの値の順によらず、前後に 1 までの差を許す", func(t *testing.T) {
		for value, want := range map[int]bool{1: false, 2: true, 6: true, 7: false} {
			// WHEN
			got := between(value, 5, 3)

			// THEN
			assert.Equal(t, want, got, "value = %d", value)
		}
	})
}

func TestAgedPages(t *testing.T) {
	t.Run("最も古い変更から、3 周で進む LSN までのページを数える", func(t *testing.T) {
		// WHEN
		got := agedPages(sample{oldest: []int{10, 40, 41}}, 10)

		// THEN
		assert.Equal(t, 2, got)
	})

	t.Run("ダーティーページが無ければ 0 を返す", func(t *testing.T) {
		// WHEN
		got := agedPages(sample{}, 10)

		// THEN
		assert.Equal(t, 0, got)
	})
}
