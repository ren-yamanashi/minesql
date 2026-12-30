package buffer

import (
	"testing"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/stretchr/testify/assert"
)

func TestLastRound(t *testing.T) {
	t.Run("最後の周を返す", func(t *testing.T) {
		// WHEN
		got := lastRound([]round{{}, {after: sample{lsn: 2}}})

		// THEN
		assert.Equal(t, round{after: sample{lsn: 2}}, got)
	})

	t.Run("周が無ければ止まる", func(t *testing.T) {
		// WHEN
		err := mysql.Try(func() { lastRound(nil) })

		// THEN
		assert.Error(t, err)
	})
}

func TestLimits(t *testing.T) {
	t.Run("非同期フラッシュの年齢の 8 / 7 と、見出しと末尾を足した余裕を返す", func(t *testing.T) {
		// WHEN
		c, margin := limits(sample{asyncAge: 700, margin: 992})

		// THEN
		assert.Equal(t, 800, c)
		assert.Equal(t, 1024, margin)
	})
}

func TestAge(t *testing.T) {
	t.Run("最も古い変更からの LSN の差を返す", func(t *testing.T) {
		// WHEN
		got := age(sample{lsn: 100, oldest: []int{30, 60}})

		// THEN
		assert.Equal(t, 70, got)
	})

	t.Run("ダーティーページが無ければ 0 を返す", func(t *testing.T) {
		// WHEN
		got := age(sample{lsn: 100})

		// THEN
		assert.Equal(t, 0, got)
	})
}

func TestPctLSN(t *testing.T) {
	t.Run("年齢が下限未満なら 0 を返す", func(t *testing.T) {
		// WHEN
		got := pctLSN(sampleOfAge(79), 200)

		// THEN
		assert.Equal(t, 0, got)
	})

	t.Run("I/O 容量の比は、割り算の端数を切り捨てる", func(t *testing.T) {
		// WHEN
		one, two := pctLSN(sampleOfAge(700), 199), pctLSN(sampleOfAge(700), 200)

		// THEN
		assert.Equal(t, 133, one)
		assert.Equal(t, 266, two)
	})
}

// sampleOfAge は、redo ログの年齢が age の状態を返す
func sampleOfAge(age int) sample {
	return sample{asyncAge: 700, lsn: age + 1, oldest: []int{1}}
}
