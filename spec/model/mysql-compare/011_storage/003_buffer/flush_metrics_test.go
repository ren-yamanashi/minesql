package buffer

import (
	"testing"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
)

func TestLimits(t *testing.T) {
	t.Run("非同期フラッシュの年齢の 8 / 7 と、見出しと末尾を足した余裕を返す", func(t *testing.T) {
		// WHEN
		c, margin := limits(sample{asyncAge: 700, margin: 992})

		// THEN
		if c != 800 || margin != 1024 {
			t.Errorf("limits = %d, %d, want 800, 1024", c, margin)
		}
	})
}

func TestAge(t *testing.T) {
	t.Run("最も古い変更からの LSN の差を返し、ダーティーページが無ければ 0 を返す", func(t *testing.T) {
		// WHEN
		got, none := age(sample{lsn: 100, oldest: []int{30, 60}}), age(sample{lsn: 100})

		// THEN
		if got != 70 || none != 0 {
			t.Errorf("age = %d, %d, want 70, 0", got, none)
		}
	})
}

func TestPctLSN(t *testing.T) {
	at := func(age int) sample { return sample{asyncAge: 700, lsn: age + 1, oldest: []int{1}} }

	t.Run("年齢が下限未満なら 0 を返す", func(t *testing.T) {
		// WHEN
		got := pctLSN(at(79), 200)

		// THEN
		if got != 0 {
			t.Errorf("pctLSN = %d, want 0", got)
		}
	})

	t.Run("I/O 容量の比は、割り算の端数を切り捨てる", func(t *testing.T) {
		// WHEN
		one, two := pctLSN(at(700), 199), pctLSN(at(700), 200)

		// THEN
		if one != 133 || two != 266 {
			t.Errorf("pctLSN = %d, %d, want 133, 266", one, two)
		}
	})
}

func TestLastRound(t *testing.T) {
	t.Run("最後の周を返し、周が無ければ止まる", func(t *testing.T) {
		// WHEN
		got := lastRound([]round{{}, {after: sample{lsn: 2}}})
		err := mysql.Try(func() { lastRound(nil) })

		// THEN
		if got.after.lsn != 2 || err == nil {
			t.Errorf("lastRound = %+v, err = %v, want the last round and an error", got, err)
		}
	})
}
