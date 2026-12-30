package buffer

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// checkFlushTarget は、ページクリーナーが 1 周ごとに決める目標のページ数を、内部の値の計測 (INNODB_METRICS) から計算し直して比べる
func checkFlushTarget(m *mysql.Server, r *report.Report) {
	s := m.Restart(flushConf.With(mysql.Conf{"innodb_flushing_avg_loops": "5"}))
	checkLowAge(m, r, s)
	// 状態と計測値は別々の SQL で読むので、読む間の変更で外れうる
	r.Twice(func() { checkSteady(m, r, s) })
	checkAverage(m, r, s)
	s.Close()
}

// target は、計測値から決まる、通常の周の目標のページ数を返す
func target(at sample) int {
	// MySQL は浮動小数で割ってから切り捨てるので、割合が 114 なら 114 ページでなく 113 ページになる
	byRatio := int(ioCapacity * (float64(max(at.pctDirty, at.pctLSN)) / 100))
	return min((byRatio+at.pageRate+min(at.byAge, ioCapacityMax*2))/3, ioCapacityMax)
}

// between は、value が a と b の間 (前後に 1 までの差を許す) にあるかを返す
func between(value, a, b int) bool {
	return min(a, b)-1 <= value && value <= max(a, b)+1
}

// addRounds は、どの周でも ok が成り立つかを比べた結果を足す
func addRounds(r *report.Report, items []string, operation, expected string, rounds []round, ok func(round) bool, example func(round) string) {
	failed := filter(rounds, func(x round) bool { return !ok(x) })
	shown := fmt.Sprintf("%d 周のうち %d 周で一致", len(rounds), len(rounds)-len(failed))
	if len(rounds) > 0 {
		from := rounds
		if len(failed) > 0 {
			from = failed
		}
		shown += "。例: " + example(from[len(from)/2])
	}
	r.Add(items, operation, expected, shown, len(rounds) > 0 && len(failed) == 0)
}

func dirtyRatioPct(at sample) float64 {
	return float64(len(at.oldest)) * 100 / float64(at.pages+1) * 100 / 91
}

// agedPages は、lsnRate の速さで 3 周のうちに書き出すダーティーページの数を返す
func agedPages(at sample, lsnRate int) int {
	return count(at.oldest, func(lsn int) bool { return lsn <= at.oldest[0]+lsnRate*3 })
}

func checkSteady(m *mysql.Server, r *report.Report, s *mysql.Session) {
	// ダーティーページと redo ログの年齢をまとめて増やしてから、1 行ずつの UPDATE を続ける
	raiseAge(s)
	l := startLoad(m, 33001, 300, 0.05)
	seen := collect(s, 14*time.Second)
	l.finish()
	// 同期フラッシュの周は別の計算をするので checkFlushSwitches で比べる
	rounds := filter(seen, func(x round) bool {
		return x.before.sync == x.after.sync && x.before.requested != x.after.requested
	})
	how := fmt.Sprintf("`innodb_io_capacity` %d、上限 %d で UPDATE を続け、1 周ごとに `INNODB_METRICS` の ", ioCapacity, ioCapacityMax)
	addRounds(r, []string{"rules.flush-target", "rules.flush-target-cap", "rules.flush-ratio"},
		how+"buffer_flush_* を読んで目標 (`n_to_flush_requested`) を計算し直す", "計算した値と同じ",
		rounds, func(x round) bool { return x.after.requested == target(x.after) },
		func(x round) string {
			return fmt.Sprintf("割合 %d、平均 %d、見積もり %d → 計算 %d、実際 %d",
				max(x.after.pctDirty, x.after.pctLSN), x.after.pageRate, x.after.byAge, target(x.after), x.after.requested)
		})
	addRounds(r, []string{"rules.dirty-ratio#otherwise", "rules.dirty-page-rate"},
		how+"`pct_for_dirty` を、ダーティーページの数から計算した値と比べる", "周の直前と直後の状態から計算した値の間",
		rounds, func(x round) bool {
			return between(x.after.pctDirty, int(dirtyRatioPct(x.before)), int(dirtyRatioPct(x.after)))
		},
		func(x round) string {
			return fmt.Sprintf("計算 %.2f〜%.2f、実際 %d", dirtyRatioPct(x.before), dirtyRatioPct(x.after), x.after.pctDirty)
		})
	addRounds(r, []string{"rules.redo-ratio"},
		how+"`pct_for_lsn` を、LSN と `OLDEST_MODIFICATION` の最小の値から計算した値と比べる (C と M は `log_max_modified_age_async` と `log_concurrency_margin` から出す)",
		"周の直前と直後の状態から計算した値の間",
		filter(rounds, func(x round) bool { return len(x.before.oldest) > 0 && len(x.after.oldest) > 0 && x.after.pctLSN > 0 }),
		func(x round) bool {
			return between(x.after.pctLSN, pctLSN(x.before, ioCapacityMax), pctLSN(x.after, ioCapacityMax))
		},
		func(x round) string {
			return fmt.Sprintf("年齢 %d から計算 %d〜%d、実際 %d", age(x.after), pctLSN(x.before, ioCapacityMax), pctLSN(x.after, ioCapacityMax), x.after.pctLSN)
		})
	estimate := func(at sample, lsnRate int) int { return max(min(agedPages(at, lsnRate), ioCapacityMax*12)/3, 1) }
	addRounds(r, []string{"rules.lsn-estimate"},
		how+"`n_to_flush_by_age` を、`OLDEST_MODIFICATION` が最小の値 + `lsn_avg_rate` × 3 以下のブロックの数から計算した値と比べる",
		fmt.Sprintf("min(数, %d) / 3 で、周の直前と直後の状態から計算した値の間", ioCapacityMax*12),
		filter(rounds, func(x round) bool { return len(x.after.oldest) > 0 }),
		func(x round) bool {
			return between(x.after.byAge, estimate(x.before, x.after.lsnRate), estimate(x.after, x.after.lsnRate))
		},
		func(x round) string {
			return fmt.Sprintf("数えた値 %d〜%d、実際の見積もり %d", agedPages(x.before, x.before.lsnRate), agedPages(x.after, x.after.lsnRate), x.after.byAge)
		})
}

// checkLowAge は、年齢が下限未満の間の割合を比べる
func checkLowAge(m *mysql.Server, r *report.Report, s *mysql.Session) {
	l := startLoad(m, 30001, 60, 0.1)
	rounds := collect(s, 5*time.Second)
	l.finish()
	c, margin := limits(lastRound(rounds).after)
	oldest, ratios := 0, set[int]{}
	for _, x := range rounds {
		oldest = max(oldest, age(x.after))
		ratios[x.after.pctLSN] = true
	}
	r.Add([]string{"rules.redo-age-floor", "rules.redo-ratio-zero#rows.1"},
		fmt.Sprintf("年齢が下限 (%d) より小さい間の `pct_for_lsn` を読む。下限を超えたあとの値は `checkSteady` で比べる", (c-margin)/10),
		"0", fmt.Sprintf("年齢は最大 %d、割合は %v", oldest, sorted(ratios)),
		0 < oldest && oldest < (c-margin)/10 && len(ratios) == 1 && ratios[0])
}

func checkAverage(m *mysql.Server, r *report.Report, s *mysql.Session) {
	s.Query("set global innodb_flushing_avg_loops=5")
	l := startLoad(m, 39001, 320, 0.05)
	time.Sleep(6 * time.Second)
	rounds := collect(s, 13*time.Second)
	l.finish()
	s.Query("set global innodb_flushing_avg_loops=30")
	var changes []sample
	for _, x := range rounds {
		if x.after.lsnRate != x.before.lsnRate {
			changes = append(changes, x.after)
		}
	}
	var gaps []time.Duration
	var shown []string
	good := len(changes) > 1
	for i := 1; i < len(changes); i++ {
		a, b := changes[i-1], changes[i]
		gap := b.at.Sub(a.at)
		gaps = append(gaps, gap)
		lsnRate := (float64(a.lsnRate) + float64(b.lsn-a.lsn)/gap.Seconds()) / 2
		pageRate := (float64(a.pageRate) + float64(b.flushed-a.flushed)/gap.Seconds()) / 2
		shown = append(shown, fmt.Sprintf("LSN は計算 %.0f、実際 %d。書き出しは計算 %.0f、実際 %d", lsnRate, b.lsnRate, pageRate, b.pageRate))
		good = good && math.Abs(lsnRate/float64(b.lsnRate)-1) < 0.1 && math.Abs(pageRate-float64(b.pageRate)) <= max(5, 0.1*pageRate)
	}
	r.Add([]string{"rules.average-update#on"},
		"`innodb_flushing_avg_loops` を 5 にして UPDATE を続け、`lsn_avg_rate` が変わる間隔を測る", "約 5 秒ごと",
		join(gaps, seconds), len(gaps) > 0 && !slices.ContainsFunc(gaps, func(g time.Duration) bool { return g < 4*time.Second || g > 6*time.Second }))
	r.Add([]string{"rules.average-update#expression"},
		"上の更新のたびに、前の平均と、その間に進んだ LSN と書き出したページ数から計算し直す (読む時刻のずれがあるので 10% までの差を許す)",
		"計算した値と同じ", strings.Join(shown, "。"), good)
}
