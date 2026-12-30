package buffer

import (
	"fmt"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// checkFlushSwitches は、フラッシュの設定を切り替えたときと、redo ログの容量が尽きそうなときの目標のページ数を比べる
func checkFlushSwitches(m *mysql.Server, r *report.Report) {
	s := m.Restart(flushConf)
	checkSwitches(m, r, s)
	s.Close()
	s = m.Restart(flushConf)
	checkSyncFlush(m, r, s)
	checkPageTarget(m, r, s)
	s.Close()
}

func checkSwitches(m *mysql.Server, r *report.Report, s *mysql.Session) {
	first := 36001
	// last は、sql の設定にして UPDATE を続け、最後の周の直前と直後の状態を返す
	last := func(sql string) round {
		s.Query(sql)
		raiseAge(s)
		l := startLoad(m, first, 40, 0.1)
		time.Sleep(1500 * time.Millisecond)
		rounds := collect(s, 2500*time.Millisecond)
		l.finish()
		first += 120
		return lastRound(rounds)
	}
	off := last("set global innodb_adaptive_flushing=OFF").after
	noFloor := last("set global innodb_adaptive_flushing=ON; set global innodb_max_dirty_pages_pct_lwm=0").after
	over := last("set global innodb_max_dirty_pages_pct=5").after
	s.Query("set global innodb_max_dirty_pages_pct=90; set global innodb_max_dirty_pages_pct_lwm=10")
	odd := last("set global innodb_io_capacity_max=199")
	s.Query(fmt.Sprintf("set global innodb_io_capacity_max=%d", ioCapacityMax))
	pctRange := func(ioMax int) (low, high int) {
		a, b := pctLSN(odd.before, ioMax), pctLSN(odd.after, ioMax)
		return min(a, b), max(a, b)
	}
	low1, high1 := pctRange(199)
	low2, high2 := pctRange(200)
	r.Add([]string{"rules.redo-ratio#expression"},
		fmt.Sprintf("I/O 容量 %d のまま上限を 199 にし、`pct_for_lsn` を、比を 199 / 100 = 1 とした値と 2 とした値のどちらと同じかで比べる", ioCapacity),
		fmt.Sprintf("比を 1 とした値 %d〜%d (±1)", low1, high1), fmt.Sprintf("%d (比を 2 とした値は %d〜%d)", odd.after.pctLSN, low2, high2),
		low1-1 <= odd.after.pctLSN && odd.after.pctLSN <= high1+1 && high1+1 < low2-1)
	c, margin := limits(off)
	r.Add([]string{"rules.redo-ratio-zero#rows.2"},
		"年齢が下限を超えた状態で `innodb_adaptive_flushing` を OFF にし、`pct_for_lsn` を読む",
		"0", fmt.Sprintf("年齢 %d (下限 %d、C × 7 / 8 − M は %d) で %d", age(off), (c-margin)/10, c*7/8-margin, off.pctLSN),
		(c-margin)/10 < age(off) && age(off) < c*7/8-margin && off.pctLSN == 0)
	dirtyPct := func(at sample) float64 { return float64(len(at.oldest)) * 100 / float64(at.pages+1) }
	r.Add([]string{"rules.dirty-ratio#cases.2", "rules.dirty-ratio#cases.3"},
		"`innodb_max_dirty_pages_pct_lwm` を 0 にし、上限が 90 のときと 5 のときの `pct_for_dirty` を読む", "上限 90 なら 0、上限 5 なら 100",
		fmt.Sprintf("ダーティーページ率 %.1f%% で %d、%.1f%% で %d", dirtyPct(noFloor), noFloor.pctDirty, dirtyPct(over), over.pctDirty),
		noFloor.pctDirty == 0 && over.pctDirty == 100 && dirtyPct(over) >= 5 && dirtyPct(noFloor) < 90)
}

// syncFlush は、redo ログの容量が尽きるまで大きな UPDATE を続ける間の、同期フラッシュの回数とページ数と、回数が増えた直後の状態
type syncFlush struct {
	count, pages int
	busy         []sample
}

// fillRedo は、innodb_flush_sync を mode にして、redo ログの容量が尽きるまで大きな UPDATE を続ける
func fillRedo(m *mysql.Server, s *mysql.Session, mode, value string) syncFlush {
	s.Query("set global innodb_flush_sync=" + mode)
	writer := m.Connect()
	start := takeSample(s)
	writer.Send(fmt.Sprintf("update cmp.big set v=repeat('%s', %d) where id < 24000", value, rowBytes))
	rounds := collect(s, 6*time.Second)
	s.Query("set global innodb_io_capacity_max=20000; set global innodb_io_capacity=10000")
	writer.Receive(false)
	writer.Close()
	s.Query(fmt.Sprintf("set global innodb_io_capacity=%d; set global innodb_io_capacity_max=%d", ioCapacity, ioCapacityMax))
	end := lastRound(rounds).after
	seen := syncFlush{count: end.sync - start.sync, pages: end.syncPages - start.syncPages}
	for _, x := range rounds {
		if x.after.sync > x.before.sync {
			seen.busy = append(seen.busy, x.after)
		}
	}
	return seen
}

func checkSyncFlush(m *mysql.Server, r *report.Report, s *mysql.Session) {
	on, off := fillRedo(m, s, "ON", "N"), fillRedo(m, s, "OFF", "F")
	r.Add([]string{"rules.sync-flush"},
		fmt.Sprintf("I/O 容量の上限を %d にし、redo ログの容量 (100 MiB) を超える UPDATE を実行して、同期フラッシュの回数とページ数 "+
			"(`buffer_flush_sync`、`buffer_flush_sync_total_pages`) を 6 秒数える。`innodb_flush_sync` を OFF にした場合と比べる", ioCapacityMax),
		fmt.Sprintf("ON では 1 秒あたり %d ページを超えて書き出す。OFF では同期フラッシュが 0 回", ioCapacityMax),
		fmt.Sprintf("ON では %d 回で %d ページ、OFF では %d 回", on.count, on.pages, off.count), on.pages > 6*ioCapacityMax && off.count == 0)
	var synced, other []sample
	steady := 0
	for _, x := range on.busy {
		switch x.requested {
		case max(min(x.byAge, ioCapacityMax*2), ioCapacity):
			synced = append(synced, x)
		// 回数が増えたあとに読むので、同期フラッシュの直後にある通常の周が書き換えた値のこともある
		case target(x):
			steady++
		default:
			other = append(other, x)
		}
	}
	from, example := synced, ""
	if len(other) > 0 {
		from = other
	}
	if len(from) > 0 {
		x := from[len(from)-1]
		example = fmt.Sprintf("。例: 見積もり %d、目標 %d", x.byAge, x.requested)
	}
	r.Add([]string{"rules.sync-flush-target#then", "rules.sync-flush-target#notes.2"},
		"同期フラッシュの回数が増えている間の `n_to_flush_requested` と `n_to_flush_by_age` を読む。直後の通常の周の値は、通常の周の目標 (`rules.flush-target`) の計算で見分ける",
		fmt.Sprintf("目標 = max(min(見積もり, 上限 × 2 = %d), I/O 容量 %d)", ioCapacityMax*2, ioCapacity),
		fmt.Sprintf("%d 回読んだうち %d 回で一致、%d 回は通常の周の値、%d 回はどちらとも違う%s", len(on.busy), len(synced), steady, len(other), example),
		len(other) == 0 && len(synced) > steady)
}

func checkPageTarget(m *mysql.Server, r *report.Report, s *mysql.Session) {
	const name = "buffer_flush_n_to_flush_by_dirty_page"
	// largest は、redo ログを mode にして UPDATE を続ける間の計測値の最大と、始めのダーティーページの数を返す
	largest := func(mode string) (value, dirty int) {
		// 有効なときに有効にすると、エラーになる
		s.Send(fmt.Sprintf("alter instance %s innodb redo_log", mode))
		s.Receive(true)
		// ダーティーページ率が下限 (10%) 未満だと、redo ログを止めても 0 になる
		s.Query(fmt.Sprintf("update cmp.big set v=repeat(if(left(v, 1)='y', 'z', 'y'), %d) where id < 9000", rowBytes))
		dirty = s.Status("Innodb_buffer_pool_pages_dirty")
		l := startLoad(m, 42001, 80, 0.05)
		for range 40 {
			value = max(value, s.Metrics(name)[name])
			time.Sleep(100 * time.Millisecond)
		}
		l.finish()
		return value, dirty
	}
	enabled, enabledDirty := largest("ENABLE")
	disabled, disabledDirty := largest("DISABLE")
	s.Query("alter instance enable innodb redo_log")
	r.Add([]string{"rules.no-page-count-target"},
		fmt.Sprintf("3000 ページを変えてから、UPDATE を続ける間に `%s` を読む。`ALTER INSTANCE DISABLE INNODB REDO_LOG` の前と後で比べる", name),
		"redo ログが有効なら 0、止めると 0 より大きい",
		fmt.Sprintf("有効なら最大 %d (ダーティーページ %d)、止めると最大 %d (同 %d)", enabled, enabledDirty, disabled, disabledDirty),
		enabled == 0 && disabled > 0)
}
