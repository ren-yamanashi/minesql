package buffer

import (
	"encoding/binary"
	"fmt"
	"slices"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// 空きブロックを取る処理と、LRU リストのまとめ書きの計測値
const (
	freeSearch = "buffer_LRU_get_free_search"
	freeLoops  = "buffer_LRU_get_free_loops"
	freeWaits  = "buffer_LRU_get_free_waits"
	tailScans  = "buffer_LRU_search_num_scan"
	scanned    = "buffer_LRU_search_scanned"
	singles    = "dblwr_sync_requests"
	batches    = "buffer_LRU_batch_num_scan"
	batchFlush = "buffer_LRU_batch_flush_total_pages"
	batchEvict = "buffer_LRU_batch_evict_total_pages"
)

var tailMetrics = []string{freeSearch, freeLoops, freeWaits, tailScans, scanned, singles, batches, batchFlush, batchEvict}

// keepDirty は、フラッシュリストからの書き出しを抑え、LRU リストの末尾にダーティーページを残す
var keepDirty = mysql.Conf{
	"innodb_redo_log_capacity": "2G", "innodb_io_capacity": "100", "innodb_io_capacity_max": "100", "innodb_idle_flush_pct": "0",
	"innodb_max_dirty_pages_pct_lwm": "0", "innodb_adaptive_flushing": "OFF", "innodb_lru_scan_depth": "100",
	"innodb_read_ahead_threshold": "0",
}

// checkPageCleaner は、LRU リストの末尾がダーティーなときの、空きブロックの取り方とページクリーナーの動きを比べる
func checkPageCleaner(m *mysql.Server, r *report.Report) {
	s := m.Restart(keepDirty)
	space, pages := spaceID(s, "big"), leaves(m, "big", allLeaves)
	s.Query(fmt.Sprintf("update cmp.big set v=repeat('%s', %d) where id < 27000", newLetter(), rowBytes))
	time.Sleep(12 * time.Second)
	// 使い切ったら先頭から読み直す。11000 ページはバッファプールより多いので、先頭のページはもう追い出されている
	unread := slices.Repeat(pages[10000:], 9)
	checkFreeFirst(r, s, unread)
	at := checkFirstTry(r, s, unread)
	checkTailBatch(m, r, s, space, unread, at)
	s.Close()
	checkLaterTries(m, r, pages)
}

// measure は、action の間の tailMetrics の増分を返す
func measure(s *mysql.Session, action func()) map[string]int {
	a := s.Metrics(tailMetrics...)
	action()
	b := s.Metrics(tailMetrics...)
	for name := range b {
		b[name] -= a[name]
	}
	return b
}

func shownMetrics(d map[string]int) string {
	changed := filter(tailMetrics, func(name string) bool { return d[name] != 0 })
	if len(changed) == 0 {
		return "増分なし"
	}
	return join(changed, func(name string) string { return fmt.Sprintf("`%s` %d", name, d[name]) })
}

// scanFromTail は、次の走査を末尾から始めさせる
// 前の走査が New Sublist で終わると次の走査はそこから続くので、Old Sublist を広げて 1 ページを読み、末尾からに戻す
func scanFromTail(s *mysql.Session, l leaf) {
	s.Query("set global innodb_old_blocks_pct=95")
	read(s, "big", l)
	s.Query("set global innodb_old_blocks_pct=37")
}

// beActive は、1 行を変える。読み取りだけのサーバーでは、ページクリーナーが LRU リストを処理しない
func beActive(s *mysql.Session) {
	s.Query(fmt.Sprintf("update cmp.small set v=repeat(if(left(v, 1)='y', 'z', 'y'), %d) where id=1", rowBytes))
}

func checkFreeFirst(r *report.Report, s *mysql.Session, pages []leaf) {
	read(s, "big", pages[0])
	d := measure(s, func() { read(s, "big", pages[1]) })
	r.Add([]string{"rules.free-block-order#sequence"},
		fmt.Sprintf("フリーリストに %d ブロックある状態で、バッファプールにないページを 1 つ読み、空きブロックを取る処理の計測値の増分を読む。"+
			"空のときの 2 段目と 3 段目は `checkFirstTry` で比べる", freeBlocks(s)+1),
		"空きブロックの要求が 1 回、LRU リストの走査と単一ページフラッシュは 0 回", shownMetrics(d),
		d[freeSearch] == 1 && d[freeLoops] == 0 && d[tailScans] == 0 && d[singles] == 0)
}

// checkFirstTry は、末尾の 100 ブロックがすべてダーティーになるまで読み進めて比べ、次に読むページの番号を返す
func checkFirstTry(r *report.Report, s *mysql.Session, pages []leaf) int {
	at := useUpFreeList(s, pages, 2)
	evictedClean, evictedDirty, passed := 0, 0, 0
	var d map[string]int
	for i := range 6000 {
		if i%300 == 0 {
			scanFromTail(s, pages[at])
			at++
		}
		watched := evictedClean < 5
		var start, end []block
		d = measure(s, func() {
			if watched {
				start = lru(s)
			}
			read(s, "big", pages[at])
			if watched {
				end = lru(s)
			}
		})
		at++
		if d[scanned] >= 100 {
			break
		}
		// ページクリーナーのまとめ書きが重なった回は、書き出してから空けたページが混ざるので数えない
		if !watched || d[batches] > 0 {
			continue
		}
		left, dirty := setOf(end, idOf), 0
		for _, b := range slices.Backward(start) {
			switch {
			case left[b.pageID]:
			case isDirty(b):
				evictedDirty++
				passed = max(passed, dirty)
			default:
				evictedClean++
				passed = max(passed, dirty)
			}
			if isDirty(b) {
				dirty++
			}
		}
	}
	r.Add([]string{"rules.evictable#rows.3"},
		"LRU リストの末尾にダーティーページとクリーンなページが混ざる状態で 1 ページずつ読み、なくなったページの `OLDEST_MODIFICATION` を読む",
		"なくなったのはクリーンなページだけで、それより末尾側のダーティーページは残る",
		fmt.Sprintf("なくなったクリーンなページ %d、ダーティーなページ %d。それより末尾側に残ったダーティーページは最大 %d", evictedClean, evictedDirty, passed),
		evictedClean > 0 && evictedDirty == 0 && passed > 0)
	r.Add([]string{"rules.free-block-attempts#rows.1 回目"},
		"末尾の 100 ブロックがすべてダーティーになるまで読み進め、そのときの 1 ページの読み込みの増分を読む",
		"走査 1 回で 100 ブロック", shownMetrics(d), d[tailScans] == 1 && d[scanned] == 100)
	r.Add([]string{"rules.free-block-attempts#notes.1", "flows.request-page#steps.flush-one"},
		"同じ読み込みの増分で、1 ページだけの同期の書き出し (`dblwr_sync_requests`) の回数を読む", "1 回", fmt.Sprintf("%d 回", d[singles]), d[singles] == 1)
	return at
}

// checkTailBatch は、末尾がダーティーなまま読み続け、ページクリーナーが末尾を書き出して空ける様子を比べる
func checkTailBatch(m *mysql.Server, r *report.Report, s *mysql.Session, space int, pages []leaf, at int) {
	readFromTail := func(count int, active bool) {
		for range count / 20 {
			if active {
				beActive(s)
			}
			scanFromTail(s, pages[at])
			read(s, "big", pages[at+1:at+20]...)
			at += 20
		}
	}
	start := lru(s)
	d := map[string]int{}
	for d[batchFlush] == 0 {
		d = measure(s, func() { readFromTail(20, true) })
	}
	time.Sleep(time.Second)
	left := setOf(lru(s), idOf)
	gone := filter(start, func(b block) bool { return b.space == space && isDirty(b) && !left[b.pageID] })
	written, picked := 0, 0
	for i := 0; i < len(gone) && picked < 5; i += max(1, len(gone)/5) {
		picked++
		if int(binary.BigEndian.Uint64(readPage(m, "big", gone[i].page)[16:])) == gone[i].newest { //nolint:gosec // LSN は int に入る
			written++
		}
	}
	r.Add([]string{"rules.lru-scan-action#rows.ダーティーなブロック", "relations.cleaner-lru", "flows.cleaner-round#steps.handle-lru"},
		"1 行の UPDATE を挟みながら空きブロックを取り続けてページクリーナーに末尾を書き出させ、なくなったダーティーページのうち 5 つをデータファイルから読む",
		"ダーティーページがバッファプールからなくなり、データファイルのページの LSN が `NEWEST_MODIFICATION` と同じ",
		fmt.Sprintf("まとめ書きで %d ページを書き出し (単一ページフラッシュは %d 回)、控えたうちのダーティーな %d ページがなくなった。"+
			"データファイルの LSN が同じだったのは %d ページのうち %d ページ", d[batchFlush], d[singles], len(gone), picked, written),
		picked > 0 && written == picked)
	started := time.Now()
	d = measure(s, func() { readFromTail(2000, true) })
	spent := time.Since(started)
	r.Add([]string{"rules.cleaner-wake"},
		fmt.Sprintf("末尾がダーティーな状態で、20 ページごとに 1 行の UPDATE を挟んで 2000 ページを %sで読み、LRU リストのまとめ書きの回数 (`buffer_LRU_batch_num_scan`) を読む", seconds(spent)),
		fmt.Sprintf("1 秒ごとの周だけなら %d 回以下なので、それより多い", int(spent.Seconds())+1), fmt.Sprintf("%d 回", d[batches]), d[batches] > int(spent.Seconds())+1)
	// 処理があると見なされる間 (最後の更新から 2 周まで) を過ぎてから読む
	time.Sleep(5 * time.Second)
	started = time.Now()
	d = measure(s, func() {
		for time.Since(started) < 6*time.Second {
			readFromTail(200, false)
		}
	})
	r.Add([]string{"flows.cleaner-round#steps.is-active"},
		fmt.Sprintf("UPDATE をやめて 5 秒待ち、同じ読み取りだけを %s続けて、LRU リストのまとめ書きの回数と、空きブロックがなかった回数 "+
			"(`buffer_LRU_get_free_loops`) を読む", seconds(time.Since(started))),
		"サーバーに処理がない周では LRU リストを処理しないので 0 回。空きブロックがなかった回数は 0 より大きい",
		fmt.Sprintf("%d 回 (空きブロックがなかった回数は %d、単一ページフラッシュは %d 回)", d[batches], d[freeLoops], d[singles]), d[batches] == 0 && d[freeLoops] > 0)
}

// checkLaterTries は、空きブロックの取り合いを起こして、2 回目からの試みを比べる
func checkLaterTries(m *mysql.Server, r *report.Report, pages []leaf) {
	s := m.Restart(keepDirty.With(mysql.Conf{"innodb_buffer_pool_size": "5M"}))
	sessions := make([]*mysql.Session, 140)
	for i := range sessions {
		sessions[i] = m.Connect()
	}
	for _, x := range sessions {
		x.Query("select 1 from cmp.big where id=1")
	}
	updateAll := func() {
		for i, x := range sessions {
			updateEach(x, letter(i), pages[4000+i*60:4060+i*60])
		}
		for _, x := range sessions {
			x.Receive(false)
		}
	}
	d := measure(s, updateAll)
	for rounds := 1; d[freeWaits] == 0 && rounds < 5; rounds++ {
		d = measure(s, updateAll)
	}
	longest := s.Int("select max_count from information_schema.innodb_metrics where name='buffer_LRU_search_scanned_per_call'")
	size := s.Int("select pool_size from " + poolStats)
	how := fmt.Sprintf("バッファプールを 5 MiB (%d ブロック) にし、140 の接続が同時に別々のページを UPDATE して、空きブロックの取り合いを起こす。", size)
	r.Add([]string{"rules.free-block-attempts#rows.2 回目"}, how+"1 回の走査で見たブロックの数の最大 (`buffer_LRU_search_scanned_per_call` の MAX_COUNT) を読む",
		"1 回目の上限の 100 を超え、LRU リストの長さまで見る走査がある", fmt.Sprintf("最大 %d", longest), 256 <= longest && longest <= size)
	r.Add([]string{"rules.free-block-attempts#rows.1 回目"},
		how+"フリーリストが空だった試みの回数と、LRU リストを走査した回数を読む。戻す側は、まとめ書きのあとにも走査の回数が増えることで見る",
		"走査の回数が試みの回数より少なく、まとめ書きが 2 回以上あったあとも 0 ではない",
		fmt.Sprintf("試み %d 回、走査 %d 回、まとめ書き %d 回", d[freeLoops], d[tailScans], d[batches]),
		0 < d[tailScans] && d[tailScans] < d[freeLoops] && d[batches] >= 2)
	for _, x := range sessions {
		x.Close()
	}
	s.Close()
}
