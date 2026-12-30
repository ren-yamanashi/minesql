package buffer

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// checkLRU は、LRU リストの並び、昇格、追い出しを 128 MiB のバッファプールで比べる
func checkLRU(m *mysql.Server, r *report.Report) {
	conf := mysql.Conf{"innodb_read_ahead_threshold": "0"}
	s := m.Restart(conf)
	space, pages := spaceID(s, "big"), leaves(m, "big", allLeaves)
	checkBeforeEviction(r, s, space, pages)
	checkOldRatio(r, s)
	// テーブルへの書き込みが残っているとページクリーナーが追い出しに加わるので、起動し直す
	s.Close()
	s = m.Restart(conf)
	used := checkPromotion(r, s, space, pages)
	checkEvictionOrder(r, s, pages, used)
	checkScans(r, s, space, pages)
	checkIndexBuild(m, r, s)
	s.Close()
}

// evictions は、追い出しの回数を返す。空きがないとき、読むスレッドは 1 回の試行ごとに 1 ページを追い出す
func evictions(s *mysql.Session) int {
	n := 0
	for _, value := range s.Metrics("buffer_LRU_get_free_loops", "buffer_LRU_batch_evict_total_pages") {
		n += value
	}
	return n
}

// promotions は、昇格の数を返す
func promotions(s *mysql.Session) int { return s.Int("select pages_made_young from " + poolStats) }

func freeBlocks(s *mysql.Session) int { return s.Status("Innodb_buffer_pool_pages_free") }

// useUpFreeList は、フリーリストが空になるまで pages の used 番目から読み、次に読むページの番号を返す
// 空なら、このあと 1 ページを読むごとに 1 ページが追い出される
func useUpFreeList(s *mysql.Session, pages []leaf, used int) int {
	for free := freeBlocks(s); free > 0; free = freeBlocks(s) {
		read(s, "big", pages[used:used+free]...)
		used += free
	}
	return used
}

func checkBeforeEviction(r *report.Report, s *mysql.Session, space int, pages []leaf) {
	read(s, "big", pages[:3000]...)
	places := map[int]int{}
	for _, l := range pages[3500:3540] {
		read(s, "big", l)
		blocks := lru(s)
		places[place(blocks, space, l.page)-firstOld(blocks)+1]++
	}
	seen := slices.Sorted(maps.Keys(places))
	r.Add([]string{"rules.lru-insert-position#rows.ディスクから読み込むページ", "flows.request-page#steps.insert-midpoint"},
		"バッファプールにないページを主キーで 1 行ずつ 40 ページ読み、1 ページごとに `INNODB_BUFFER_PAGE_LRU` の並びと `IS_OLD` を読む",
		"Old Sublist の 2 番目。足したことで境目が動けば、先頭のブロックが New Sublist に移るので 1 番目",
		join(seen, func(k int) string { return fmt.Sprintf("%d 番目が %d ページ", k, places[k]) }),
		places[2] > 0 && places[1]+places[2] == 40)

	blocks := lru(s)
	inOld := setOf(filter(blocks, func(b block) bool { return b.old && b.space == space }), idOf)
	i := slices.IndexFunc(pages[2000:3000], func(l leaf) bool { return inOld[pageID{space, l.page}] })
	if i < 0 {
		mysql.Fail("no page read before is in the old sublist")
	}
	old := pages[2000+i]
	first := find(blocks, space, old.page)
	time.Sleep(1300 * time.Millisecond)
	young := promotions(s)
	read(s, "big", old)
	again := find(lru(s), space, old.page)
	young = promotions(s) - young
	yesNo := func(b block) string { return choose(b.old, "YES", "NO") }
	r.Add([]string{"rules.promote-old#rows.1", "flows.request-page#steps.is-evicted"},
		fmt.Sprintf("起動してから追い出しが起きる前に、Old Sublist のページ (%d,%d) を最初のアクセスから 1.3 秒以上あとに読む"+
			" (追い出しの試行 `buffer_LRU_get_free_loops` = %d)", space, old.page, evictions(s)),
		"IS_OLD は YES のまま、昇格の数 (PAGES_MADE_YOUNG) は増えない",
		fmt.Sprintf("IS_OLD は %s → %s、昇格の数の増分 %d", yesNo(first), yesNo(again), young),
		first.old && again.old && young == 0)
	r.Add([]string{"elements.buffer.block#attributes.最初にアクセスした時刻"},
		"同じページを 2 回読み、1 回目と 2 回目のあとに `ACCESS_TIME` を読む", "2 回目のアクセスのあとも値が変わらない",
		fmt.Sprintf("%d → %d", first.access, again.access), first.access == again.access && first.access > 0)
	checkCreatedPages(r, s)
}

func checkCreatedPages(r *report.Report, s *mysql.Session) {
	createTable(s, "grow", 60, 1)
	space := spaceID(s, "grow")
	known := setOf(lru(s), idOf)
	insert(s, "grow", 61, 120, 1)
	blocks := lru(s)
	var created []int
	for i, b := range blocks {
		if b.space == space && b.pageType == "INDEX" && !known[b.pageID] {
			created = append(created, i)
		}
	}
	if len(created) == 0 {
		mysql.Fail("the insert created no page")
	}
	first, last := created[0], created[len(created)-1]
	r.Add([]string{"rules.lru-insert-position#rows.ファイルにまだない、新しく作るページ"},
		"テーブルの末尾に 60 行を入れて新しいリーフページを作り、直後に LRU リストの並びを読む",
		"作ったページが New Sublist の先頭に並ぶ",
		fmt.Sprintf("作った %d ページは先頭から %d〜%d 番目 (Old Sublist は %d 番目から)", len(created), first+1, last+1, firstOld(blocks)+1),
		len(created) >= 19 && last < 60)
}

func checkOldRatio(r *report.Report, s *mysql.Session) {
	type step struct{ pct, size, want, got int }
	var steps []step
	var gaps []int
	for _, pct := range []int{37, 50, 37, 5, 95, 37} {
		s.Query(fmt.Sprintf("set global innodb_old_blocks_pct=%d", pct))
		blocks := lru(s)
		x := step{pct, len(blocks), len(blocks) * (pct * 1024 / 100) / 1024, count(blocks, isOld)}
		steps, gaps = append(steps, x), append(gaps, x.got-x.want)
	}
	r.Add([]string{"rules.move-midpoint", "rules.old-length-target"},
		"`innodb_old_blocks_pct` を 37 → 50 → 37 → 5 → 95 → 37 と変え、そのたびに `IS_OLD = YES` のブロックを数える",
		"目標 = 長さ × (割合 × 1024 / 100) / 1024。割合を上げた直後の差は −20、下げた直後の差は +20",
		join(steps, func(x step) string {
			return fmt.Sprintf("%d%% → 長さ %d、目標 %d、実際 %d (差 %+d)", x.pct, x.size, x.want, x.got, x.got-x.want)
		}),
		slices.Equal(gaps[1:], []int{-20, 20, 20, -20, 20}))
	x := steps[len(steps)-1]
	r.Add([]string{"rules.old-length-target#expression"},
		"上の 37% の値から目標を逆算する (下げた直後の実際の数 − 20)",
		fmt.Sprintf("長さ %d × 378 / 1024 = %d (37%% をそのまま掛けると %d)", x.size, x.want, x.size*37/100), itoa(x.got-20), x.got-20 == x.want)
}

func checkScans(r *report.Report, s *mysql.Session, space int, pages []leaf) {
	unread := pages[len(pages)-3500:]
	blocks := lru(s)
	cached, old := setOf(blocks, idOf), count(blocks, isOld)
	start := setOf(filter(blocks, func(b block) bool { return !b.old }), idOf)
	young := promotions(s)
	fresh := count(unread, func(l leaf) bool { return !cached[pageID{space, l.page}] })
	s.Query(fmt.Sprintf("select sum(length(v)) from cmp.big where id >= %d", unread[0].firstID))
	kept := len(start.common(setOf(lru(s), idOf)))
	r.Add([]string{"rationales.midpoint-insert", "rationales.promote-delay", "rules.promote-old#reasons.2"},
		fmt.Sprintf("New Sublist のページを控え、まだ読んでいない %d ページ (Old Sublist の %d ページより多い) を "+
			"`SUM(LENGTH(v))` で走査して、控えたページが残るかを調べる", fresh, old),
		fmt.Sprintf("控えた %d ページがすべて残る", len(start)), fmt.Sprintf("%d ページが残った (昇格の数の増分 %d)", kept, promotions(s)-young),
		kept == len(start) && fresh > old)
}

func checkIndexBuild(m *mysql.Server, r *report.Report, s *mysql.Session) {
	space := spaceID(s, "small")
	ids := setOf(idsIn(space, leaves(m, "small", 5000)), same)
	// 昇格の数はサーバー全体の値で、データディクショナリのページの昇格も入るので、リーフページの IS_OLD で見る
	oldLeaves := func() set[pageID] {
		return setOf(filter(lru(s), func(b block) bool { return b.old && ids[b.pageID] }), idOf)
	}
	const readAll = "select sum(length(v)) from cmp.small"
	s.Query(readAll)
	time.Sleep(1300 * time.Millisecond)
	start := oldLeaves()
	s.Query("alter table cmp.small add index built (v(10))")
	byBuild := len(start.without(oldLeaves()))
	s.Query(readAll)
	byRead := len(start.without(oldLeaves()))
	s.Query("alter table cmp.small drop index built")
	r.Add([]string{"rules.large-scan", "rules.large-scan-reads#rows.1"},
		fmt.Sprintf("1.3 秒以上前に読んだ Old Sublist のリーフページ %d ページを、インデックスの構築 (`ALTER TABLE … ADD INDEX`) で読み、`IS_OLD` を読む", len(start)),
		"どのページも YES のまま。同じページを `SUM(LENGTH(v))` で読むと NO になる",
		fmt.Sprintf("NO になったのは、インデックスの構築では %d ページ、`SUM(LENGTH(v))` では %d ページ", byBuild, byRead), byBuild == 0 && byRead > 0)
}
