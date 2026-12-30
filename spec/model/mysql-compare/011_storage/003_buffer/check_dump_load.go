package buffer

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

func comparePageID(a, b pageID) int {
	return cmp.Or(cmp.Compare(a.space, b.space), cmp.Compare(a.page, b.page))
}

func idsIn(space int, pages []leaf) []pageID {
	ids := make([]pageID, len(pages))
	for i, l := range pages {
		ids[i] = pageID{space, l.page}
	}
	return ids
}

func linesOf(ids []pageID) []string {
	lines := make([]string, len(ids))
	for i, id := range ids {
		lines[i] = lineOf(id)
	}
	return lines
}

// checkLoad は、読み戻しの順序と、読めない行の扱いを比べる
// LRU リストが 512 ブロック未満なら読んだ順に先頭へ入るので、並びから読んだ順が分かる
func checkLoad(m *mysql.Server, r *report.Report, pages []leaf) {
	s := m.Restart(mysql.Conf{"innodb_buffer_pool_size": "16M", "innodb_read_ahead_threshold": "0"})
	waitClean(s)
	s.Query("update cmp.small set v=repeat('l', 4900) where id=1")
	mysql.WaitUntil("an LRU list of 257 blocks", 30*time.Second, 200*time.Millisecond, func() bool { return len(lru(s)) <= 257 })
	time.Sleep(3 * time.Second)
	big, small := spaceID(s, "big"), spaceID(s, "small")
	want := append(idsIn(big, pages[9000:9080]), idsIn(small, leaves(m, "small", 5000)[200:280])...)
	slices.SortFunc(want, comparePageID)
	lines := linesOf(want)
	slices.Reverse(lines)
	writeDump(m, s, "cmp_load_ids", slices.Insert(lines, 40, "4000000,5"))
	requestDump(s, "load", "completed", pollDump)
	wanted := setOf(want, same)
	var order []pageID
	for _, b := range slices.Backward(lru(s)) {
		if wanted[b.pageID] {
			order = append(order, b.pageID)
		}
	}
	r.Add([]string{"rules.restore#then", "flows.restore-at-startup#steps.sort"},
		"2 つのテーブルの 160 ページの ID を大きい順に書いたファイルを置き、`innodb_buffer_pool_load_now` で読み戻す。"+
			"LRU リストが 512 ブロック未満で、読んだページが先頭に入る状態にして、並びから読んだ順を調べる",
		"160 ページを、テーブルスペース ID、ページ番号の小さい順に読む",
		fmt.Sprintf("%d ページ、小さい順に%s", len(order), choose(slices.IsSortedFunc(order, comparePageID), "並ぶ", "並ばない")),
		len(order) == 160 && slices.Equal(order, want))
	state := dumpState(s, "load")
	r.Add([]string{"rules.restore#notes.1", "flows.restore-at-startup#steps.is-space-open"}, "同じファイルに、存在しないテーブルスペース 4000000 の行を混ぜる",
		"エラーにならず、残りの 160 ページを読む", fmt.Sprintf("%d ページを読み、状態は「%s」", len(order), before(state, " at ")),
		len(order) == 160 && strings.Contains(state, "completed"))
	absent := idsIn(big, pages[9100:9150])
	writeDump(m, s, "cmp_broken_ids", append(linesOf(absent), "broken"))
	requestDump(s, "load", "Error parsing", pollDump)
	loaded := setOf(lru(s), idOf).common(setOf(absent, same))
	r.Add([]string{"rules.restore#notes.6", "flows.restore-at-startup#steps.is-file-readable"},
		"バッファプールに無い 50 ページの ID の後ろに、ページ ID ではない行を 1 つ書いたファイルを置き、`innodb_buffer_pool_load_now` で読み戻す",
		"1 ページも読まない", fmt.Sprintf("%d ページを読み、状態は「%s」", len(loaded), before(dumpState(s, "load"), " ")), len(loaded) == 0)
	s.Close()
}

// checkLoadPace は、読み戻しの速さの調整を比べる
// I/O 容量を 100 にして 500 ページを読むと、100 ページごとに 5 回確かめ、1 回目は時刻を控えるだけになる
func checkLoadPace(m *mysql.Server, r *report.Report, pages []leaf) {
	s := m.Restart(mysql.Conf{"innodb_io_capacity": "100", "innodb_read_ahead_threshold": "0"})
	waitClean(s)
	big := spaceID(s, "big")
	loadFrom := func(first int) time.Duration {
		writeDump(m, s, "cmp_pace_ids", linesOf(idsIn(big, pages[first:first+500])))
		return requestDump(s, "load", "completed", 20*time.Millisecond)
	}
	alone := loadFrom(9000)
	other, stop, stopped := m.Connect(), make(chan struct{}), make(chan error, 1)
	// 100 ページは数ミリ秒で読み終わるので、状態を調べる合間の更新では、確かめる時点までに 1 件も済まないことがある
	go func() {
		stopped <- mysql.Try(func() {
			for {
				select {
				case <-stop:
					return
				default:
					// 値が変わらない更新は、ほかの処理に数えられない
					other.Query("update cmp.small set v=if(v like 'a%', repeat('b', 4900), repeat('a', 4900)) where id=2")
				}
			}
		})
	}()
	busy := loadFrom(10000)
	close(stop)
	if err := <-stopped; err != nil {
		mysql.Fail("update during the load: %w", err)
	}
	r.Add([]string{"rules.restore-pace"},
		"`innodb_io_capacity` を 100 にして、500 ページを `innodb_buffer_pool_load_now` で読み戻す時間を、別の接続で更新を続ける場合と何もしない場合で測る",
		"更新を続けると、100 ページごとの 5 回の確かめのうち 2 回目からの 4 回で 1 秒ずつ待ち、4 秒以上 5 秒未満かかる。何もしなければ 1 秒未満",
		fmt.Sprintf("更新を続けると %s、何もしなければ %s", seconds(busy), seconds(alone)),
		4*time.Second <= busy && busy < 5*time.Second && alone < time.Second)
	other.Close()
	s.Close()
}

// checkOnePageDump は、LRU リストが短いときに書き出す数を比べる
// 行ロックの記録はバッファプールのブロックを使うので、行ロックを増やして LRU リストを 100 未満にする
func checkOnePageDump(m *mysql.Server, r *report.Report) {
	s := m.Restart(mysql.Conf{"innodb_buffer_pool_size": "5M", "innodb_buffer_pool_dump_pct": "1", "innodb_read_ahead_threshold": "0"})
	setDumpFile(s, "cmp_one_page")
	var lockers []*mysql.Session
	length := len(lru(s))
	for i := 0; i < 400 && length >= 95; i++ {
		if i%60 == 0 {
			lockers = append(lockers, m.Connect())
			lockers[len(lockers)-1].Query("begin")
		}
		first := i % 60 * 1000
		lockers[len(lockers)-1].Query(fmt.Sprintf("select count(v) from cmp.big where id > %d and id <= %d for share", first, first+1000))
		length = s.Int("select database_pages from " + poolStats)
	}
	requestDump(s, "dump", "completed", pollDump)
	lines, after := dumpLines(m, "cmp_one_page"), s.Int("select database_pages from "+poolStats)
	r.Add([]string{"rules.dump#notes.1", "flows.dump-at-shutdown#steps.count"},
		fmt.Sprintf("5 MiB のバッファプールで行ロックを増やして LRU リストを短くし、`innodb_buffer_pool_dump_pct` = 1 で書き出す (書き出しのあとの長さは %d)", after),
		"長さが 100 未満なら 1 行", fmt.Sprintf("長さ %d で %d 行", after, len(lines)), after < 100 && len(lines) == 1)
	for _, x := range lockers {
		x.Query("rollback")
		x.Close()
	}
	s.Close()
}
