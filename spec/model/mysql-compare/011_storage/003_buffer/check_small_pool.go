package buffer

import (
	"fmt"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// checkSmallPool は、フリーリストの長さと、LRU リストが短いときの境目を比べる
func checkSmallPool(m *mysql.Server, r *report.Report) {
	pages := leaves(m, "big", allLeaves)
	checkFreeList(m, r, pages)
	s := m.Restart(mysql.Conf{"innodb_buffer_pool_size": "16M", "innodb_read_ahead_threshold": "0"})
	checkFloor(r, s, pages)
	checkMidpoint(r, s, pages)
	s.Close()
}

// poolLengths は、フリーリスト、LRU リスト、Old Sublist の長さと、ブロックの数
type poolLengths struct{ free, lru, old, size int }

func lengths(s *mysql.Session) poolLengths {
	row := s.Query("select free_buffers, database_pages, old_database_pages, pool_size from " + poolStats)[0]
	return poolLengths{mysql.Atoi(row[0]), mysql.Atoi(row[1]), mysql.Atoi(row[2]), mysql.Atoi(row[3])}
}

func checkFreeList(m *mysql.Server, r *report.Report, pages []leaf) {
	s := m.Restart(mysql.Conf{"innodb_read_ahead_threshold": "0"})
	// 起動の処理による変更が続く間は、ページクリーナーが空きを足すので、変更が終わるのを待つ
	waitClean(s)
	time.Sleep(5 * time.Second)
	at := 3000
	for left := lengths(s).free; left > 0; left = lengths(s).free {
		read(s, "big", pages[at:at+left]...)
		at += left
	}
	read(s, "big", pages[at:at+200]...)
	time.Sleep(3 * time.Second)
	byRead, depth := lengths(s).free, s.Int("select @@innodb_lru_scan_depth")
	evicted := s.Metrics(batchEvict)[batchEvict]
	s.Query("update cmp.small set v=repeat('u', 4900) where id=1")
	time.Sleep(3 * time.Second)
	byWrite := lengths(s).free
	evicted = s.Metrics(batchEvict)[batchEvict] - evicted
	r.Add([]string{"rules.lru-scan-depth"},
		"`innodb_lru_scan_depth` の既定値と、上の UPDATE のあとの 1 回のまとめ書きで追い出したページの数を読む "+
			"(LRU リストが深さより短い場合は、`checkFloor` で確かめる)",
		"既定値 1024、追い出したページは 1024", fmt.Sprintf("既定値 %d、追い出したページは %d", depth, evicted), depth == 1024 && evicted == 1024)
	r.Add([]string{"rules.lru-scan-action#rows.クリーンなブロック"},
		"上の UPDATE の前後の `buffer_LRU_batch_evict_total_pages` と `FREE_BUFFERS` の増分を比べる",
		"追い出したページの数と、フリーリストの増分が同じ (前後の差は、UPDATE が読んだページの数まで)",
		fmt.Sprintf("追い出したページ %d、フリーリストの増分 %d", evicted, byWrite-byRead),
		0 <= evicted-(byWrite-byRead) && evicted-(byWrite-byRead) <= 5)
	s.Close()
}

// checkFloor は、LRU リストの長さで止まる場合を比べる。深さ 1024 はブロック数より大きいので、フリーリストの長さでは止まらない
func checkFloor(r *report.Report, s *mysql.Session, pages []leaf) {
	// 書き出し中のページは数え終えたあとに LRU リストから外れるので、ダーティーページをなくしてから始める
	waitClean(s)
	time.Sleep(5 * time.Second)
	read(s, "big", pages[3000:3800]...)
	start := lengths(s).lru
	s.Query("update cmp.small set v=repeat('w', 4900) where id=1")
	mysql.WaitUntil("an LRU list of 257 blocks", 30*time.Second, 200*time.Millisecond, func() bool { return lengths(s).lru <= 257 })
	time.Sleep(3 * time.Second)
	end := lengths(s)
	r.Add([]string{"rules.lru-scan-stop"},
		fmt.Sprintf("バッファプールを 16 MiB (%d ブロック) にし、1 行を UPDATE して、LRU リストの長さが動かなくなるまで待つ。"+
			"フリーリストの長さが深さに達して止まる側は、`checkFreeList` の 1024 で確かめる", end.size),
		"LRU リストは 256、フリーリストは深さ 1024 に届かない", fmt.Sprintf("LRU リスト %d → %d、フリーリスト %d", start, end.lru, end.free),
		end.lru == 256 && start > 256 && end.free < 1024)
}

func checkMidpoint(r *report.Report, s *mysql.Session, pages []leaf) {
	space, at := spaceID(s, "big"), 5000
	old := map[int]int{}
	first, atHead := 0, true
	var places []string
	for now := lengths(s); now.lru < 530; now = lengths(s) {
		old[now.lru] = now.old
		if now.old > 0 && (first == 0 || now.lru < first) {
			first = now.lru
		}
		read(s, "big", pages[at])
		if now.lru == 300 || now.lru == 400 || now.lru == 500 {
			i := place(lru(s), space, pages[at].page)
			atHead = atHead && i == 0
			places = append(places, fmt.Sprintf("長さ %d で読んだページは %d 番目", now.lru+1, i+1))
		}
		at++
	}
	r.Add([]string{"rules.no-midpoint-while-short"},
		"16 MiB のバッファプールで、LRU リストが 256 ブロックの状態から 1 ページずつ読み、長さと `OLD_DATABASE_PAGES` と、読んだページの位置を読む",
		"長さ 511 までは Old Sublist が 0 で、読んだページは先頭。512 で Old Sublist ができる",
		fmt.Sprintf("Old Sublist が 0 でなくなった長さは %d (長さ 511 では %d、512 では %d)。%s", first, old[511], old[512], strings.Join(places, "、")),
		first == 512 && atHead)
	s.Query("set global innodb_old_blocks_pct=95")
	least, length := 0, 0
	for now := lengths(s); now.lru < 700; now = lengths(s) {
		if length == 0 || now.lru-now.old < least {
			least, length = now.lru-now.old, now.lru
		}
		read(s, "big", pages[at])
		at++
	}
	r.Add([]string{"rules.new-sublist-least"},
		"続けて `innodb_old_blocks_pct` を上限の 95 にし、長さ 530〜700 で New Sublist の長さ (`DATABASE_PAGES − OLD_DATABASE_PAGES`) を読む",
		"どの長さでも 5 以上", fmt.Sprintf("最小は %d (長さ %d のとき)。境目を置く長さ 512 以上では、割合の上限 95%% の目標でも 5 より多く残る", least, length),
		least >= 5)
}
