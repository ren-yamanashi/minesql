package buffer

import (
	"fmt"
	"slices"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// oldRatio は、Old Sublist の既定の割合 37% を 1024 分のいくつかで表した値
const oldRatio = 37 * 1024 / 100

// moved は、追い出しが evictions 回起きたあとに読んだページの、先頭からの位置と、FREE_PAGE_CLOCK の増分
type moved struct{ evictions, place, clock int }

// readAfterEvictions は、追い出しを goals の回数まで進めるごとに l を読んで、動いたかを調べる
// 途中で別の追い出しが起きて回数がずれたら、ok は false になる
func readAfterEvictions(s *mysql.Session, space int, pages []leaf, l leaf, clock, used int, goals ...int) (seen []moved, next int, ok bool) {
	start := evictions(s)
	for _, goal := range goals {
		for done := evictions(s) - start; done < goal; done = evictions(s) - start {
			n := max(1, goal-done-3)
			read(s, "big", pages[used:used+n]...)
			used += n
		}
		read(s, "big", l)
		if evictions(s)-start != goal {
			return nil, used, false
		}
		blocks := lru(s)
		at := place(blocks, space, l.page)
		seen = append(seen, moved{goal, at + 1, blocks[at].clock - clock})
	}
	return seen, used, true
}

// checkPromotion は、昇格の条件を比べ、次に読むページの番号を返す
func checkPromotion(r *report.Report, s *mysql.Session, space int, pages []leaf) int {
	used := useUpFreeList(s, pages, 4000)
	fresh := pages[used]
	read(s, "big", fresh)
	time.Sleep(300 * time.Millisecond)
	read(s, "big", fresh)
	early := find(lru(s), space, fresh.page)
	time.Sleep(1200 * time.Millisecond)
	read(s, "big", fresh)
	blocks := lru(s)
	at := place(blocks, space, fresh.page)
	late := blocks[at]
	r.Add([]string{"rules.promote-old#rows.2", "rules.promote-old#rows.3", "flows.request-page#steps.promote"},
		"追い出しが起きている状態でページを読み、0.3 秒後と 1.5 秒後に同じ行を読んで、`IS_OLD` と並びを読む",
		"0.3 秒後は IS_OLD = YES、1.5 秒後は IS_OLD = NO で先頭",
		fmt.Sprintf("0.3 秒後は %s、1.5 秒後は %s で先頭から %d 番目", choose(early.old, "YES", "NO"), choose(late.old, "YES", "NO"), at+1),
		early.old && !late.old && at == 0)

	actual := s.Int("select pool_size from " + poolStats)
	limit := actual * (1024 - oldRatio) / (1024 * 4)
	seen, used, ok := readAfterEvictions(s, space, pages, fresh, late.clock, used+1, limit-1, limit)
	// 内部の処理が間に追い出しを起こすと回数がずれるので、ずれたら昇格からやり直す
	for !ok {
		used = useUpFreeList(s, pages, used)
		fresh = pages[used]
		used++
		read(s, "big", fresh)
		time.Sleep(1200 * time.Millisecond)
		read(s, "big", fresh)
		late = find(lru(s), space, fresh.page)
		seen, used, ok = readAfterEvictions(s, space, pages, fresh, late.clock, used, limit-1, limit)
	}
	r.Add([]string{"rules.move-new", "rules.evictions-since-move"},
		"昇格したページを放置し、別のページを読んで追い出しの回数を進めてから同じ行を読む。動いたかは並びと `FREE_PAGE_CLOCK` で見る",
		fmt.Sprintf("ブロック数に MySQL の実際の値 (`POOL_SIZE` = %d) を入れると %d。%d 回では動かず、%d 回で先頭へ動く", actual, limit, limit-1, limit),
		join(seen, func(x moved) string {
			return fmt.Sprintf("追い出し %d 回のあとは先頭から %d 番目 (FREE_PAGE_CLOCK の増分 %d)", x.evictions, x.place, x.clock)
		}),
		seen[0].clock == 0 && seen[1].clock == limit && seen[1].place == 1)
	return used
}

func checkEvictionOrder(r *report.Report, s *mysql.Session, pages []leaf, used int) {
	used = useUpFreeList(s, pages, used)
	start := lru(s)
	slices.Reverse(start)
	read(s, "big", pages[used:used+200]...)
	left := setOf(lru(s), idOf)
	var gone []int
	inOrder := true
	for i, b := range start {
		if !left[b.pageID] {
			inOrder = inOrder && i == len(gone)
			gone = append(gone, i)
		}
	}
	shown := "なくなったページはない"
	if len(gone) > 0 {
		shown = fmt.Sprintf("なくなった %d ページは末尾から %d〜%d 番目", len(gone), gone[0]+1, gone[len(gone)-1]+1)
	}
	r.Add([]string{"rules.evict-from-tail", "responsibilities.evict"},
		"LRU リストの並びを控えてから、バッファプールにないページを 200 回読み、なくなったページの元の位置を調べる",
		"なくなったページは、控えた並びの末尾から途切れずに続く", shown, len(gone) > 100 && inOrder)
}
