package buffer

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// checkReadAhead は、線形先読みの条件を、読むページの順序を変えて比べる
func checkReadAhead(m *mysql.Server, r *report.Report) {
	s := m.Restart(nil)
	checkTrigger(m, r, s)
	s.Close()
	checkSplit(m, r)
	checkUnitSize(m, r)
	checkFileEnd(m, r)
}

func shownRange(pages set[int]) string {
	if len(pages) == 0 {
		return "なし"
	}
	nos := sorted(pages)
	return fmt.Sprintf("%d〜%d (%d ページ)", nos[0], nos[len(nos)-1], len(nos))
}

func checkTrigger(m *mysql.Server, r *report.Report, s *mysql.Session) {
	x := newReader(m, s, "big")
	units, at := x.straightUnits(unit), 0
	// 先読みされた単位が次の比較に混ざらないように、5 単位ずつ離す
	next := func() int {
		at += 5
		return units[at]
	}
	a := next()
	part := x.ahead(span(a, a+unit-1))
	rest, got := x.read([]int{a + unit - 1})
	r.Add([]string{"rules.read-ahead-trigger", "responsibilities.read-ahead"},
		fmt.Sprintf("ページ %d〜%d を昇順に読み、続けて単位の末尾の %d を読んで、`Innodb_buffer_pool_read_ahead` の増分を分けて読む", a, a+unit-2, a+unit-1),
		"末尾のページを読むまでは 0、読むと 64", fmt.Sprintf("%d、%d", part, rest), part == 0 && rest == unit)
	r.Add([]string{"rules.read-ahead-range#rows.1", "flows.read-ahead#steps.read-unit"},
		"上の操作で新しくバッファプールに入ったページを `INNODB_BUFFER_PAGE_LRU` で調べる",
		fmt.Sprintf("%d〜%d (%d ページ)", a+unit, a+2*unit-1, unit), shownRange(got), maps.Equal(got, setOf(span(a+unit, a+2*unit), same)))

	a = next()
	down := span(a, a+unit)
	slices.Reverse(down)
	n, got := x.read(down)
	r.Add([]string{"rules.read-ahead-range#rows.2"},
		fmt.Sprintf("ページ %d〜%d を降順に読む", a+unit-1, a), fmt.Sprintf("%d〜%d (%d ページ)", a-unit, a-1, unit), shownRange(got),
		n == unit && maps.Equal(got, setOf(span(a-unit, a), same)))

	a = next()
	x.read([]int{a + unit - 1})
	n = x.ahead(span(a, a+unit))
	r.Add([]string{"flows.read-ahead#steps.first-access"},
		fmt.Sprintf("単位の末尾のページ %d を先に 1 度読んでから、%d〜%d を昇順に読む", a+unit-1, a, a+unit-1),
		"末尾のページへの 2 回目のアクセスでは判定しないので、増分 0", fmt.Sprintf("増分 %d", n), n == 0)

	skipped8, skipped9 := x.ahead(skipping(next(), 8)), x.ahead(skipping(next(), 9))
	defaultAllows8 := skipped8 == unit && skipped9 == 0
	r.Add([]string{"rules.read-ahead-misses#rows.1"},
		"64 ページのうち 8 ページ、9 ページを飛ばして昇順に読む", "8 ページなら増分 64、9 ページなら増分 0",
		fmt.Sprintf("8 ページなら %d、9 ページなら %d", skipped8, skipped9), defaultAllows8)
	swapped8, swapped9 := x.ahead(swapping(next(), 8)), x.ahead(swapping(next(), 9))
	r.Add([]string{"rules.read-ahead-misses#rows.3"},
		"隣り合う 2 ページの順序を 8 組、9 組だけ逆にして昇順に読む", "8 組なら増分 64、9 組なら増分 0",
		fmt.Sprintf("8 組なら %d、9 組なら %d", swapped8, swapped9), swapped8 == unit && swapped9 == 0)

	s.Query("set global innodb_read_ahead_threshold=60")
	strict4, strict5 := x.ahead(skipping(next(), 4)), x.ahead(skipping(next(), 5))
	s.Query("set global innodb_read_ahead_threshold=56")
	r.Add([]string{"rules.read-ahead-threshold"},
		"既定の 56 では上の 2 行のとおり。`innodb_read_ahead_threshold` を 60 に変え、4 ページ、5 ページを飛ばして読む",
		"56 では 8 まで許す。60 では 4 ページなら増分 64、5 ページなら増分 0",
		fmt.Sprintf("56 では 8 まで%s。60 では 4 ページなら %d、5 ページなら %d", choose(defaultAllows8, "許した", "許さなかった"), strict4, strict5),
		strict4 == unit && strict5 == 0 && defaultAllows8)
}

// checkSplit は、単位の末尾のページを分割し、次のページ番号が単位の端でない状態を作って比べる
func checkSplit(m *mysql.Server, r *report.Report) {
	s := m.Restart(nil)
	createTable(s, "split", 1800, 10)
	waitClean(s)
	x := newReader(m, s, "split")
	a := x.straightUnits(unit)[1]
	// 初めの数回の分割は新しい範囲の先頭のページを使うので、離れたページを先に分割する
	var split []int
	for no := a + 2*unit + 8; no < a+3*unit; no += 8 {
		split = append(split, no)
	}
	for _, no := range append(split, a+unit-1) {
		s.Query(fmt.Sprintf("insert into cmp.split values (%d, repeat('b', %d))", x.leaves[no].firstID+5, rowBytes))
	}
	waitClean(s)
	s.Close()
	s = m.Restart(nil)
	x = newReader(m, s, "split")
	last := x.leaves[a+unit-1]
	n, control := x.ahead(span(a, a+unit)), x.ahead(span(a+3*unit, a+4*unit))
	atBorder := last.next%unit == 0 || last.next%unit == unit-1
	r.Add([]string{"rules.read-ahead-skip#rows.1", "flows.read-ahead#steps.is-next-border"},
		fmt.Sprintf("単位の末尾のページ %d に行を入れて分割し、データファイルで次のページ番号が %d (単位の中の %d 番目) になったことを確かめる。"+
			"起動し直して %d〜%d を昇順に読む", last.page, last.next, last.next%unit, a, last.page),
		"増分 0", fmt.Sprintf("増分 %d (同じテーブルの分割していない単位では %d)", n, control),
		n == 0 && control == unit && !atBorder && last.prev == last.page-1)
	s.Close()
}

func checkUnitSize(m *mysql.Server, r *report.Report) {
	var seen []string
	good := true
	for _, x := range []struct {
		size string
		unit int
	}{{"5M", 16}, {"16M", 32}, {"32M", 64}} {
		s := m.Restart(mysql.Conf{"innodb_buffer_pool_size": x.size})
		blocks := s.Int("select pool_size from " + poolStats)
		big := newReader(m, s, "big")
		start := big.straightUnits(x.unit)[10]
		half, full := big.ahead(span(start, start+x.unit/2)), big.ahead(span(start+x.unit/2, start+x.unit))
		seen = append(seen, fmt.Sprintf("%s (%d ブロック) は前半で %d、後半で %d", x.size, blocks, half, full))
		good = good && half == 0 && full == x.unit
		s.Close()
	}
	r.Add([]string{"rules.read-ahead-unit"},
		"バッファプールを 5 MiB、16 MiB、32 MiB にして起動し、決まる単位の大きさの範囲を前半と後半に分けて昇順に読む",
		"単位は順に 16、32、64 (端数は切り上げ)。前半で増分 0、後半で単位と同じ増分", strings.Join(seen, "、"), good)
}

// checkFileEnd は、先読みする単位がファイルの終わりをはみ出す場合を比べる
// 小さいファイルは 1 ページずつ伸びるので、単位の途中で終わるファイルを作れる
func checkFileEnd(m *mysql.Server, r *report.Report) {
	conf := mysql.Conf{"innodb_buffer_pool_size": "5M"}
	s := m.Restart(conf)
	create := func(name string, rows int) (pages int) {
		createTable(s, name, rows, 1)
		waitClean(s)
		return mysql.Atoi(m.Shell(fmt.Sprintf("stat -c %%s %s/cmp/%s.ibd", mysql.DataDir, name))) / pageSize
	}
	short, longer := create("short", 90), create("longer", 300)
	s.Close()
	s = m.Restart(conf)
	readEnd := func(name string) (next, ahead int) {
		x := newReader(m, s, name)
		ahead = x.ahead(span(16, 32))
		return x.leaves[31].next, ahead
	}
	nextShort, aheadShort := readEnd("short")
	nextLonger, aheadLonger := readEnd("longer")
	s.Close()
	r.Add([]string{"rules.read-ahead-skip#rows.2", "flows.read-ahead#steps.is-outside"},
		fmt.Sprintf("バッファプールを 5 MiB (先読みの単位 16 ページ) にし、%d ページと %d ページのファイルで、ページ 16〜31 を昇順に読む。"+
			"どちらも 31 の次のページ番号は %d、%d", short, longer, nextShort, nextLonger),
		fmt.Sprintf("%d ページのファイルは単位 32〜47 がはみ出すので増分 0、%d ページのファイルは増分 16", short, longer),
		fmt.Sprintf("%d ページのファイルは %d、%d ページのファイルは %d", short, aheadShort, longer, aheadLonger),
		short < 48 && longer >= 48 && nextShort == 32 && nextLonger == 32 && aheadShort == 0 && aheadLonger == 16)
}
