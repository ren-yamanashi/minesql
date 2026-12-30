package buffer

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
)

// unit は、既定の大きさのバッファプールで、先読みの単位になるページの数
const unit = 64

// reader は、テーブルのリーフページを、ページ番号の指定で 1 ページずつ読む
type reader struct {
	s      *mysql.Session
	name   string
	space  int
	leaves map[int]leaf
}

func newReader(m *mysql.Server, s *mysql.Session, name string) reader {
	x := reader{s: s, name: name, space: spaceID(s, name), leaves: map[int]leaf{}}
	for _, l := range leaves(m, name, allLeaves) {
		x.leaves[l.page] = l
	}
	return x
}

// straightUnits は、ID の順とページ番号の順が、前後の単位まで一致している単位の先頭のページ番号を返す
func (x reader) straightUnits(size int) []int {
	linked := func(no int) bool {
		l, ok := x.leaves[no]
		return ok && l.next == no+1
	}
	return filter(slices.Sorted(maps.Keys(x.leaves)), func(a int) bool {
		return a%size == 0 && !slices.ContainsFunc(span(a-size, a+2*size), func(no int) bool { return !linked(no) })
	})
}

// read は、pages を順に読み、先読みしたページ数の増分と、その間に新しく入ったほかのリーフページの番号を返す
func (x reader) read(pages []int) (int, set[int]) {
	const readAhead = "Innodb_buffer_pool_read_ahead"
	base, start := x.s.Status(readAhead), x.cached()
	targets := make([]leaf, len(pages))
	for i, no := range pages {
		l, ok := x.leaves[no]
		if !ok {
			mysql.Fail("page %d of %s is not a leaf", no, x.name)
		}
		targets[i] = l
	}
	read(x.s, x.name, targets...)
	time.Sleep(300 * time.Millisecond)
	return x.s.Status(readAhead) - base, x.cached().without(start).without(setOf(pages, same))
}

// ahead は、pages を順に読み、先読みしたページ数の増分だけを返す
func (x reader) ahead(pages []int) int {
	n, _ := x.read(pages)
	return n
}

func (x reader) cached() set[int] {
	pages := set[int]{}
	for _, row := range x.s.Query(fmt.Sprintf("select page_number from information_schema.innodb_buffer_page_lru where space=%d", x.space)) {
		no := mysql.Atoi(row[0])
		if _, ok := x.leaves[no]; ok {
			pages[no] = true
		}
	}
	return pages
}

// span は、from から to の手前までの番号を順に返す
func span(from, to int) []int {
	pages := make([]int, to-from)
	for i := range pages {
		pages[i] = from + i
	}
	return pages
}

// skipping は、単位の中ほどの連続しない n ページを飛ばした昇順を返す
func skipping(start, n int) []int {
	missing := set[int]{}
	for i := range n {
		missing[start+4+5*i] = true
	}
	return filter(span(start, start+unit), func(no int) bool { return !missing[no] })
}

// swapping は、隣り合う 2 ページの順序を n 組だけ逆にした昇順を返す
func swapping(start, n int) []int {
	order := span(start, start+unit)
	for i := range n {
		a := 4 + 5*i
		order[a], order[a+1] = order[a+1], order[a]
	}
	return order
}
