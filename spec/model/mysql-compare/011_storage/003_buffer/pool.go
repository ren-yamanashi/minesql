package buffer

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
)

const (
	pageSize = 16384
	// rowBytes は、1 ページに 3 行だけ入る大きさ
	rowBytes = 4900
	// allLeaves は、big のリーフページがすべて入るページの数
	allLeaves = 21000
	// poolStats は、バッファプールの長さや数を読むテーブル
	poolStats = "information_schema.innodb_buffer_pool_stats"
)

type pageID struct{ space, page int }

// block は、LRU リストにある 1 つのブロック
type block struct {
	pageID
	pos      int
	old      bool
	clock    int
	access   int
	oldest   int
	newest   int
	pageType string
}

func idOf(b block) pageID { return b.pageID }

// leaf は、データファイルにある 1 つのリーフページ
type leaf struct {
	page    int
	prev    int
	next    int
	firstID int
	// readID は、3 行のうち 2 番目の行の ID。先頭か末尾の行を主キーで読むと、隣のページにもアクセスする
	readID int
}

func pageOf(l leaf) int { return l.page }

// lru は、LRU リストを先頭から順に返す (LRU_POSITION は末尾が 0)
func lru(s *mysql.Session) []block {
	rows := s.Query("select lru_position, space, page_number, is_old, free_page_clock, access_time, " +
		"oldest_modification, newest_modification, page_type from information_schema.innodb_buffer_page_lru")
	blocks := make([]block, len(rows))
	for i, r := range rows {
		blocks[i] = block{
			pageID: pageID{mysql.Atoi(r[1]), mysql.Atoi(r[2])}, pos: mysql.Atoi(r[0]), old: r[3] == "YES", clock: mysql.Atoi(r[4]),
			access: mysql.Atoi(r[5]), oldest: mysql.Atoi(r[6]), newest: mysql.Atoi(r[7]), pageType: r[8],
		}
	}
	slices.SortFunc(blocks, func(a, b block) int { return cmp.Compare(b.pos, a.pos) })
	return blocks
}

// place は、ページが並びの何番目にあるかを 0 から数えて返す
func place(blocks []block, space, page int) int {
	i := slices.IndexFunc(blocks, func(b block) bool { return b.pageID == pageID{space, page} })
	if i < 0 {
		mysql.Fail("page %d,%d is not in the LRU list", space, page)
	}
	return i
}

func find(blocks []block, space, page int) block { return blocks[place(blocks, space, page)] }

// firstOld は、Old Sublist の先頭が並びの何番目にあるかを 0 から数えて返す
func firstOld(blocks []block) int {
	i := slices.IndexFunc(blocks, isOld)
	if i < 0 {
		mysql.Fail("the LRU list has no old block")
	}
	return i
}

func isOld(b block) bool { return b.old }

func isDirty(b block) bool { return b.oldest > 0 }

func count[T any](values []T, ok func(T) bool) int {
	n := 0
	for _, v := range values {
		if ok(v) {
			n++
		}
	}
	return n
}

func filter[T any](values []T, ok func(T) bool) []T {
	var kept []T
	for _, v := range values {
		if ok(v) {
			kept = append(kept, v)
		}
	}
	return kept
}

// waitClean は、ダーティーページがない状態が続くまで待つ (パージがあとからページを変えることがある)
func waitClean(s *mysql.Session) {
	clean := 0
	mysql.WaitUntil("a buffer pool without dirty pages", 120*time.Second, 500*time.Millisecond, func() bool {
		if s.Status("Innodb_buffer_pool_pages_dirty") > 0 {
			clean = 0
		} else {
			clean++
		}
		return clean >= 4
	})
}

// createTable は、cmp.name を作り、ID が step ずつ増える rows 行を入れる
func createTable(s *mysql.Session, name string, rows, step int) {
	s.Query("create database if not exists cmp; drop table if exists cmp." + name)
	s.Query(fmt.Sprintf("create table cmp.%s (id int primary key, v varbinary(8000)) stats_persistent=1 stats_auto_recalc=0", name))
	insert(s, name, 1, rows, step)
}

func insert(s *mysql.Session, name string, first, last, step int) {
	s.Query(fmt.Sprintf("insert into cmp.%s with recursive n as (select %d i union all select i + 1 from n where i < %d) "+
		"select i * %d, repeat('a', %d) from n", name, first, last, step, rowBytes))
}

func spaceID(s *mysql.Session, name string) int {
	return s.Int(fmt.Sprintf("select space from information_schema.innodb_tables where name='cmp/%s'", name))
}

// leaves は、cmp.name のデータファイルの先頭の limit ページを読み、リーフページを ID の順に返す
func leaves(m *mysql.Server, name string, limit int) []leaf {
	return parseLeaves(m.Output(fmt.Sprintf("head -c %d %s/cmp/%s.ibd", limit*pageSize, mysql.DataDir, name)))
}

func parseLeaves(raw []byte) []leaf {
	var found []leaf
	for no := range len(raw) / pageSize {
		p := raw[no*pageSize : (no+1)*pageSize]
		pageType, level, records := u16(p, 24), u16(p, 64), u16(p, 54)
		if pageType != 17855 || level != 0 || records == 0 {
			continue
		}
		first, second := recordIDs(p, records)
		found = append(found, leaf{page: no, prev: u32(p, 8), next: u32(p, 12), firstID: first, readID: second})
	}
	slices.SortFunc(found, func(a, b leaf) int { return cmp.Compare(a.firstID, b.firstID) })
	return found
}

// recordIDs は、ページの 1 番目と 2 番目のレコードの ID を返す (1 件だけなら同じ値)
func recordIDs(p []byte, records int) (first, second int) {
	at := 99
	next := func() int {
		at += int(int16(binary.BigEndian.Uint16(p[at-2:]))) //nolint:gosec // 次のレコードまでの符号付きの差
		return u32(p, at) ^ 0x80000000
	}
	first = next()
	if records == 1 {
		return first, first
	}
	return first, next()
}

func u16(p []byte, at int) int { return int(binary.BigEndian.Uint16(p[at:])) }

func u32(p []byte, at int) int { return int(binary.BigEndian.Uint32(p[at:])) }

// readPage は、cmp.name のデータファイルの no 番のページを返す
func readPage(m *mysql.Server, name string, no int) []byte {
	return m.Output(fmt.Sprintf("tail -c +%d %s/cmp/%s.ibd | head -c %d", no*pageSize+1, mysql.DataDir, name, pageSize))
}

// read は、主キーで 1 行ずつ読み、渡した順にページへアクセスする
func read(s *mysql.Session, name string, pages ...leaf) {
	for part := range slices.Chunk(pages, 500) {
		statements := make([]string, len(part))
		for i, l := range part {
			statements[i] = fmt.Sprintf("select length(v) into @x from cmp.%s where id=%d", name, l.readID)
		}
		s.Query(strings.Join(statements, ";"))
	}
}
