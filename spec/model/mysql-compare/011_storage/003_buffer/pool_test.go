package buffer

import (
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
)

// indexPage は、ids のレコードを逆順に置いたインデックスページを返す
func indexPage(level, prev, next uint16, ids ...uint32) []byte {
	p := make([]byte, pageSize)
	binary.BigEndian.PutUint32(p[8:], uint32(prev))
	binary.BigEndian.PutUint32(p[12:], uint32(next))
	binary.BigEndian.PutUint16(p[24:], 17855)
	binary.BigEndian.PutUint16(p[64:], level)
	at, record, records := uint16(99), uint16(1000), uint16(0)
	for _, id := range ids {
		binary.BigEndian.PutUint16(p[at-2:], record-at)
		binary.BigEndian.PutUint32(p[record:], id^0x80000000)
		at, record, records = record, record-100, records+1
	}
	binary.BigEndian.PutUint16(p[54:], records)
	return p
}

func TestParseLeaves(t *testing.T) {
	t.Run("リーフページだけを、先頭の ID の順に返す", func(t *testing.T) {
		// GIVEN
		var raw []byte
		for _, p := range [][]byte{
			make([]byte, pageSize),
			indexPage(0, 3, 0, 40, 50, 60),
			indexPage(1, 0, 0, 1, 40),
			indexPage(0, 0, 1, 7),
			indexPage(0, 0, 0),
		} {
			raw = append(raw, p...)
		}

		// WHEN
		got := parseLeaves(raw)

		// THEN
		want := []leaf{{page: 3, prev: 0, next: 1, firstID: 7, readID: 7}, {page: 1, prev: 3, next: 0, firstID: 40, readID: 50}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("parseLeaves = %+v, want %+v", got, want)
		}
	})
}

func TestPlace(t *testing.T) {
	blocks := []block{{pageID: pageID{1, 5}}, {pageID: pageID{2, 5}, old: true}}

	t.Run("テーブルスペースとページ番号の両方が合うブロックの位置を返す", func(t *testing.T) {
		// WHEN
		got := place(blocks, 2, 5)

		// THEN
		if got != 1 {
			t.Errorf("place = %d, want 1", got)
		}
	})

	t.Run("ページが無ければ止まる", func(t *testing.T) {
		// WHEN
		err := mysql.Try(func() { place(blocks, 1, 6) })

		// THEN
		if err == nil {
			t.Error("place did not fail")
		}
	})
}

func TestFirstOld(t *testing.T) {
	t.Run("最初の古いブロックの位置を返し、無ければ止まる", func(t *testing.T) {
		// WHEN
		got := firstOld([]block{{}, {old: true}, {old: true}})
		err := mysql.Try(func() { firstOld([]block{{}}) })

		// THEN
		if got != 1 || err == nil {
			t.Errorf("firstOld = %d, err = %v, want 1 and an error", got, err)
		}
	})
}
