package buffer

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCopiesFirst(t *testing.T) {
	copied := event{op: "write", file: listFile, bytes: 2 * pageSize, start: 0, end: 10}

	t.Run("どのページの前にも写しが書き終わっていれば、成り立つことと、ページの数を返す", func(t *testing.T) {
		// WHEN
		ok, pages := copiesFirst([]event{copied, pageWrite(bigFile, 10), pageWrite("undo_001", 12), {op: "sync", file: bigFile, start: 13}})

		// THEN
		assert.True(t, ok)
		assert.Equal(t, 2, pages)
	})

	t.Run("写しの数よりページが多ければ、成り立たない", func(t *testing.T) {
		// WHEN
		ok, _ := copiesFirst([]event{copied, pageWrite(bigFile, 10), pageWrite(bigFile, 12), pageWrite(bigFile, 14)})

		// THEN
		assert.False(t, ok)
	})

	t.Run("写しの途中でページを書けば、成り立たない", func(t *testing.T) {
		// WHEN
		ok, _ := copiesFirst([]event{copied, pageWrite(bigFile, 9)})

		// THEN
		assert.False(t, ok)
	})
}

func TestShownTime(t *testing.T) {
	t.Run("ピコ秒の時刻を、base からのミリ秒で返す", func(t *testing.T) {
		// WHEN
		got := shownTime(&event{start: 3e9, end: 45e8}, 1e9)

		// THEN
		assert.Equal(t, "2.00〜3.50 ミリ秒", got)
	})

	t.Run("読み書きが無ければ「なし」を返す", func(t *testing.T) {
		// WHEN
		got := shownTime(nil, 0)

		// THEN
		assert.Equal(t, "なし", got)
	})
}

func TestParseSlots(t *testing.T) {
	t.Run("ページごとに、番号、テーブルスペース ID、ページ番号を読む", func(t *testing.T) {
		// GIVEN
		raw := make([]byte, 2*pageSize)
		binary.BigEndian.PutUint32(raw[pageSize+4:], 7)
		binary.BigEndian.PutUint32(raw[pageSize+34:], 5)

		// WHEN
		got := parseSlots(raw)

		// THEN
		assert.Equal(t, []slot{{no: 0, raw: raw[:pageSize]}, {no: 1, space: 5, page: 7, raw: raw[pageSize:]}}, got)
	})
}

func TestParseOpenFiles(t *testing.T) {
	t.Run("8 進数のフラグに direct が立つファイルを見分け、フラグの無いファイルは返さない", func(t *testing.T) {
		// GIVEN
		links := "lrwx------ 1 root root 64 Jan 1 00:00 10 -> /data/a.ibd\n" +
			"lrwx------ 1 root root 64 Jan 1 00:00 11 -> /data/b.ibd\n" +
			"lrwx------ 1 root root 64 Jan 1 00:00 12 -> /data/c.ibd\n"
		flags := "/proc/1/fdinfo/10:flags:\t0140002\n/proc/1/fdinfo/11:flags:\t0100002\n"

		// WHEN
		got := parseOpenFiles(links, flags, 0o40000)

		// THEN
		assert.Equal(t, []openFile{{"/data/a.ibd", true}, {"/data/b.ibd", false}}, got)
	})
}

// pageWrite は、start に始まる、file への 1 ページの書き込みを返す
func pageWrite(file string, start int) event {
	return event{op: "write", file: file, bytes: pageSize, start: start, end: start + 1}
}
