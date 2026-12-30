package buffer

import (
	"encoding/binary"
	"reflect"
	"testing"
)

func TestCopiesFirst(t *testing.T) {
	copied := event{op: "write", file: listFile, bytes: 2 * pageSize, start: 0, end: 10}
	page := func(file string, start int) event {
		return event{op: "write", file: file, bytes: pageSize, start: start, end: start + 1}
	}

	t.Run("どのページの前にも写しが書き終わっていれば、成り立つことと、ページの数を返す", func(t *testing.T) {
		// WHEN
		ok, pages := copiesFirst([]event{copied, page(bigFile, 10), page("undo_001", 12), {op: "sync", file: bigFile, start: 13}})

		// THEN
		if !ok || pages != 2 {
			t.Errorf("copiesFirst = %v, %d, want true, 2", ok, pages)
		}
	})

	t.Run("写しの数よりページが多いか、写しの途中でページを書けば、成り立たない", func(t *testing.T) {
		// WHEN
		more, _ := copiesFirst([]event{copied, page(bigFile, 10), page(bigFile, 12), page(bigFile, 14)})
		early, _ := copiesFirst([]event{copied, page(bigFile, 9)})

		// THEN
		if more || early {
			t.Errorf("copiesFirst = %v, %v, want false, false", more, early)
		}
	})
}

func TestShownTime(t *testing.T) {
	t.Run("ピコ秒の時刻を、base からのミリ秒で返す", func(t *testing.T) {
		// WHEN
		got, none := shownTime(&event{start: 3e9, end: 45e8}, 1e9), shownTime(nil, 0)

		// THEN
		if got != "2.00〜3.50 ミリ秒" || none != "なし" {
			t.Errorf("shownTime = %q, %q", got, none)
		}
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
		want := []slot{{no: 0, raw: raw[:pageSize]}, {no: 1, space: 5, page: 7, raw: raw[pageSize:]}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("parseSlots returned %d slots, want slots 0 and 1 (space 5, page 7)", len(got))
		}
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
		if want := []openFile{{"/data/a.ibd", true}, {"/data/b.ibd", false}}; !reflect.DeepEqual(got, want) {
			t.Errorf("parseOpenFiles = %+v, want %+v", got, want)
		}
	})
}
