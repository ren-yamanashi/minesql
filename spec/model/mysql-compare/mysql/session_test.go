package mysql

import (
	"bufio"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestReadRows(t *testing.T) {
	t.Run("終わりの行までの行を、タブで分けて返し、続きは残す", func(t *testing.T) {
		// GIVEN
		from := bufio.NewReader(strings.NewReader("1\ta\n2\tb\n@@end@@\n3\n@@end@@\n"))

		// WHEN
		first, err1 := readRows(from)
		second, err2 := readRows(from)

		// THEN
		if want := [][]string{{"1", "a"}, {"2", "b"}}; err1 != nil || !reflect.DeepEqual(first, want) {
			t.Errorf("first = %v, %v, want %v", first, err1, want)
		}
		if want := [][]string{{"3"}}; err2 != nil || !reflect.DeepEqual(second, want) {
			t.Errorf("second = %v, %v, want %v", second, err2, want)
		}
	})

	t.Run("終わりの行の前に切れると、そこまでの行と誤りを返す", func(t *testing.T) {
		// WHEN
		rows, err := readRows(bufio.NewReader(strings.NewReader("1\nERROR 2013")))

		// THEN
		if want := [][]string{{"1"}, {"ERROR 2013"}}; err == nil || !reflect.DeepEqual(rows, want) {
			t.Errorf("readRows = %v, %v, want %v and an error", rows, err, want)
		}
	})
}

func TestSession_Receive(t *testing.T) {
	received := func(allowError bool) ([][]string, error) {
		s := &Session{stdout: bufio.NewReader(strings.NewReader("ERROR 1064 (42000) at line 1: x\n@@end@@\n"))}
		var rows [][]string
		err := Try(func() { rows = s.Receive(allowError) })
		return rows, err
	}

	t.Run("MySQL のエラーで止まる", func(t *testing.T) {
		// WHEN
		_, err := received(false)

		// THEN
		if err == nil || !strings.HasPrefix(err.Error(), "ERROR 1064") {
			t.Errorf("err = %v, want ERROR 1064", err)
		}
	})

	t.Run("エラーを許すときは、行として返す", func(t *testing.T) {
		// WHEN
		rows, err := received(true)

		// THEN
		if err != nil || len(rows) != 1 {
			t.Errorf("Receive = %v, %v, want one row", rows, err)
		}
	})
}

func TestAtoi(t *testing.T) {
	t.Run("前後の空白を除いて読み、数でなければ止まる", func(t *testing.T) {
		// WHEN
		got := Atoi("12\n")
		err := Try(func() { Atoi("NULL") })

		// THEN
		if got != 12 || err == nil {
			t.Errorf("Atoi = %d, err = %v, want 12 and an error", got, err)
		}
	})
}

func TestWaitUntil(t *testing.T) {
	t.Run("成り立つまで繰り返す", func(t *testing.T) {
		// GIVEN
		calls := 0

		// WHEN
		err := Try(func() {
			WaitUntil("x", time.Minute, 0, func() bool { calls++; return calls == 3 })
		})

		// THEN
		if err != nil || calls != 3 {
			t.Errorf("calls = %d, err = %v, want 3 and nil", calls, err)
		}
	})

	t.Run("時間を過ぎると、待っていたものを述べて止まる", func(t *testing.T) {
		// WHEN
		err := Try(func() { WaitUntil("the end", time.Millisecond, time.Millisecond, func() bool { return false }) })

		// THEN
		if err == nil || !strings.Contains(err.Error(), "the end") {
			t.Errorf("err = %v, want one with the end", err)
		}
	})
}
