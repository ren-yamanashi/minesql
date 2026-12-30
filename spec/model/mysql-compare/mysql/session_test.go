package mysql

import (
	"bufio"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestReceive(t *testing.T) {
	t.Run("MySQL のエラーで止まる", func(t *testing.T) {
		// GIVEN
		s := sessionWith("ERROR 1064 (42000) at line 1: x\n@@end@@\n")

		// WHEN
		err := Try(func() { s.Receive(false) })

		// THEN
		assert.ErrorContains(t, err, "ERROR 1064")
	})

	t.Run("エラーを許すときは、行として返す", func(t *testing.T) {
		// GIVEN
		s := sessionWith("ERROR 1064 (42000) at line 1: x\n@@end@@\n")

		// WHEN
		rows := s.Receive(true)

		// THEN
		assert.Equal(t, [][]string{{"ERROR 1064 (42000) at line 1: x"}}, rows)
	})
}

func TestReadRows(t *testing.T) {
	t.Run("終わりの行までの行を、タブで分けて返し、続きは残す", func(t *testing.T) {
		// GIVEN
		from := bufio.NewReader(strings.NewReader("1\ta\n2\tb\n@@end@@\n3\n@@end@@\n"))

		// WHEN
		first, err1 := readRows(from)
		second, err2 := readRows(from)

		// THEN
		assert.NoError(t, err1)
		assert.Equal(t, [][]string{{"1", "a"}, {"2", "b"}}, first)
		assert.NoError(t, err2)
		assert.Equal(t, [][]string{{"3"}}, second)
	})

	t.Run("終わりの行の前に切れると、そこまでの行と誤りを返す", func(t *testing.T) {
		// WHEN
		rows, err := readRows(bufio.NewReader(strings.NewReader("1\nERROR 2013")))

		// THEN
		assert.Error(t, err)
		assert.Equal(t, [][]string{{"1"}, {"ERROR 2013"}}, rows)
	})
}

func TestAtoi(t *testing.T) {
	t.Run("前後の空白を除いて読む", func(t *testing.T) {
		// WHEN
		got := Atoi("12\n")

		// THEN
		assert.Equal(t, 12, got)
	})

	t.Run("数でなければ止まる", func(t *testing.T) {
		// WHEN
		err := Try(func() { Atoi("NULL") })

		// THEN
		assert.Error(t, err)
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
		assert.NoError(t, err)
		assert.Equal(t, 3, calls)
	})

	t.Run("時間を過ぎると、待っていたものを述べて止まる", func(t *testing.T) {
		// WHEN
		err := Try(func() { WaitUntil("the end", time.Millisecond, time.Millisecond, func() bool { return false }) })

		// THEN
		assert.ErrorContains(t, err, "the end")
	})
}

// sessionWith は、output を返す接続を返す
func sessionWith(output string) *Session {
	return &Session{stdout: bufio.NewReader(strings.NewReader(output))}
}
