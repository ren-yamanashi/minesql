package buffer

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestJoin(t *testing.T) {
	t.Run("読点でつなぐ", func(t *testing.T) {
		// WHEN
		got := join([]string{"a", "b"}, quoted)

		// THEN
		assert.Equal(t, "`a`、`b`", got)
	})
}

func TestClip(t *testing.T) {
	t.Run("文字の数で切る", func(t *testing.T) {
		// WHEN
		got := clip("あいう", 2)

		// THEN
		assert.Equal(t, "あい", got)
	})

	t.Run("文字の数が足りなければ、そのまま返す", func(t *testing.T) {
		// WHEN
		got := clip("あ", 2)

		// THEN
		assert.Equal(t, "あ", got)
	})
}

func TestBefore(t *testing.T) {
	t.Run("最初の印より前を返す", func(t *testing.T) {
		// WHEN
		got := before("done at 1 at 2", " at ")

		// THEN
		assert.Equal(t, "done", got)
	})

	t.Run("印が無ければ全体を返す", func(t *testing.T) {
		// WHEN
		got := before("done", " at ")

		// THEN
		assert.Equal(t, "done", got)
	})
}

func TestLetter(t *testing.T) {
	t.Run("z の次は a に戻る", func(t *testing.T) {
		// WHEN
		last, next := letter(25), letter(26)

		// THEN
		assert.Equal(t, "z", last)
		assert.Equal(t, "a", next)
	})
}
