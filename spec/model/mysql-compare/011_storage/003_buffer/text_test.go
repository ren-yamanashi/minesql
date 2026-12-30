package buffer

import "testing"

func TestJoin(t *testing.T) {
	t.Run("読点でつなぐ", func(t *testing.T) {
		// WHEN
		got := join([]string{"a", "b"}, quoted)

		// THEN
		if want := "`a`、`b`"; got != want {
			t.Errorf("join = %q, want %q", got, want)
		}
	})
}

func TestClip(t *testing.T) {
	t.Run("文字の数で切り、足りなければそのまま返す", func(t *testing.T) {
		// WHEN
		cut, whole := clip("あいう", 2), clip("あ", 2)

		// THEN
		if cut != "あい" || whole != "あ" {
			t.Errorf("clip = %q, %q, want あい, あ", cut, whole)
		}
	})
}

func TestBefore(t *testing.T) {
	t.Run("最初の印より前を返し、印が無ければ全体を返す", func(t *testing.T) {
		// WHEN
		cut, whole := before("done at 1 at 2", " at "), before("done", " at ")

		// THEN
		if cut != "done" || whole != "done" {
			t.Errorf("before = %q, %q, want done", cut, whole)
		}
	})
}

func TestLetter(t *testing.T) {
	t.Run("z の次は a に戻る", func(t *testing.T) {
		// WHEN
		last, next := letter(25), letter(26)

		// THEN
		if last != "z" || next != "a" {
			t.Errorf("letter = %q, %q, want z, a", last, next)
		}
	})
}
