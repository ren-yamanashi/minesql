package report

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAdd(t *testing.T) {
	t.Run("結果を足し、比べた内容を書く", func(t *testing.T) {
		// GIVEN
		var out strings.Builder
		r := New(&out)

		// WHEN
		r.Add([]string{"rules.a", "rules.b"}, "読む", "1", "2", false)

		// THEN
		assert.Equal(t, "[不一致] rules.a rules.b\n    操作: 読む\n    決まる値: 1\n    観測: 2\n", out.String())
		assert.Equal(t, []Result{{Items: []string{"rules.a", "rules.b"}, Expected: "1", Observed: "2"}}, r.Results)
	})
}

func TestTwice(t *testing.T) {
	t.Run("一致すれば、動かし直さない", func(t *testing.T) {
		// WHEN
		r, calls := repeat(true)

		// THEN
		assert.Equal(t, 1, calls)
		assert.Len(t, r.Results, 2)
		assert.Empty(t, r.Retried)
	})

	t.Run("一致しなければ動かし直し、2 回目の結果と、1 回目の観測を残す", func(t *testing.T) {
		// WHEN
		r, calls := repeat(false, true)

		// THEN
		assert.Equal(t, 2, calls)
		assert.Len(t, r.Results, 2)
		assert.Empty(t, r.Mismatches())
		assert.Equal(t, map[string]string{"rules.a rules.b": "1 回目"}, r.Retried)
	})

	t.Run("2 回目も一致しなければ、不一致として残す", func(t *testing.T) {
		// WHEN
		r, calls := repeat(false, false)

		// THEN
		assert.Equal(t, 2, calls)
		assert.Len(t, r.Mismatches(), 1)
	})
}

func TestMismatches(t *testing.T) {
	t.Run("一致しなかった結果だけを返す", func(t *testing.T) {
		// GIVEN
		r := New(io.Discard)
		r.Add([]string{"rules.a"}, "", "", "", true)
		r.Add([]string{"rules.b"}, "", "", "", false)

		// WHEN
		got := r.Mismatches()

		// THEN
		assert.Equal(t, []Result{{Items: []string{"rules.b"}}}, got)
	})
}

func TestCompared(t *testing.T) {
	t.Run("項目の ID を、部分の名前を除いて 1 つずつ、順に返す", func(t *testing.T) {
		// GIVEN
		r := New(io.Discard)
		r.Add([]string{"rules.b#rows.1", "rules.a"}, "", "", "", true)
		r.Add([]string{"rules.b"}, "", "", "", true)

		// WHEN
		got := r.Compared()

		// THEN
		assert.Equal(t, []string{"rules.a", "rules.b"}, got)
	})
}

// repeat は、1 回目から順に matches のとおりに一致する比較を Twice で動かし、動かした回数を返す
func repeat(matches ...bool) (*Report, int) {
	r, calls := New(io.Discard), 0
	r.Add([]string{"rules.before"}, "", "", "", true)
	r.Twice(func() {
		r.Add([]string{"rules.a", "rules.b"}, "", "", []string{"1 回目", "2 回目"}[calls], matches[calls])
		calls++
	})
	return r, calls
}
