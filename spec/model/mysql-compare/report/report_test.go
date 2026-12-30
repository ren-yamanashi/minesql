package report

import (
	"io"
	"reflect"
	"strings"
	"testing"
)

func TestReport_Add(t *testing.T) {
	t.Run("結果を足し、比べた内容を書く", func(t *testing.T) {
		// GIVEN
		var out strings.Builder
		r := New(&out)

		// WHEN
		r.Add([]string{"rules.a", "rules.b"}, "読む", "1", "2", false)

		// THEN
		if want := "[不一致] rules.a rules.b\n    操作: 読む\n    決まる値: 1\n    観測: 2\n"; out.String() != want {
			t.Errorf("out = %q, want %q", out.String(), want)
		}
		if len(r.Mismatches()) != 1 {
			t.Errorf("Mismatches = %v, want one", r.Mismatches())
		}
	})
}

func TestReport_Twice(t *testing.T) {
	// repeat は、1 回目から順に matches のとおりに一致する比較を Twice で動かす
	repeat := func(matches ...bool) (*Report, int) {
		r, calls := New(io.Discard), 0
		r.Add([]string{"rules.before"}, "", "", "", true)
		r.Twice(func() {
			r.Add([]string{"rules.a", "rules.b"}, "", "", []string{"1 回目", "2 回目"}[calls], matches[calls])
			calls++
		})
		return r, calls
	}

	t.Run("一致すれば、動かし直さない", func(t *testing.T) {
		// WHEN
		r, calls := repeat(true)

		// THEN
		if calls != 1 || len(r.Results) != 2 || len(r.Retried) != 0 {
			t.Errorf("calls = %d, report = %+v, want 1 call, 2 results and no retry", calls, r)
		}
	})

	t.Run("一致しなければ動かし直し、2 回目の結果と、1 回目の観測を残す", func(t *testing.T) {
		// WHEN
		r, calls := repeat(false, true)

		// THEN
		if calls != 2 || len(r.Results) != 2 || len(r.Mismatches()) != 0 {
			t.Errorf("calls = %d, report = %+v, want 2 calls and 2 matched results", calls, r)
		}
		if want := map[string]string{"rules.a rules.b": "1 回目"}; !reflect.DeepEqual(r.Retried, want) {
			t.Errorf("Retried = %v, want %v", r.Retried, want)
		}
	})

	t.Run("2 回目も一致しなければ、不一致として残す", func(t *testing.T) {
		// WHEN
		r, calls := repeat(false, false)

		// THEN
		if calls != 2 || len(r.Mismatches()) != 1 {
			t.Errorf("calls = %d, Mismatches = %v, want 2 calls and one", calls, r.Mismatches())
		}
	})
}

func TestReport_Compared(t *testing.T) {
	t.Run("項目の ID を、部分の名前を除いて 1 つずつ、順に返す", func(t *testing.T) {
		// GIVEN
		r := New(io.Discard)
		r.Add([]string{"rules.b#rows.1", "rules.a"}, "", "", "", true)
		r.Add([]string{"rules.b"}, "", "", "", true)

		// WHEN
		got := r.Compared()

		// THEN
		if want := []string{"rules.a", "rules.b"}; !reflect.DeepEqual(got, want) {
			t.Errorf("Compared = %v, want %v", got, want)
		}
	})
}
