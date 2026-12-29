package main

import "testing"

func TestItemDigests(t *testing.T) {
	digest := func(t *testing.T, item map[string]any) string {
		t.Helper()
		digests, err := itemDigests(map[string]any{"rules": map[string]any{"r": item}})
		if err != nil {
			t.Fatalf("itemDigests: %v", err)
		}
		return digests["rules.r"]
	}

	t.Run("項目の述べる内容が変われば、ハッシュが変わる", func(t *testing.T) {
		// GIVEN
		before := map[string]any{"statement": "s", "notes": []any{"n"}}
		after := map[string]any{"statement": "s", "notes": []any{"m"}}

		// WHEN
		first, second := digest(t, before), digest(t, after)

		// THEN
		if first == second {
			t.Errorf("both digests are %s", first)
		}
	})

	t.Run("出どころの行と名指しだけが変わっても、ハッシュは変わらない", func(t *testing.T) {
		// GIVEN
		before := map[string]any{"statement": "s", "source": map[string]any{"lines": []any{1.0}}}
		after := map[string]any{"statement": "s", "source": map[string]any{"lines": []any{2.0}}, "links": []any{"l"}, "refs": []any{"x"}}

		// WHEN
		first, second := digest(t, before), digest(t, after)

		// THEN
		if first != second {
			t.Errorf("digests are %s and %s, want the same", first, second)
		}
	})
}
