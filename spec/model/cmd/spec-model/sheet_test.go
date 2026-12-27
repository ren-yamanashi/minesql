package main

import (
	"strings"
	"testing"
)

func TestSheet(t *testing.T) {
	text := strings.Join([]string{
		"# 題",      // 1
		"- 一つ目",    // 2
		"  - 補足",   // 3
		"- 二つ目",    // 4
		"- 入れない行",  // 5
		"- <a> の行", // 6
	}, "\n")

	t.Run("項目を出どころの行の順に並べ、行の文と、出どころを除いた項目の中身を書く", func(t *testing.T) {
		// GIVEN
		m := model{
			file: "docs/m.md",
			sources: []source{
				{item: "rules.a", section: "題", lines: []int{4}},
				{item: "rules.b", section: "題", lines: []int{2, 3}},
			},
			items: map[string]map[string]any{
				"rules.a": {"statement": "二つ目", "source": map[string]any{"section": "題", "lines": []any{float64(4)}}},
				"rules.b": {"statement": "一つ目"},
			},
		}

		// WHEN
		got, err := sheet(text, m, nil)

		// THEN
		if err != nil {
			t.Fatalf("sheet: %v", err)
		}
		want := strings.Join([]string{
			"# docs/m.md",
			"",
			"## rules.b (題)",
			"",
			"2: - 一つ目",
			"3:   - 補足",
			"",
			"{",
			`  "statement": "一つ目"`,
			"}",
			"",
			"## rules.a (題)",
			"",
			"4: - 二つ目",
			"",
			"{",
			`  "statement": "二つ目"`,
			"}",
			"",
		}, "\n")
		if got != want {
			t.Errorf("sheet =\n%s\nwant\n%s", got, want)
		}
	})

	t.Run("複数の節を出どころにする項目を、節を並べた 1 つの見出しと、行番号の順の行で書く", func(t *testing.T) {
		// GIVEN
		m := model{
			file: "docs/m.md",
			sources: []source{
				{item: "rules.a", section: "後の節", lines: []int{4}},
				{item: "rules.a", section: "題", lines: []int{2}},
			},
			items: map[string]map[string]any{"rules.a": {"statement": "二つ"}},
		}

		// WHEN
		got, err := sheet(text, m, nil)

		// THEN
		if err != nil {
			t.Fatalf("sheet: %v", err)
		}
		want := strings.Join([]string{
			"# docs/m.md",
			"",
			"## rules.a (後の節, 題)",
			"",
			"2: - 一つ目",
			"4: - 二つ目",
			"",
			"{",
			`  "statement": "二つ"`,
			"}",
			"",
		}, "\n")
		if got != want {
			t.Errorf("sheet =\n%s\nwant\n%s", got, want)
		}
	})

	t.Run("出どころを持たない項目を、行を指していないと分かる見出しで書く", func(t *testing.T) {
		// GIVEN
		m := model{
			file:      "docs/m.md",
			unsourced: []string{"elements.e"},
			items:     map[string]map[string]any{"elements.e": {"summary": "木構造"}},
		}

		// WHEN
		got, err := sheet(text, m, nil)

		// THEN
		if err != nil {
			t.Fatalf("sheet: %v", err)
		}
		want := strings.Join([]string{
			"# docs/m.md",
			"",
			"## elements.e (cites no line)",
			"",
			"{",
			`  "summary": "木構造"`,
			"}",
			"",
		}, "\n")
		if got != want {
			t.Errorf("sheet =\n%s\nwant\n%s", got, want)
		}
	})

	t.Run("入れない行を、理由と入れない部分を添えて最後に書く", func(t *testing.T) {
		// GIVEN
		m := model{
			file: "docs/m.md",
			excluded: []excluded{
				{id: "part", lines: []int{2}, partial: true, part: "括弧の注記", reason: "y"},
				{id: "whole", lines: []int{5}, reason: "x"},
			},
		}

		// WHEN
		got, err := sheet(text, m, nil)

		// THEN
		if err != nil {
			t.Fatalf("sheet: %v", err)
		}
		want := strings.Join([]string{
			"# docs/m.md",
			"",
			"## excluded.part",
			"",
			"part: 括弧の注記",
			"reason: y",
			"",
			"2: - 一つ目",
			"",
			"## excluded.whole",
			"",
			"reason: x",
			"",
			"5: - 入れない行",
			"",
		}, "\n")
		if got != want {
			t.Errorf("sheet =\n%s\nwant\n%s", got, want)
		}
	})

	t.Run("項目の中身の記号を、別の書き方に置き換えずに書く", func(t *testing.T) {
		// GIVEN
		m := model{
			file:    "docs/m.md",
			sources: []source{{item: "rules.c", section: "題", lines: []int{6}}},
			items:   map[string]map[string]any{"rules.c": {"statement": "<a> の行"}},
		}

		// WHEN
		got, err := sheet(text, m, nil)

		// THEN
		if err != nil {
			t.Fatalf("sheet: %v", err)
		}
		if !strings.Contains(got, `"statement": "<a> の行"`) {
			t.Errorf("sheet =\n%s\nwant it to keep <a> as written", got)
		}
	})

	t.Run("節を渡すと、最も上の行がその節にある項目と、その節の入れない行だけを書き、紙に無い名指しの先を文字列の欄だけで並べる", func(t *testing.T) {
		// GIVEN
		sectioned := strings.Join([]string{
			"# 題",       // 1
			"## 前の節",    // 2
			"- 一つ目",     // 3
			"- 二つ目",     // 4
			"- 入れない行 1", // 5
			"## 後の節",    // 6
			"- 三つ目",     // 7
			"- 四つ目",     // 8
			"- 入れない行 2", // 9
		}, "\n")
		m := model{
			file: "docs/m.md",
			sources: []source{
				{item: "rules.a", section: "前の節", lines: []int{3}},
				{item: "rules.b", section: "後の節", lines: []int{7}},
				{item: "rules.c", section: "前の節", lines: []int{4}},
				{item: "rules.c", section: "後の節", lines: []int{8}},
			},
			excluded: []excluded{
				{id: "front", lines: []int{5}, reason: "y"},
				{id: "notes", lines: []int{5, 9}, reason: "x"},
			},
			items: map[string]map[string]any{
				"rules.a": {
					"shape":      "invariant",
					"statement":  "一つ目",
					"sequence":   []any{"左", "右"},
					"quantities": []any{map[string]any{"subject": "数", "value": float64(1)}},
				},
				"rules.b": {
					"statement": "三つ目",
					"links":     []any{map[string]any{"to": "rules.a"}, map[string]any{"to": "rules.c"}},
				},
				"rules.c":    {"statement": "二つ目と四つ目"},
				"elements.e": {"summary": "木構造"},
			},
			unsourced: []string{"elements.e"},
		}

		// WHEN
		got, err := sheet(sectioned, m, []string{"後の節"})

		// THEN
		if err != nil {
			t.Fatalf("sheet: %v", err)
		}
		want := strings.Join([]string{
			"# docs/m.md",
			"",
			"## rules.b (後の節)",
			"",
			"7: - 三つ目",
			"",
			"{",
			`  "links": [`,
			"    {",
			`      "to": "rules.a"`,
			"    },",
			"    {",
			`      "to": "rules.c"`,
			"    }",
			"  ],",
			`  "statement": "三つ目"`,
			"}",
			"",
			"## excluded.notes",
			"",
			"reason: x",
			"",
			"9: - 入れない行 2",
			"",
			"## named items not in this sheet",
			"",
			`- rules.a: {"sequence":["左","右"],"shape":"invariant","statement":"一つ目"}`,
			`- rules.c: {"statement":"二つ目と四つ目"}`,
			"",
		}, "\n")
		if got != want {
			t.Errorf("sheet =\n%s\nwant\n%s", got, want)
		}
	})

	t.Run("仕様書に無い節を渡すと、エラーを返す", func(t *testing.T) {
		// GIVEN
		m := model{file: "docs/m.md"}

		// WHEN
		_, err := sheet(text, m, []string{"無い節"})

		// THEN
		if err == nil || !strings.Contains(err.Error(), `"無い節"`) {
			t.Errorf("sheet error = %v, want an error naming the section", err)
		}
	})
}
