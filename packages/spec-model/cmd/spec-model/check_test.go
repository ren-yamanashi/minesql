package main

import (
	"reflect"
	"testing"
)

func TestReadModel(t *testing.T) {
	t.Run("項目の出どころと、入れない行の一覧を読む", func(t *testing.T) {
		// GIVEN
		data := []byte(`{
			"module": {"name": "m", "file": "docs/m.md", "source": {"section": "題", "lines": [1]}},
			"rules": {"r": {"of": "e", "source": {"section": "節", "lines": [3, 4]}}},
			"flows": {"f": {"steps": {"a": {"kind": "action"}}, "source": {"section": "節", "lines": [5]}}},
			"excluded": {
				"whole": {"lines": [6], "reason": "x"},
				"part": {"lines": [3], "part": "p", "reason": "y"}
			}
		}`)

		// WHEN
		m, err := readModel(data)

		// THEN
		if err != nil {
			t.Fatalf("readModel: %v", err)
		}
		wantSources := []source{
			{item: "flows.f", section: "節", lines: []int{5}},
			{item: "module", section: "題", lines: []int{1}},
			{item: "rules.r", section: "節", lines: []int{3, 4}},
		}
		wantExcluded := []excluded{
			{id: "part", lines: []int{3}, partial: true, part: "p", reason: "y"},
			{id: "whole", lines: []int{6}, partial: false, reason: "x"},
		}
		if m.file != "docs/m.md" {
			t.Errorf("file = %q, want %q", m.file, "docs/m.md")
		}
		if !reflect.DeepEqual(m.sources, wantSources) {
			t.Errorf("sources = %+v, want %+v", m.sources, wantSources)
		}
		if !reflect.DeepEqual(m.excluded, wantExcluded) {
			t.Errorf("excluded = %+v, want %+v", m.excluded, wantExcluded)
		}
	})

	t.Run("項目の中身を項目の位置から引けるようにし、出どころを持たない項目の位置を集める", func(t *testing.T) {
		// GIVEN
		data := []byte(`{
			"module": {"name": "m", "file": "docs/m.md"},
			"rules": {"r": {"of": "e", "source": {"section": "節", "lines": [3]}}},
			"terms": {"t": {"name": "語"}}
		}`)

		// WHEN
		m, err := readModel(data)

		// THEN
		if err != nil {
			t.Fatalf("readModel: %v", err)
		}
		want := map[string]map[string]any{
			"rules.r": {"of": "e", "source": map[string]any{"section": "節", "lines": []any{float64(3)}}},
			"terms.t": {"name": "語"},
		}
		if !reflect.DeepEqual(m.items, want) {
			t.Errorf("items = %+v, want %+v", m.items, want)
		}
		if wantUnsourced := []string{"terms.t"}; !reflect.DeepEqual(m.unsourced, wantUnsourced) {
			t.Errorf("unsourced = %v, want %v", m.unsourced, wantUnsourced)
		}
	})

	t.Run("節ごとの出どころの並びを、節ごとの出どころとして読む", func(t *testing.T) {
		// GIVEN
		data := []byte(`{
			"module": {"name": "m", "file": "docs/m.md"},
			"rules": {"r": {"source": [
				{"section": "節 1", "lines": [3]},
				{"section": "節 2", "lines": [8, 9]}
			]}}
		}`)

		// WHEN
		m, err := readModel(data)

		// THEN
		if err != nil {
			t.Fatalf("readModel: %v", err)
		}
		want := []source{
			{item: "rules.r", section: "節 1", lines: []int{3}},
			{item: "rules.r", section: "節 2", lines: []int{8, 9}},
		}
		if !reflect.DeepEqual(m.sources, want) {
			t.Errorf("sources = %+v, want %+v", m.sources, want)
		}
	})

	t.Run("module.file が無ければ誤りにする", func(t *testing.T) {
		// GIVEN
		data := []byte(`{"module": {"name": "m"}}`)

		// WHEN
		_, err := readModel(data)

		// THEN
		if err == nil {
			t.Error("readModel returned no error")
		}
	})
}

func TestCheck(t *testing.T) {
	s := spec{
		content: map[int]bool{1: true, 2: true, 3: true},
		section: map[int]string{1: "節", 2: "節", 3: "次の節"},
	}

	t.Run("確かめる行がすべて出どころか入れない行の一覧にあれば、食い違いを返さない", func(t *testing.T) {
		// GIVEN
		m := model{
			sources: []source{
				{item: "rules.a", section: "節", lines: []int{1}},
				{item: "rules.b", section: "次の節", lines: []int{3}},
			},
			excluded: []excluded{
				{id: "whole", lines: []int{2}},
				{id: "part", lines: []int{3}, partial: true},
			},
		}

		// WHEN
		problems := check(s, m)

		// THEN
		if len(problems) != 0 {
			t.Errorf("problems = %v, want none", problems)
		}
	})

	t.Run("どの項目の出どころにも入れない行の一覧にも無い行を返す", func(t *testing.T) {
		// GIVEN
		m := model{sources: []source{{item: "rules.a", section: "節", lines: []int{1, 2}}}}

		// WHEN
		problems := check(s, m)

		// THEN
		want := []string{"3: no item cites the line and excluded does not list it"}
		if !reflect.DeepEqual(problems, want) {
			t.Errorf("problems = %v, want %v", problems, want)
		}
	})

	t.Run("出どころの節が行の上の見出しと違う項目と、確かめる行ではない行を指す項目を返す", func(t *testing.T) {
		// GIVEN
		m := model{sources: []source{
			{item: "rules.a", section: "節", lines: []int{1, 2, 3}},
			{item: "rules.b", section: "節", lines: []int{9}},
		}}

		// WHEN
		problems := check(s, m)

		// THEN
		want := []string{
			`3: rules.a says section "節", but the line is under "次の節"`,
			"9: rules.b cites a line that is not a list item, a table row or a diagram line",
		}
		if !reflect.DeepEqual(problems, want) {
			t.Errorf("problems = %v, want %v", problems, want)
		}
	})

	t.Run("入れない行を項目が指しているときと、一部を入れない行をどの項目も指していないときを返す", func(t *testing.T) {
		// GIVEN
		m := model{
			sources: []source{
				{item: "rules.a", section: "節", lines: []int{1}},
			},
			excluded: []excluded{
				{id: "whole", lines: []int{1}},
				{id: "part", lines: []int{2}, partial: true},
				{id: "blank", lines: []int{8}},
			},
		}

		// WHEN
		problems := check(s, m)

		// THEN
		want := []string{
			"1: excluded.whole excludes the line, but an item cites it",
			"2: excluded.part excludes a part of the line, but no item cites the line",
			"2: no item cites the line and excluded does not list it",
			"3: no item cites the line and excluded does not list it",
			"8: excluded.blank lists a line that is not a list item, a table row or a diagram line",
		}
		if !reflect.DeepEqual(problems, want) {
			t.Errorf("problems = %v, want %v", problems, want)
		}
	})
}
