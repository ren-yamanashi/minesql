package main

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

const annotatedModel = `{
	"rules": {
		"r": {
			"statement": "s",
			"notes": ["n"],
			"cases": [{"when": "a"}, {"when": "b"}],
			"rows": [{"key": ["LE"], "value": ["v"], "examples": %ROW%}],
			"quantities": %ITEM%
		}
	},
	"flows": {"f": {"steps": {"s": {"text": "t", "latches": %STEP%}}}}
}`

func annotatedRoot(t *testing.T, item, row, step string) map[string]any {
	t.Helper()
	replacer := strings.NewReplacer("%ITEM%", item, "%ROW%", row, "%STEP%", step)
	var root map[string]any
	if err := json.Unmarshal([]byte(replacer.Replace(annotatedModel)), &root); err != nil {
		t.Fatalf("parse: %v", err)
	}
	return root
}

func TestCheckParts(t *testing.T) {
	t.Run("part の指す先が、欄を持つ項目・行・手順にあれば、何も返さない", func(t *testing.T) {
		// GIVEN
		root := annotatedRoot(t,
			`[{"subject": "q"}, {"part": "statement"}, {"part": "notes.1"}, {"part": "cases.2"}, {"part": "rows.LE"}]`,
			`[{"part": "value"}]`,
			`[{"part": "text"}]`,
		)

		// WHEN
		got := checkParts(root)

		// THEN
		if len(got) != 0 {
			t.Errorf("checkParts = %v, want none", got)
		}
	})

	t.Run("part の指す先が無ければ、項目と、欄の名前と、part を返す", func(t *testing.T) {
		// GIVEN
		root := annotatedRoot(t,
			`[{"part": "then"}, {"part": "notes.2"}, {"part": "cases.3"}]`,
			`[{"part": "statement"}]`,
			`[{"part": "question"}]`,
		)

		// WHEN
		got := checkParts(root)

		// THEN
		want := []string{
			"flows.f puts latches on question, which the item does not have",
			"rules.r puts examples on statement, which the item does not have",
			"rules.r puts quantities on cases.3, which the item does not have",
			"rules.r puts quantities on notes.2, which the item does not have",
			"rules.r puts quantities on then, which the item does not have",
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("checkParts = %v, want %v", got, want)
		}
	})

	t.Run("名指しの from の指す先が無ければ、項目と、欄の名前と、from を返す", func(t *testing.T) {
		// GIVEN
		root := map[string]any{"rules": map[string]any{"r": map[string]any{
			"statement": "s",
			"links": []any{
				map[string]any{"to": "rules.x", "from": "statement"},
				map[string]any{"to": "rules.y", "from": "exceptions.1"},
			},
		}}}

		// WHEN
		got := checkParts(root)

		// THEN
		want := []string{"rules.r puts links on exceptions.1, which the item does not have"}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("checkParts = %v, want %v", got, want)
		}
	})

	t.Run("MySQL と違う部分の並びの指す先が無ければ、項目と、指す先を返し、項目の全体の印は返さない", func(t *testing.T) {
		// GIVEN
		root := map[string]any{"rules": map[string]any{
			"r": map[string]any{
				"statement":        "s",
				"rows":             []any{map[string]any{"key": []any{"LE"}}},
				"differsFromMySQL": []any{"statement", "rows.LE", "rows.GE"},
			},
			"whole": map[string]any{"statement": "s", "differsFromMySQL": true},
		}}

		// WHEN
		got := checkParts(root)

		// THEN
		want := []string{"rules.r marks rows.GE as different from MySQL, which the item does not have"}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("checkParts = %v, want %v", got, want)
		}
	})
}
