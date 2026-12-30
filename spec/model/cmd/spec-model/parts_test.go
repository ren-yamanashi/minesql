package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	require.NoError(t, json.Unmarshal([]byte(replacer.Replace(annotatedModel)), &root))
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
		assert.Empty(t, got)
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
		assert.Equal(t, want, got)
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
		assert.Equal(t, want, got)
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
		assert.Equal(t, want, got)
	})

	t.Run("MySQL と違う印の無い項目か部分について MySQL がどうするかを述べていれば、項目と、その部分を返す", func(t *testing.T) {
		// GIVEN
		root := map[string]any{"rules": map[string]any{
			"unmarked": map[string]any{"statement": "s", "inMySQL": []any{map[string]any{"text": "m"}}},
			"partly": map[string]any{
				"statement":        "s",
				"notes":            []any{"n"},
				"differsFromMySQL": []any{"notes.1"},
				"inMySQL": []any{
					map[string]any{"part": "notes.1", "text": "m"},
					map[string]any{"part": "statement", "text": "m"},
				},
			},
			"whole": map[string]any{
				"statement":        "s",
				"differsFromMySQL": true,
				"inMySQL":          []any{map[string]any{"text": "m"}, map[string]any{"part": "notes.1", "text": "m"}},
			},
		}}

		// WHEN
		got := checkParts(root)

		// THEN
		want := []string{
			"rules.partly says what MySQL does about statement, which is not marked as different from MySQL",
			"rules.unmarked says what MySQL does without the mark of the whole item",
			"rules.whole puts inMySQL on notes.1, which the item does not have",
		}
		assert.Equal(t, want, got)
	})
}
