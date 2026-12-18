package main

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

const linkedModel = `{
	"elements": {"e": {"kinds": {"葉": {}}}},
	"layouts": {"l": {"fields": [{"name": "方向"}]}},
	"rules": {
		"table": {"rows": [{"key": ["LE"]}, {"key": ["上限", "等値"]}]},
		"trial": {"cases": [{"when": "a"}, {"when": "b"}], "otherwise": "c"}
	},
	"flows": {"f": {"steps": {"s": {"links": %s}}}}
}`

func linkedRoot(t *testing.T, links string) map[string]any {
	t.Helper()
	var root map[string]any
	data := []byte(strings.Replace(linkedModel, "%s", links, 1))
	if err := json.Unmarshal(data, &root); err != nil {
		t.Fatalf("parse: %v", err)
	}
	return root
}

func TestCheckLinks(t *testing.T) {
	t.Run("指す先の項目と部分がモデルにあれば、何も返さない", func(t *testing.T) {
		// GIVEN
		root := linkedRoot(t, `[
			{"to": "rules.table"},
			{"to": "elements.e", "part": "kinds.葉"},
			{"to": "layouts.l", "part": "fields.方向"},
			{"to": "rules.table", "part": "rows.LE"},
			{"to": "rules.table", "part": "rows.上限 / 等値"},
			{"to": "rules.trial", "part": "cases.2"},
			{"to": "rules.trial", "part": "otherwise"},
			{"to": "flows.f", "part": "steps.s"}
		]`)

		// WHEN
		got := checkLinks(root)

		// THEN
		if len(got) != 0 {
			t.Errorf("checkLinks = %v, want none", got)
		}
	})

	t.Run("指す先の項目がモデルに無ければ、名指しした項目と指す先を返す", func(t *testing.T) {
		// GIVEN
		root := linkedRoot(t, `[{"to": "rules.missing"}, {"to": "nowhere"}]`)

		// WHEN
		got := checkLinks(root)

		// THEN
		want := []string{
			"flows.f names nowhere, which is not an item of the model",
			"flows.f names rules.missing, which is not an item of the model",
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("checkLinks = %v, want %v", got, want)
		}
	})

	t.Run("指す先の項目に部分が無ければ、名指しした項目と部分を返す", func(t *testing.T) {
		// GIVEN
		root := linkedRoot(t, `[
			{"to": "elements.e", "part": "kinds.枝"},
			{"to": "rules.trial", "part": "cases.3"},
			{"to": "rules.table", "part": "rows.GE"},
			{"to": "rules.table", "part": "otherwise"},
			{"to": "rules.table", "part": "steps.s"}
		]`)

		// WHEN
		got := checkLinks(root)

		// THEN
		want := []string{
			"flows.f names cases.3 of rules.trial, which the item does not have",
			"flows.f names kinds.枝 of elements.e, which the item does not have",
			"flows.f names otherwise of rules.table, which the item does not have",
			"flows.f names rows.GE of rules.table, which the item does not have",
			"flows.f names steps.s of rules.table, which the item does not have",
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("checkLinks = %v, want %v", got, want)
		}
	})
}
