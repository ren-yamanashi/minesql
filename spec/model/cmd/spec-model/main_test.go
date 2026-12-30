package main

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRun(t *testing.T) {
	t.Run("review set にキーを渡すと、ディレクトリではなくキーとして扱う", func(t *testing.T) {
		// GIVEN
		models := t.TempDir()

		// WHEN
		_, err := run([]string{"review", "set", "property-review-none"}, models, "../..")

		// THEN
		assert.ErrorContains(t, err, "no module has the review property-review-none")
	})
}

func TestCheckModule(t *testing.T) {
	t.Run("行・名指し・細目・文に添える欄の問題を、すべて返す", func(t *testing.T) {
		// GIVEN
		m, err := readModel([]byte(`{
			"module": {"name": "m", "file": "docs/m.md", "source": {"section": "題", "lines": [1]}},
			"rules": {
				"a": {
					"links": [{"to": "rules.missing"}, {"to": "rules.a", "as": "refines"}],
					"quantities": [{"part": "cases.1"}],
					"source": {"section": "題", "lines": [1]}
				}
			}
		}`))
		require.NoError(t, err)

		// WHEN
		got := checkModule("models/m", module{model: m, text: "# 題\n\n- 引用されない行\n"})

		// THEN
		all := strings.Join(got, "\n")
		for _, want := range []string{
			"docs/m.md:",
			"models/m: rules.a names rules.missing, which is not an item of the model",
			"models/m: rules.a refines itself, directly or through other items",
			"models/m: rules.a puts quantities on cases.1, which the item does not have",
		} {
			assert.Contains(t, all, want)
		}
	})
}

func TestLoadModule(t *testing.T) {
	t.Run("モデルを書き出せなければ、CUE が述べた理由を返す", func(t *testing.T) {
		// WHEN
		_, err := loadModule("missing", ".")

		// THEN
		assert.ErrorContains(t, err, "missing")
	})
}
