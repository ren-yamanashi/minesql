package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func comparedRoot() map[string]any {
	return map[string]any{
		"module": map[string]any{"name": "m"},
		"rules": map[string]any{
			"same":    map[string]any{"statement": "s"},
			"differs": map[string]any{"statement": "s", "differsFromMySQL": true},
			"partly":  map[string]any{"statement": "s", "notes": []any{"n"}, "differsFromMySQL": []any{"notes.1"}},
		},
		"references": map[string]any{"r": map[string]any{"title": "t"}},
	}
}

func TestReadComparison(t *testing.T) {
	t.Run("スクリプトが名指しする項目と部分、理由、最後に比べたときのハッシュを読み、モデルの種類で始まらない文字列は読まない", func(t *testing.T) {
		// GIVEN
		dir := t.TempDir()
		files := map[string]string{
			"check_a.go":      `r.Add([]string{"rules.same", "rules.partly#rows.行 / 列"}, "performance_schema.threads")`,
			"check_a_test.go": `"rules.tested"`,
			"pool.go":         `"rules.ignored"`,
			"uncompared.json": `{"rules.other": "Not compared yet: x"}`,
			"compared.json":   `{"items": {"rules.same": "h"}}`,
		}
		for name, text := range files {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600))
		}

		// WHEN
		got, found, err := readComparison(dir, comparedRoot())

		// THEN
		require.NoError(t, err)
		require.True(t, found)
		want := comparison{
			named:      map[string][]string{"rules.same": {""}, "rules.partly": {"rows.行 / 列"}},
			uncompared: map[string]string{"rules.other": "Not compared yet: x"},
			compared:   map[string]string{"rules.same": "h"},
		}
		assert.Equal(t, want, got)
	})

	t.Run("比較のディレクトリが無ければ、見つからないことを返す", func(t *testing.T) {
		// WHEN
		_, found, err := readComparison(filepath.Join(t.TempDir(), "missing"), comparedRoot())

		// THEN
		assert.NoError(t, err)
		assert.False(t, found)
	})

	t.Run("理由の表が JSON でなければ、誤りにする", func(t *testing.T) {
		// GIVEN
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "uncompared.json"), []byte("{"), 0o600))

		// WHEN
		_, _, err := readComparison(dir, comparedRoot())

		// THEN
		assert.ErrorContains(t, err, "uncompared.json")
	})
}

func TestCheckComparison(t *testing.T) {
	t.Run("印の無い項目が、比較に名指しされるか理由を持てば、何も返さない", func(t *testing.T) {
		// GIVEN
		c := comparison{
			named:      map[string][]string{"rules.same": {"", "statement"}},
			uncompared: map[string]string{"rules.partly": "Read in the source of MySQL: buf0lru.cc"},
		}

		// WHEN
		got := checkComparison(comparedRoot(), c)

		// THEN
		assert.Empty(t, got)
	})

	t.Run("比較にも理由の表にも無い項目を返し、項目の全体が MySQL と違うものと、出典は返さない", func(t *testing.T) {
		// GIVEN
		c := comparison{named: map[string][]string{"rules.same": {""}}}

		// WHEN
		got := checkComparison(comparedRoot(), c)

		// THEN
		want := []string{"rules.partly is named by no comparison with MySQL and has no reason in uncompared.json"}
		assert.Equal(t, want, got)
	})

	t.Run("モデルに無い項目と部分の名指し、余る理由、形の違う理由を返す", func(t *testing.T) {
		// GIVEN
		c := comparison{
			named: map[string][]string{"rules.same": {"notes.1"}, "rules.gone": {""}},
			uncompared: map[string]string{
				"rules.same":    "Not compared yet: x",
				"rules.differs": "Not compared yet: x",
				"rules.partly":  "Not compared yet: ",
				"rules.old":     "Not compared yet: x",
			},
		}

		// WHEN
		got := strings.Join(checkComparison(comparedRoot(), c), "\n")

		// THEN
		for _, want := range []string{
			"rules.same is named by a comparison with MySQL and has a reason not to be compared",
			"a comparison with MySQL names notes.1 of rules.same, which the item does not have",
			"a comparison with MySQL names rules.gone, which is not an item of the model",
			"rules.differs differs from MySQL and needs no reason not to be compared",
			"the reason of rules.partly in uncompared.json does not start with",
			"uncompared.json has a reason for rules.old, which is not an item of the model",
		} {
			assert.Contains(t, got, want)
		}
	})
}

func TestStaleItems(t *testing.T) {
	t.Run("名指しされた項目のうち、最後に比べたときとハッシュが違うものと、比べていないものを返す", func(t *testing.T) {
		// GIVEN
		c := comparison{
			named:    map[string][]string{"rules.kept": {""}, "rules.changed": {""}, "rules.new": {""}},
			compared: map[string]string{"rules.kept": "1", "rules.changed": "2"},
		}

		// WHEN
		got := staleItems(c, map[string]string{"rules.kept": "1", "rules.changed": "3", "rules.new": "4", "rules.unnamed": "5"})

		// THEN
		assert.Equal(t, []string{"rules.changed", "rules.new"}, got)
	})
}

func TestModuleDirIn(t *testing.T) {
	t.Run("モデルのディレクトリと同じ並びで、渡したディレクトリの下のパスを返す", func(t *testing.T) {
		// WHEN
		got, err := moduleDirIn("mysql-compare", "models", filepath.Join("models", "a", "b"))

		// THEN
		assert.NoError(t, err)
		assert.Equal(t, filepath.Join("mysql-compare", "a", "b"), got)
	})
}
