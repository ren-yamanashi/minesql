package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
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
			if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
		}

		// WHEN
		got, found, err := readComparison(dir, comparedRoot())

		// THEN
		if err != nil || !found {
			t.Fatalf("readComparison: found %v, err %v", found, err)
		}
		want := comparison{
			named:      map[string][]string{"rules.same": {""}, "rules.partly": {"rows.行 / 列"}},
			uncompared: map[string]string{"rules.other": "Not compared yet: x"},
			compared:   map[string]string{"rules.same": "h"},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("readComparison = %+v, want %+v", got, want)
		}
	})

	t.Run("比較のディレクトリが無ければ、見つからないことを返す", func(t *testing.T) {
		// WHEN
		_, found, err := readComparison(filepath.Join(t.TempDir(), "missing"), comparedRoot())

		// THEN
		if err != nil || found {
			t.Errorf("found %v, err %v, want false and no error", found, err)
		}
	})

	t.Run("理由の表が JSON でなければ、誤りにする", func(t *testing.T) {
		// GIVEN
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "uncompared.json"), []byte("{"), 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}

		// WHEN
		_, _, err := readComparison(dir, comparedRoot())

		// THEN
		if err == nil || !strings.Contains(err.Error(), "uncompared.json") {
			t.Errorf("err = %v, want one with the file", err)
		}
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
		if len(got) != 0 {
			t.Errorf("checkComparison = %v, want none", got)
		}
	})

	t.Run("比較にも理由の表にも無い項目を返し、項目の全体が MySQL と違うものと、出典は返さない", func(t *testing.T) {
		// GIVEN
		c := comparison{named: map[string][]string{"rules.same": {""}}}

		// WHEN
		got := checkComparison(comparedRoot(), c)

		// THEN
		want := []string{"rules.partly is named by no comparison with MySQL and has no reason in uncompared.json"}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("checkComparison = %v, want %v", got, want)
		}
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
			if !strings.Contains(got, want) {
				t.Errorf("checkComparison = %s, want one with %q", got, want)
			}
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
		if want := []string{"rules.changed", "rules.new"}; !reflect.DeepEqual(got, want) {
			t.Errorf("staleItems = %v, want %v", got, want)
		}
	})
}

func TestModuleDirIn(t *testing.T) {
	t.Run("モデルのディレクトリと同じ並びで、渡したディレクトリの下のパスを返す", func(t *testing.T) {
		// WHEN
		got, err := moduleDirIn("mysql-compare", "models", filepath.Join("models", "a", "b"))

		// THEN
		if want := filepath.Join("mysql-compare", "a", "b"); err != nil || got != want {
			t.Errorf("moduleDirIn = %q, %v, want %q", got, err, want)
		}
	})
}
