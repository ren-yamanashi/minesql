package main

import (
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

func TestParse(t *testing.T) {
	t.Run("モジュールと、名前を挙げた比較を返す", func(t *testing.T) {
		// WHEN
		name, m, chosen, err := parse([]string{"011_storage/003_buffer", "lru", "dump"})

		// THEN
		if err != nil || name != "011_storage/003_buffer" || m.checks == nil || !reflect.DeepEqual(chosen, []string{"lru", "dump"}) {
			t.Errorf("parse = %q, %v, %v, %v, want the module and lru and dump", name, m, chosen, err)
		}
	})

	for name, args := range map[string][]string{
		"引数が無ければ、誤りにする":         nil,
		"比較の無いモジュールなら、誤りにする":    {"011_storage/none"},
		"モジュールに無い比較の名前なら、誤りにする": {"011_storage/003_buffer", "none"},
	} {
		t.Run(name, func(t *testing.T) {
			// WHEN
			_, _, _, err := parse(args)

			// THEN
			if err == nil {
				t.Error("parse returned no error")
			}
		})
	}
}

func TestPrintSummary(t *testing.T) {
	t.Run("結果の数と、一致しなかった比較を書く", func(t *testing.T) {
		// GIVEN
		var out strings.Builder
		r := report.New(io.Discard)
		r.Add([]string{"rules.a"}, "", "1", "1", true)
		r.Add([]string{"rules.b"}, "", "1", "2", false)

		// WHEN
		missed := printSummary(&out, r)

		// THEN
		want := "一致 1、不一致 1、動かし直した比較 0\n不一致: rules.b\n    決まる値: 1\n    観測: 2\n"
		if missed != 1 || out.String() != want {
			t.Errorf("printSummary = %d, %q, want 1, %q", missed, out.String(), want)
		}
	})
}

func TestSourceDigest(t *testing.T) {
	// GIVEN
	root := t.TempDir()
	write := func(t *testing.T, file, text string) string {
		t.Helper()
		path := filepath.Join(root, file)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("make directory: %v", err)
		}
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		digest, err := sourceDigest(root, "m")
		if err != nil {
			t.Fatalf("sourceDigest: %v", err)
		}
		return digest
	}
	base := write(t, "mysql-compare/m/check_a.go", "a")

	t.Run("テストのファイルを足しても変わらない", func(t *testing.T) {
		// WHEN
		got := write(t, "mysql-compare/m/check_a_test.go", "a")

		// THEN
		if got != base {
			t.Errorf("sourceDigest = %s, want %s", got, base)
		}
	})

	t.Run("共通の処理が変わると変わる", func(t *testing.T) {
		// WHEN
		got := write(t, "mysql-compare/mysql/server.go", "b")

		// THEN
		if got == base {
			t.Error("sourceDigest did not change")
		}
	})
}

func TestComparedText(t *testing.T) {
	t.Run("比べた項目のハッシュと、動かし直した比較の 1 回目の観測を書く", func(t *testing.T) {
		// GIVEN
		r := report.New(io.Discard)
		r.Add([]string{"rules.a#rows.1"}, "", "", "", true)
		r.Retried["rules.a#rows.1"] = "0 < 1"

		// WHEN
		got, err := comparedText(r, map[string]string{"rules.a": "h", "rules.b": "i"})

		// THEN
		want := `{
  "image": "mysql:8.4.7",
  "items": {
    "rules.a": "h"
  },
  "retried": {
    "rules.a#rows.1": "0 < 1"
  }
}
`
		if err != nil || string(got) != want {
			t.Errorf("comparedText = %s, %v, want %s", got, err, want)
		}
	})

	t.Run("モデルに無い項目を比べていれば、誤りにする", func(t *testing.T) {
		// GIVEN
		r := report.New(io.Discard)
		r.Add([]string{"rules.gone"}, "", "", "", true)

		// WHEN
		_, err := comparedText(r, nil)

		// THEN
		if err == nil || !strings.Contains(err.Error(), "rules.gone") {
			t.Errorf("err = %v, want one with rules.gone", err)
		}
	})
}
