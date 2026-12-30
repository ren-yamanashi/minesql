package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
	"github.com/stretchr/testify/assert"
)

func TestParse(t *testing.T) {
	t.Run("モジュールと、名前を挙げた比較を返す", func(t *testing.T) {
		// WHEN
		name, m, chosen, err := parse([]string{"011_storage/003_buffer", "lru", "dump"})

		// THEN
		assert.NoError(t, err)
		assert.Equal(t, "011_storage/003_buffer", name)
		assert.NotEmpty(t, m.checks)
		assert.Equal(t, []string{"lru", "dump"}, chosen)
	})

	t.Run("引数が無ければ、誤りにする", func(t *testing.T) {
		// WHEN
		_, _, _, err := parse(nil)

		// THEN
		assert.ErrorContains(t, err, "usage")
	})

	t.Run("比較の無いモジュールなら、誤りにする", func(t *testing.T) {
		// WHEN
		_, _, _, err := parse([]string{"011_storage/none"})

		// THEN
		assert.ErrorContains(t, err, "011_storage/none has no comparison with MySQL")
	})

	t.Run("モジュールに無い比較の名前なら、誤りにする", func(t *testing.T) {
		// WHEN
		_, _, _, err := parse([]string{"011_storage/003_buffer", "none"})

		// THEN
		assert.ErrorContains(t, err, "has no comparison none")
	})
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
		assert.Equal(t, 1, missed)
		assert.Equal(t, "一致 1、不一致 1、動かし直した比較 0\n不一致: rules.b\n    決まる値: 1\n    観測: 2\n", out.String())
	})
}

func TestSourceDigest(t *testing.T) {
	t.Run("テストのファイルを足しても変わらない", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		write(t, root, "mysql-compare/m/check_a.go")
		before, err := sourceDigest(root, "m")
		assert.NoError(t, err)
		write(t, root, "mysql-compare/m/check_a_test.go")

		// WHEN
		got, err := sourceDigest(root, "m")

		// THEN
		assert.NoError(t, err)
		assert.Equal(t, before, got)
	})

	t.Run("共通の処理が変わると変わる", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		write(t, root, "mysql-compare/m/check_a.go")
		before, err := sourceDigest(root, "m")
		assert.NoError(t, err)
		write(t, root, "mysql-compare/mysql/server.go")

		// WHEN
		got, err := sourceDigest(root, "m")

		// THEN
		assert.NoError(t, err)
		assert.NotEqual(t, before, got)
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
		assert.NoError(t, err)
		assert.Equal(t, `{
  "image": "mysql:8.4.7",
  "items": {
    "rules.a": "h"
  },
  "retried": {
    "rules.a#rows.1": "0 < 1"
  }
}
`, string(got))
	})

	t.Run("モデルに無い項目を比べていれば、誤りにする", func(t *testing.T) {
		// GIVEN
		r := report.New(io.Discard)
		r.Add([]string{"rules.gone"}, "", "", "", true)

		// WHEN
		_, err := comparedText(r, nil)

		// THEN
		assert.ErrorContains(t, err, "rules.gone")
	})
}

// write は、root の下に file を作り、ファイルの名前を中身として書く
func write(t *testing.T, root, file string) {
	t.Helper()
	path := filepath.Join(root, file)
	assert.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	assert.NoError(t, os.WriteFile(path, []byte(file), 0o600))
}
