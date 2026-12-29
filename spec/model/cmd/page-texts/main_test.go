package main

import (
	"reflect"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	t.Run("check は、用語集の行の誤りと、文にある使わない言い換えを返す", func(t *testing.T) {
		// GIVEN
		root, write, _ := repository(t, `{"a": {"texts": ["ログシーケンス番号"]}}`)
		write(glossaryFile, glossaryHead+"| LSN | ログシーケンス番号 | `011_storage` | | |\n| LSN | ログシーケンス番号 | | | |\n")

		// WHEN
		got, err := run([]string{"check"}, root, &strings.Builder{})

		// THEN
		want := []string{
			"the row of LSN names the module 011_storage, which spec/docs does not have",
			`a: "ログシーケンス番号" has ログシーケンス番号; the glossary tells to write LSN`,
		}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("run = %v, %v, want %v", got, err, want)
		}
	})

	for _, c := range []struct {
		command string
		want    string
	}{
		{"changed", "a\n  決まりを読む\n"},
		{"words", "# words that only the changed texts use\n決まり\ta: 決まりを読む\n# words that the other texts use\n規則 読む\n"},
		{"clauses", ""},
	} {
		t.Run(c.command+" は、最後のレビューの後に変わった文から書く", func(t *testing.T) {
			// GIVEN
			root, write, commit := repository(t, `{"a": {"texts": ["規則を読む"]}}`)
			write(recordFile, "{}")
			commit()
			write(listFile, `{"a": {"texts": ["規則を読む", "決まりを読む"]}}`)

			// WHEN
			var out strings.Builder
			_, err := run([]string{c.command}, root, &out)

			// THEN
			if err != nil || out.String() != c.want {
				t.Errorf("run = %q, %v, want %q", out.String(), err, c.want)
			}
		})
	}

	t.Run("知らない操作は、誤りにする", func(t *testing.T) {
		// WHEN
		_, err := run([]string{"unknown"}, t.TempDir(), &strings.Builder{})

		// THEN
		if err == nil {
			t.Error("run returned no error")
		}
	})
}
