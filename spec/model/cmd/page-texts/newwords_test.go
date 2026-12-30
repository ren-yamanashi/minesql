package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriteNewWords(t *testing.T) {
	// branches は、分かれた後に、今のブランチが shared.json の文を ours に、other が listFile の文を theirs に変えたリポジトリを作る
	branches := func(t *testing.T, ours, theirs string) string {
		t.Helper()
		root, write, commit := repository(t, `{"a": {"texts": ["ページを読む"]}}`)
		shared := listsDir + "/shared.json"
		write(shared, `{"b": {"texts": ["ページを書く"]}}`)
		commit()
		_, err := git(root, "switch", "-qc", "other")
		require.NoError(t, err)
		write(listFile, `{"a": {"texts": ["`+theirs+`"]}}`)
		commit()
		_, err = git(root, "switch", "-qc", "ours", "HEAD~1")
		require.NoError(t, err)
		write(shared, `{"b": {"texts": ["`+ours+`"]}}`)
		commit()
		return root
	}

	t.Run("違う一覧の文に、2 つのブランチがそれぞれ使い始めた語を、使う文と一緒に書く", func(t *testing.T) {
		// GIVEN
		root := branches(t, "規則を書く", "決まりを読む")

		// WHEN
		var out strings.Builder
		_, err := run([]string{"new-words", "other"}, root, &out)

		// THEN
		want := "# new words of this branch\n規則\tb: 規則を書く\n# new words of other\n決まり\ta: 決まりを読む\n"
		assert.NoError(t, err)
		assert.Equal(t, want, out.String())
	})

	t.Run("一方のブランチが、分かれる前からある語だけを使うなら、見比べる語が無いと書く", func(t *testing.T) {
		// GIVEN
		root := branches(t, "規則を書く", "ページを書く")

		// WHEN
		var out strings.Builder
		_, err := run([]string{"new-words", "other"}, root, &out)

		// THEN
		assert.NoError(t, err)
		assert.Equal(t, "nothing to compare: this branch has 1 new words, and other has 0\n", out.String())
	})

	t.Run("分かれた時点に文の一覧が無ければ、誤りにする", func(t *testing.T) {
		// GIVEN
		root, write, commit := repository(t, `{"a": {"texts": ["ページを読む"]}}`)
		require.NoError(t, os.RemoveAll(filepath.Join(root, listsDir)))
		write("texts.json", "{}")
		commit()
		_, err := git(root, "branch", "other")
		require.NoError(t, err)
		write(listFile, `{"a": {"texts": ["ページを読む"]}}`)
		commit()

		// WHEN
		_, err = run([]string{"new-words", "other"}, root, &strings.Builder{})

		// THEN
		assert.ErrorContains(t, err, "has no list in "+listsDir)
	})

	t.Run("無いブランチは、誤りにする", func(t *testing.T) {
		// GIVEN
		root := branches(t, "規則を書く", "決まりを読む")

		// WHEN
		_, err := run([]string{"new-words", "missing"}, root, &strings.Builder{})

		// THEN
		assert.Error(t, err)
	})
}
