package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckTLA(t *testing.T) {
	write := func(t *testing.T, text string) string {
		t.Helper()
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "Scan.tla"), []byte(text), 0o600))
		return dir
	}

	t.Run("モデルにある項目と部分だけを名指ししていれば、何も返さない", func(t *testing.T) {
		// GIVEN
		dir := write(t, "\\* \"rules.same\", \"rules.partly#notes.1\"\nBegin == pc = \"begin\"\n")

		// WHEN
		got, err := checkTLA(dir, comparedRoot())

		// THEN
		assert.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("モデルに無い項目と部分の名指しを、ファイルの名前と一緒に返す", func(t *testing.T) {
		// GIVEN
		dir := write(t, "\\* \"rules.gone\", \"rules.same#notes.1\"\n")

		// WHEN
		got, err := checkTLA(dir, comparedRoot())

		// THEN
		want := []string{
			"Scan.tla names notes.1 of rules.same, which the item does not have",
			"Scan.tla names rules.gone, which is not an item of the model",
		}
		assert.NoError(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("記述のディレクトリが無ければ、何も返さない", func(t *testing.T) {
		// WHEN
		got, err := checkTLA(filepath.Join(t.TempDir(), "missing"), comparedRoot())

		// THEN
		assert.NoError(t, err)
		assert.Empty(t, got)
	})
}
