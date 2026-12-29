package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestCheckTLA(t *testing.T) {
	write := func(t *testing.T, text string) string {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "Scan.tla"), []byte(text), 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		return dir
	}

	t.Run("モデルにある項目と部分だけを名指ししていれば、何も返さない", func(t *testing.T) {
		// GIVEN
		dir := write(t, "\\* \"rules.same\", \"rules.partly#notes.1\"\nBegin == pc = \"begin\"\n")

		// WHEN
		got, err := checkTLA(dir, comparedRoot())

		// THEN
		if err != nil || len(got) != 0 {
			t.Errorf("checkTLA = %v, %v, want none", got, err)
		}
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
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("checkTLA = %v, %v, want %v", got, err, want)
		}
	})

	t.Run("記述のディレクトリが無ければ、何も返さない", func(t *testing.T) {
		// WHEN
		got, err := checkTLA(filepath.Join(t.TempDir(), "missing"), comparedRoot())

		// THEN
		if err != nil || len(got) != 0 {
			t.Errorf("checkTLA = %v, %v, want none", got, err)
		}
	})
}
