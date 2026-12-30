package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFindCfgs(t *testing.T) {
	t.Run("下のディレクトリの .cfg を、名前の順に返す", func(t *testing.T) {
		// GIVEN
		dir := t.TempDir()
		for _, name := range []string{"b/B.cfg", "a/A-without.cfg", "a/A.tla"} {
			path := filepath.Join(dir, name)
			assert.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
			assert.NoError(t, os.WriteFile(path, nil, 0o600))
		}

		// WHEN
		got, err := findCfgs(dir)

		// THEN
		assert.NoError(t, err)
		assert.Equal(t, []string{filepath.Join(dir, "a/A-without.cfg"), filepath.Join(dir, "b/B.cfg")}, got)
	})

	t.Run(".cfg が 1 つも無ければ、誤りにする", func(t *testing.T) {
		// WHEN
		_, err := findCfgs(t.TempDir())

		// THEN
		assert.Error(t, err)
	})
}

func TestIsExpectedJar(t *testing.T) {
	t.Run("ハッシュの違う中身を受け付けない", func(t *testing.T) {
		// WHEN
		got := isExpectedJar([]byte("other"))

		// THEN
		assert.False(t, got)
	})
}

func TestExpectedMessage(t *testing.T) {
	t.Run("1 行目が Expect なら、その文を返す", func(t *testing.T) {
		// WHEN
		got := expectedMessage("\\* Expect: Invariant A is violated.\nSPECIFICATION Spec\n")

		// THEN
		assert.Equal(t, "Invariant A is violated.", got)
	})

	t.Run("1 行目が Expect でなければ、違反が無いときの文を返す", func(t *testing.T) {
		// WHEN
		got := expectedMessage("SPECIFICATION Spec\n\\* Expect: x\n")

		// THEN
		assert.Equal(t, noError, got)
	})
}

func TestModuleOf(t *testing.T) {
	t.Run("最初の - より前を返す", func(t *testing.T) {
		// WHEN
		got := moduleOf("BackwardScan-without-count.cfg")

		// THEN
		assert.Equal(t, "BackwardScan", got)
	})

	t.Run("- が無ければ、拡張子を除いて返す", func(t *testing.T) {
		// WHEN
		got := moduleOf("BackwardScan.cfg")

		// THEN
		assert.Equal(t, "BackwardScan", got)
	})
}
