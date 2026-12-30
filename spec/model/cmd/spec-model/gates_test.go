package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScopedGates(t *testing.T) {
	dir := filepath.Join("models", "011_storage", "004_btree")

	t.Run("表とシミュレーションを持つモジュールには、4 つのレビューと対象のファイルを返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		writeSiteFile(t, root, "model/model.ts", `export const BTREE = "011_storage/004_btree";`)
		writeSiteFile(t, root, "pages/operate/meta.ts", "module: BTREE,")
		writeSiteFile(t, root, "pages/operate/simulate/run.ts", "")
		writeSiteFile(t, root, "../coverage/011_storage/004_btree.json", "{}")
		writeSiteFile(t, root, "../property-files/011_storage/004_btree.json", `["spec/visualize/src/pages/operate/simulate/**"]`)

		// WHEN
		gates, err := scopedGates("models", root, "spec/model", dir, "spec/docs/btree.md")

		// THEN
		model := "spec/model/models/011_storage/004_btree/**"
		want := []gate{
			{key: "mysql-review-011-storage-004-btree", skill: "verify-spec-against-mysql", include: []string{"spec/docs/btree.md"}},
			{key: "text-review-011-storage-004-btree", skill: "verify-page-texts", include: []string{"spec/visualize/texts/011_storage/004_btree.json"}},
			{key: "property-review-011-storage-004-btree", skill: "verify-properties", include: []string{model, "spec/visualize/src/pages/operate/simulate/**"}},
			{key: "coverage-review-011-storage-004-btree", skill: "verify-coverage", include: []string{model, "spec/visualize/coverage/011_storage/004_btree.json"}},
		}
		require.NoError(t, err)
		assert.Equal(t, want, gates)
	})

	t.Run("表もシミュレーションも持たないモジュールには、MySQL との読み比べと文のレビューだけを返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		writeSiteFile(t, root, "model/model.ts", "")

		// WHEN
		gates, err := scopedGates("models", root, "spec/model", dir, "spec/docs/btree.md")

		// THEN
		want := []gate{
			{key: "mysql-review-011-storage-004-btree", skill: "verify-spec-against-mysql", include: []string{"spec/docs/btree.md"}},
			{key: "text-review-011-storage-004-btree", skill: "verify-page-texts", include: []string{"spec/visualize/texts/011_storage/004_btree.json"}},
		}
		require.NoError(t, err)
		assert.Equal(t, want, gates)
	})

	t.Run("シミュレーションを持つモジュールに性質のファイルの一覧が無ければ、誤りにする", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		writeSiteFile(t, root, "model/model.ts", `export const BTREE = "011_storage/004_btree";`)
		writeSiteFile(t, root, "pages/operate/meta.ts", "module: BTREE,")
		writeSiteFile(t, root, "pages/operate/simulate/run.ts", "")

		// WHEN
		_, err := scopedGates("models", root, "spec/model", dir, "spec/docs/btree.md")

		// THEN
		assert.ErrorContains(t, err, "spec/visualize/property-files/011_storage/004_btree.json")
	})
}

func TestFindGate(t *testing.T) {
	models := t.TempDir()
	for _, module := range []string{"003_buffer", "004_btree"} {
		require.NoError(t, os.MkdirAll(filepath.Join(models, "011_storage", module), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(models, "011_storage", module, "module.cue"), nil, 0o600))
	}
	root := t.TempDir()
	writeSiteFile(t, root, "model/model.ts", "")
	specFile := func(dir string) (string, error) { return filepath.Base(dir) + ".md", nil }

	t.Run("キーのモジュールの、キーのレビューを返す", func(t *testing.T) {
		// WHEN
		g, err := findGate(models, root, "spec/model", "mysql-review-011-storage-004-btree", specFile)

		// THEN
		want := gate{key: "mysql-review-011-storage-004-btree", skill: "verify-spec-against-mysql", include: []string{"004_btree.md"}}
		require.NoError(t, err)
		assert.Equal(t, want, g)
	})

	t.Run("shared のキーには、どのモジュールにも属さない文のレビューを返す", func(t *testing.T) {
		// WHEN
		g, err := findGate(models, root, "spec/model", "text-review-shared", specFile)

		// THEN
		want := gate{key: "text-review-shared", skill: "verify-page-texts", include: []string{"spec/visualize/texts/shared.json"}}
		require.NoError(t, err)
		assert.Equal(t, want, g)
	})

	t.Run("モジュールが持たないレビューのキーは、誤りにする", func(t *testing.T) {
		// WHEN
		_, err := findGate(models, root, "spec/model", "coverage-review-011-storage-004-btree", specFile)

		// THEN
		assert.ErrorContains(t, err, "no module has the review coverage-review-011-storage-004-btree")
	})
}

func TestGateMarkgateArgs(t *testing.T) {
	t.Run("対象のファイルを 1 つずつ渡し、記録の置き場をパッケージの下にする", func(t *testing.T) {
		// GIVEN
		g := gate{key: "coverage-review-a-b", include: []string{"a/**", "b.json"}}

		// WHEN
		args := g.markgateArgs("set", "spec/model")

		// THEN
		want := []string{
			"tool", "markgate", "set", "coverage-review-a-b",
			"--hash", "files",
			"--include", "a/**",
			"--include", "b.json",
			"--state-dir", "spec/model/reviewed",
		}
		assert.Equal(t, want, args)
	})
}

func TestHasCoverageTable(t *testing.T) {
	t.Run("モジュールの表のファイルがあれば true を返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		tables := filepath.Join(root, "spec", "visualize", "coverage", "011_storage")
		require.NoError(t, os.MkdirAll(tables, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(tables, "004_btree.json"), []byte("{}"), 0o600))

		// WHEN
		has, err := hasCoverageTable("models", root, filepath.Join("models", "011_storage", "004_btree"))

		// THEN
		require.NoError(t, err)
		assert.True(t, has)
	})

	t.Run("モジュールの表のファイルが無ければ false を返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()

		// WHEN
		has, err := hasCoverageTable("models", root, filepath.Join("models", "011_storage", "005_redo"))

		// THEN
		require.NoError(t, err)
		assert.False(t, has)
	})
}

func TestHasSimulation(t *testing.T) {
	t.Run("モジュールを名指しするページに simulate があれば true を返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		writeSiteFile(t, root, "model/model.ts", `export const BTREE = "011_storage/004_btree";`)
		writeSiteFile(t, root, "pages/operate/meta.ts", "module: BTREE,")
		writeSiteFile(t, root, "pages/operate/simulate/run.ts", "")

		// WHEN
		has, err := hasSimulation("models", root, filepath.Join("models", "011_storage", "004_btree"))

		// THEN
		require.NoError(t, err)
		assert.True(t, has)
	})

	t.Run("simulate を持つページが別のモジュールを名指ししていれば false を返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		writeSiteFile(t, root, "model/model.ts", "export const BTREE = \"011_storage/004_btree\";\nexport const REDO = \"011_storage/005_redo\";")
		writeSiteFile(t, root, "pages/operate/meta.ts", "module: BTREE,")
		writeSiteFile(t, root, "pages/operate/simulate/run.ts", "")
		writeSiteFile(t, root, "pages/redo-overview/meta.ts", "module: REDO,")

		// WHEN
		has, err := hasSimulation("models", root, filepath.Join("models", "011_storage", "005_redo"))

		// THEN
		require.NoError(t, err)
		assert.False(t, has)
	})

	t.Run("サイトがモジュールを宣言していなければ false を返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		writeSiteFile(t, root, "model/model.ts", `export const BTREE = "011_storage/004_btree";`)

		// WHEN
		has, err := hasSimulation("models", root, filepath.Join("models", "011_storage", "008_lock"))

		// THEN
		require.NoError(t, err)
		assert.False(t, has)
	})
}

// writeSiteFile は、root の下のサイトのソースの name に text を書く
func writeSiteFile(t *testing.T, root, name, text string) {
	t.Helper()
	file := filepath.Join(root, "spec", "visualize", "src", filepath.FromSlash(name))
	require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
	require.NoError(t, os.WriteFile(file, []byte(text), 0o600))
}
