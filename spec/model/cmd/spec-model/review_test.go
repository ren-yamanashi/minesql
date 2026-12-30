package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReviewKey(t *testing.T) {
	t.Run("モデルのディレクトリのパスから、英小文字と数字とハイフンだけのキーを作る", func(t *testing.T) {
		// GIVEN
		dir := filepath.Join("models", "011_storage", "004_BTree")

		// WHEN
		key, err := reviewKey(modelReview, "models", dir)

		// THEN
		require.NoError(t, err)
		assert.Equal(t, "model-review-011-storage-004-btree", key)
	})

	t.Run("キーの頭を、レビューごとに変える", func(t *testing.T) {
		// GIVEN
		dir := filepath.Join("models", "011_storage", "003_buffer")

		// WHEN
		key, err := reviewKey("mysql-review-", "models", dir)

		// THEN
		require.NoError(t, err)
		assert.Equal(t, "mysql-review-011-storage-003-buffer", key)
	})

	t.Run("パスに英数字が無ければ誤りにする", func(t *testing.T) {
		// GIVEN
		dir := "models"

		// WHEN
		_, err := reviewKey(modelReview, "models", dir)

		// THEN
		assert.Error(t, err)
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

func TestScopedArgs(t *testing.T) {
	t.Run("対象のファイルを渡さず、hash を files に決めて呼ぶ", func(t *testing.T) {
		// GIVEN
		key := "mysql-review-a-b"

		// WHEN
		args := scopedArgs("verify", key)

		// THEN
		want := []string{"tool", "markgate", "verify", "mysql-review-a-b", "--hash", "files"}
		assert.Equal(t, want, args)
	})
}

func TestMarkgateArgs(t *testing.T) {
	t.Run("仕様書とモデルのディレクトリと TLA+ の記述のディレクトリを範囲にし、記録の置き場をパッケージの下にする", func(t *testing.T) {
		// GIVEN
		dir := filepath.Join("models", "a", "b")
		described := filepath.Join("tla", "a", "b")

		// WHEN
		args := markgateArgs("verify", "model-review-a-b", "spec/model", dir, described, "docs/a/b.md")

		// THEN
		want := []string{
			"tool", "markgate", "verify", "model-review-a-b",
			"--hash", "files",
			"--include", "docs/a/b.md",
			"--include", "spec/model/models/a/b/**",
			"--include", "spec/model/tla/a/b/**",
			"--state-dir", "spec/model/reviewed",
		}
		assert.Equal(t, want, args)
	})
}

func TestPackagePath(t *testing.T) {
	t.Run("root からカレントディレクトリまでのパスを返す", func(t *testing.T) {
		// GIVEN
		root := filepath.Join("..", "..", "..")

		// WHEN
		pkg, err := packagePath(root)

		// THEN
		require.NoError(t, err)
		assert.Equal(t, "model/cmd/spec-model", pkg)
	})
}
