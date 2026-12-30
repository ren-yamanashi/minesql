package main

import (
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

func TestScopedArgs(t *testing.T) {
	t.Run("対象のファイルを渡さず、hash を files に決めて呼ぶ", func(t *testing.T) {
		// GIVEN
		key := "mysql-compare-a-b"

		// WHEN
		args := scopedArgs("verify", key)

		// THEN
		want := []string{"tool", "markgate", "verify", "mysql-compare-a-b", "--hash", "files"}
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
