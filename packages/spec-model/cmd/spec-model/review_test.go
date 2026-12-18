package main

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestReviewKey(t *testing.T) {
	t.Run("モデルのディレクトリのパスから、英小文字と数字とハイフンだけのキーを作る", func(t *testing.T) {
		// GIVEN
		dir := filepath.Join("models", "011_storage", "004_BTree")

		// WHEN
		key, err := reviewKey("models", dir)

		// THEN
		if err != nil {
			t.Fatalf("reviewKey: %v", err)
		}
		if want := "model-review-011-storage-004-btree"; key != want {
			t.Errorf("key = %q, want %q", key, want)
		}
	})

	t.Run("パスに英数字が無ければ誤りにする", func(t *testing.T) {
		// GIVEN
		dir := "models"

		// WHEN
		_, err := reviewKey("models", dir)

		// THEN
		if err == nil {
			t.Error("reviewKey returned no error")
		}
	})
}

func TestMarkgateArgs(t *testing.T) {
	t.Run("仕様書とモデルのディレクトリを範囲にし、記録の置き場をパッケージの下にする", func(t *testing.T) {
		// GIVEN
		dir := filepath.Join("models", "a", "b")

		// WHEN
		args := markgateArgs("verify", "model-review-a-b", "packages/spec-model", dir, "docs/a/b.md")

		// THEN
		want := []string{
			"tool", "markgate", "verify", "model-review-a-b",
			"--hash", "files",
			"--include", "docs/a/b.md",
			"--include", "packages/spec-model/models/a/b/**",
			"--state-dir", "packages/spec-model/reviewed",
		}
		if !reflect.DeepEqual(args, want) {
			t.Errorf("args = %v, want %v", args, want)
		}
	})
}

func TestPackagePath(t *testing.T) {
	t.Run("root からカレントディレクトリまでのパスを返す", func(t *testing.T) {
		// GIVEN
		root := filepath.Join("..", "..", "..")

		// WHEN
		pkg, err := packagePath(root)

		// THEN
		if err != nil {
			t.Fatalf("packagePath: %v", err)
		}
		if want := "spec-model/cmd/spec-model"; pkg != want {
			t.Errorf("pkg = %q, want %q", pkg, want)
		}
	})
}
