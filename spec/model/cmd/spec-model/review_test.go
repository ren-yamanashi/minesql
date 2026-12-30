package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestReviewKey(t *testing.T) {
	t.Run("モデルのディレクトリのパスから、英小文字と数字とハイフンだけのキーを作る", func(t *testing.T) {
		// GIVEN
		dir := filepath.Join("models", "011_storage", "004_BTree")

		// WHEN
		key, err := reviewKey(modelReview, "models", dir)

		// THEN
		if err != nil {
			t.Fatalf("reviewKey: %v", err)
		}
		if want := "model-review-011-storage-004-btree"; key != want {
			t.Errorf("key = %q, want %q", key, want)
		}
	})

	t.Run("キーの頭を、レビューごとに変える", func(t *testing.T) {
		// GIVEN
		dir := filepath.Join("models", "011_storage", "003_buffer")

		// WHEN
		key, err := reviewKey("mysql-review-", "models", dir)

		// THEN
		if err != nil {
			t.Fatalf("reviewKey: %v", err)
		}
		if want := "mysql-review-011-storage-003-buffer"; key != want {
			t.Errorf("key = %q, want %q", key, want)
		}
	})

	t.Run("パスに英数字が無ければ誤りにする", func(t *testing.T) {
		// GIVEN
		dir := "models"

		// WHEN
		_, err := reviewKey(modelReview, "models", dir)

		// THEN
		if err == nil {
			t.Error("reviewKey returned no error")
		}
	})
}

func TestHasCoverageTable(t *testing.T) {
	t.Run("モジュールの表のファイルがあれば true を返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		tables := filepath.Join(root, "spec", "visualize", "coverage", "011_storage")
		if err := os.MkdirAll(tables, 0o750); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(tables, "004_btree.json"), []byte("{}"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		// WHEN
		has, err := hasCoverageTable("models", root, filepath.Join("models", "011_storage", "004_btree"))

		// THEN
		if err != nil {
			t.Fatalf("hasCoverageTable: %v", err)
		}
		if !has {
			t.Error("has = false, want true")
		}
	})

	t.Run("モジュールの表のファイルが無ければ false を返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()

		// WHEN
		has, err := hasCoverageTable("models", root, filepath.Join("models", "011_storage", "005_redo"))

		// THEN
		if err != nil {
			t.Fatalf("hasCoverageTable: %v", err)
		}
		if has {
			t.Error("has = true, want false")
		}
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
		if err != nil {
			t.Fatalf("hasSimulation: %v", err)
		}
		if !has {
			t.Error("has = false, want true")
		}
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
		if err != nil {
			t.Fatalf("hasSimulation: %v", err)
		}
		if has {
			t.Error("has = true, want false")
		}
	})

	t.Run("サイトがモジュールを宣言していなければ false を返す", func(t *testing.T) {
		// GIVEN
		root := t.TempDir()
		writeSiteFile(t, root, "model/model.ts", `export const BTREE = "011_storage/004_btree";`)

		// WHEN
		has, err := hasSimulation("models", root, filepath.Join("models", "011_storage", "008_lock"))

		// THEN
		if err != nil {
			t.Fatalf("hasSimulation: %v", err)
		}
		if has {
			t.Error("has = true, want false")
		}
	})
}

// writeSiteFile は、root の下のサイトのソースの name に text を書く
func writeSiteFile(t *testing.T, root, name, text string) {
	t.Helper()
	file := filepath.Join(root, "spec", "visualize", "src", filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(file), 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
}

func TestScopedArgs(t *testing.T) {
	t.Run("対象のファイルを渡さず、hash を files に決めて呼ぶ", func(t *testing.T) {
		// GIVEN
		key := "mysql-review-a-b"

		// WHEN
		args := scopedArgs("verify", key)

		// THEN
		want := []string{"tool", "markgate", "verify", "mysql-review-a-b", "--hash", "files"}
		if !reflect.DeepEqual(args, want) {
			t.Errorf("args = %v, want %v", args, want)
		}
	})
}

func TestMarkgateArgs(t *testing.T) {
	t.Run("仕様書とモデルのディレクトリを範囲にし、記録の置き場をパッケージの下にする", func(t *testing.T) {
		// GIVEN
		dir := filepath.Join("models", "a", "b")

		// WHEN
		args := markgateArgs("verify", "model-review-a-b", "spec/model", dir, "docs/a/b.md")

		// THEN
		want := []string{
			"tool", "markgate", "verify", "model-review-a-b",
			"--hash", "files",
			"--include", "docs/a/b.md",
			"--include", "spec/model/models/a/b/**",
			"--state-dir", "spec/model/reviewed",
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
		if want := "model/cmd/spec-model"; pkg != want {
			t.Errorf("pkg = %q, want %q", pkg, want)
		}
	})
}
