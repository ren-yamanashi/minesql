// check-source は、モデルの各項目が持つ出どころを仕様書と突き合わせ、
// 仕様書の箇条書き・番号付きの行・表の行・図の行が、どれかの項目の出どころか、入れない行の一覧にあることを確かめる
package main

import (
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
)

func main() {
	models := flag.String("models", "models", "モジュールのモデルを置いたディレクトリ")
	root := flag.String("root", "../..", "module.file のパスの起点にするディレクトリ")
	flag.Parse()

	dirs, err := moduleDirs(*models)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	failed := false
	for _, dir := range dirs {
		file, problems, err := checkModule(dir, *root)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", dir, err)
			failed = true
			continue
		}
		for _, p := range problems {
			fmt.Fprintf(os.Stderr, "%s:%s\n", file, p)
			failed = true
		}
	}
	if failed {
		os.Exit(1)
	}
}

// moduleDirs は、models の下で module.cue を持つディレクトリを返す
func moduleDirs(models string) ([]string, error) {
	var dirs []string
	err := filepath.WalkDir(models, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && entry.Name() == "module.cue" {
			dirs = append(dirs, filepath.Dir(path))
		}
		return nil
	})
	return dirs, err
}

func checkModule(dir, root string) (string, []string, error) {
	exported, err := exec.Command("go", "tool", "cue", "export", "./"+filepath.ToSlash(dir), "--out", "json").Output() //nolint:gosec // dir は models の下を辿って得たパス
	if err != nil {
		return "", nil, fmt.Errorf("export model: %w", err)
	}
	m, err := readModel(exported)
	if err != nil {
		return "", nil, err
	}
	text, err := os.ReadFile(filepath.Join(root, m.file)) //nolint:gosec // モデルが指す仕様書のパス
	if err != nil {
		return "", nil, fmt.Errorf("read specification: %w", err)
	}
	return m.file, check(parseSpec(string(text)), m), nil
}
