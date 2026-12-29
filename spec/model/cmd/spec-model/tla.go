package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// tlaDir は、TLA+ の記述を、モジュールごとのディレクトリに置くディレクトリ (パッケージの直下からのパス)
const tlaDir = "tla"

// checkTLA は、dir にある TLA+ の記述が名指しする項目と部分のうち、モデルに無いものを返す
func checkTLA(dir string, root map[string]any) ([]string, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.tla"))
	if err != nil {
		return nil, fmt.Errorf("list TLA+ modules: %w", err)
	}
	items := comparableItems(root)
	var problems []string
	for _, file := range files {
		text, err := os.ReadFile(file) //nolint:gosec // dir は tla の下のパス
		if err != nil {
			return nil, fmt.Errorf("read TLA+ module: %w", err)
		}
		named := map[string][]string{}
		addNamed(named, root, string(text))
		problems = append(problems, checkNamed(items, named, filepath.Base(file))...)
	}
	sort.Strings(problems)
	return problems, nil
}
