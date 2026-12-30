// spec-model は、仕様書を落としたモデルに漏れが無いかを確かめる
//
//	check               モデルの各項目が持つ出どころを仕様書と突き合わせ、仕様書の箇条書き・番号付きの行・表の行・図の行が、どれかの項目の出どころか、入れない行の一覧にあることを確かめる。項目の名指しと、文に添える欄の指す先がモデルにあることと、細目の名指しが一回りしないことも確かめる。MySQL との比較を持つモジュールでは、MySQL と違う印の無い項目が、どれかの比較に名指しされるか、比べない理由を持つことも確かめる。TLA+ の記述が名指しする項目が、モデルにあることも確かめる
//	review sheet <dir> [section ...]  <dir> のモデルをレビューするときに読む紙を標準出力に書く。節を渡すと、その節の分だけを書く
//	review set <dir>    <dir> のモデルと仕様書の今の状態を、レビュー済みとして記録する
//	review set <key>    review verify が書くキーのレビューの対象のファイルの今の状態を、レビュー済みとして記録する
//	review verify       どのモジュールも、どのレビューも、レビューの対象のファイルが最後のレビューの後に変わっていないことを確かめる。MySQL との比較を持つモジュールでは、比較が名指しする項目とスクリプトが、最後に比べた後に変わっていないことも確かめる
//	compare digests <dir>  <dir> のモデルの項目ごとに、述べる内容のハッシュを JSON で標準出力に書く
//	compare set <dir>   <dir> の MySQL との比較のスクリプトと結果の今の状態を、比べたものとして記録する。compare-mysql が、どの比較も一致したときに呼ぶ
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

const usage = "usage: spec-model [-models dir] [-root dir] check | review sheet <dir> [section ...] | review set <dir> | review set <key> | review verify | compare digests <dir> | compare set <dir>"

func main() {
	models := flag.String("models", "models", "モジュールのモデルを置いたディレクトリ")
	root := flag.String("root", "../..", "リポジトリの直下のディレクトリ (module.file のパスの起点)")
	flag.Parse()

	problems, err := run(flag.Args(), *models, *root)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, p)
	}
	if len(problems) > 0 {
		os.Exit(1)
	}
}

// run は args の操作を行い、見つけた問題を返す
func run(args []string, models, root string) ([]string, error) {
	switch {
	case len(args) == 1 && args[0] == "check":
		return checkModules(models, root)
	case len(args) == 2 && args[0] == "review" && args[1] == "verify":
		return verifyReviews(models, root)
	case len(args) >= 3 && args[0] == "review" && args[1] == "sheet":
		return nil, printSheet(filepath.Clean(args[2]), args[3:], root)
	case len(args) == 3 && args[0] == "review" && args[1] == "set" && !strings.Contains(args[2], "/"):
		return nil, setScopedReview(models, root, args[2])
	case len(args) == 3 && args[0] == "review" && args[1] == "set":
		return nil, setReview(models, root, filepath.Clean(args[2]))
	case len(args) == 3 && args[0] == "compare" && args[1] == "digests":
		return nil, printDigests(filepath.Clean(args[2]), root)
	case len(args) == 3 && args[0] == "compare" && args[1] == "set":
		return nil, setComparison(models, filepath.Clean(args[2]))
	}
	return nil, fmt.Errorf("%s", usage)
}

// module は、1 つのモジュールのモデルと、モデルが指す仕様書の中身
type module struct {
	model model
	text  string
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

func loadModule(dir, root string) (module, error) {
	exported, err := exec.Command("go", "tool", "cue", "export", "./"+filepath.ToSlash(dir), "--out", "json").Output() //nolint:gosec // dir は models の下のパス
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return module{}, fmt.Errorf("export model: %w: %s", err, strings.TrimSpace(string(exit.Stderr)))
	}
	if err != nil {
		return module{}, fmt.Errorf("export model: %w", err)
	}
	m, err := readModel(exported)
	if err != nil {
		return module{}, err
	}
	text, err := os.ReadFile(filepath.Join(root, m.file)) //nolint:gosec // モデルが指す仕様書のパス
	if err != nil {
		return module{}, fmt.Errorf("read specification: %w", err)
	}
	return module{model: m, text: string(text)}, nil
}

// checkModule は、dir のモデルが持つ問題を返す
func checkModule(dir string, mod module) []string {
	var problems []string
	for _, p := range check(parseSpec(mod.text), mod.model) {
		problems = append(problems, mod.model.file+":"+p)
	}
	for _, find := range []func(map[string]any) []string{checkLinks, checkRefinements, checkParts} {
		for _, p := range find(mod.model.root) {
			problems = append(problems, dir+": "+p)
		}
	}
	return problems
}

func checkModules(models, root string) ([]string, error) {
	dirs, err := moduleDirs(models)
	if err != nil {
		return nil, err
	}
	var problems []string
	for _, dir := range dirs {
		mod, err := loadModule(dir, root)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		problems = append(problems, checkModule(dir, mod)...)
		described, err := moduleDirIn(tlaDir, models, dir)
		if err != nil {
			return nil, err
		}
		unknown, err := checkTLA(described, mod.model.root)
		if err != nil {
			return nil, err
		}
		for _, p := range unknown {
			problems = append(problems, described+": "+p)
		}
		at, err := moduleDirIn(comparisonsDir, models, dir)
		if err != nil {
			return nil, err
		}
		compared, found, err := readComparison(at, mod.model.root)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		if !found {
			continue
		}
		for _, p := range checkComparison(mod.model.root, compared) {
			problems = append(problems, at+": "+p)
		}
	}
	return problems, nil
}

func printSheet(dir string, sections []string, root string) error {
	mod, err := loadModule(dir, root)
	if err != nil {
		return err
	}
	out, err := sheet(mod.text, mod.model, sections)
	if err != nil {
		return err
	}
	fmt.Print(out)
	return nil
}
