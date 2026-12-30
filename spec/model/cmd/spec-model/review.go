package main

import (
	"errors"
	"fmt"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

// reviewedDir は、レビュー済みの記録を置くディレクトリ (パッケージの直下からのパス)
const reviewedDir = "reviewed"

// modelReview は、モデルを仕様書と読み比べるレビューの記録に付けるキーの頭
const modelReview = "model-review-"

// textReview は、ページが見せる文のレビューの記録に付けるキー。文の一覧は 1 つなので、モジュールごとに分けない
const textReview = "text-review"

var notKeyCharacter = regexp.MustCompile(`[^a-z0-9]+`)

// reviewKey は、モジュールのレビュー済みの記録に付けるキーを返す
// markgate のキーは英小文字、数字、ハイフンだけなので、モデルのディレクトリのパスのほかの文字をハイフンにする
func reviewKey(prefix, models, dir string) (string, error) {
	rel, err := filepath.Rel(models, dir)
	if err != nil {
		return "", fmt.Errorf("name review of %s: %w", dir, err)
	}
	name := strings.Trim(notKeyCharacter.ReplaceAllString(strings.ToLower(filepath.ToSlash(rel)), "-"), "-")
	if name == "" {
		return "", fmt.Errorf("name review of %s: the path has no letter or digit", dir)
	}
	return prefix + name, nil
}

// scopedArgs は、.markgate.yml が対象のファイルを持つキーで markgate を呼ぶ引数を返す
// hash を files に決めておくと、.markgate.yml に無いキーは対象のファイルが無いので、markgate が誤りにする
func scopedArgs(action, key string) []string {
	return []string{"tool", "markgate", action, key, "--hash", "files"}
}

// markgateArgs は、モジュールの仕様書とモデルと、described のディレクトリの TLA+ の記述を範囲にして markgate を呼ぶ引数を返す
// pkg は、リポジトリの直下からパッケージまでのパス (markgate はパスをリポジトリの直下から読む)
func markgateArgs(action, key, pkg, dir, described, specFile string) []string {
	return []string{
		"tool", "markgate", action, key,
		"--hash", "files",
		"--include", specFile,
		"--include", path.Join(pkg, filepath.ToSlash(dir), "**"),
		"--include", path.Join(pkg, filepath.ToSlash(described), "**"),
		"--state-dir", path.Join(pkg, reviewedDir),
	}
}

// packagePath は、root からカレントディレクトリまでのパスを返す
func packagePath(root string) (string, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	current, err := filepath.Abs(".")
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(absRoot, current)
	if err != nil {
		return "", err
	}
	return filepath.ToSlash(rel), nil
}

// verifyReviews は、レビューの対象のファイルが最後のレビューの後に変わったモジュールと、MySQL と比べ直していないモジュールを返す
func verifyReviews(models, root string) ([]string, error) {
	dirs, err := moduleDirs(models)
	if err != nil {
		return nil, err
	}
	pkg, err := packagePath(root)
	if err != nil {
		return nil, err
	}
	var stale []string
	keys := map[string]string{}
	for _, dir := range dirs {
		key, err := reviewKey(modelReview, models, dir)
		if err != nil {
			return nil, err
		}
		if other, ok := keys[key]; ok {
			return nil, fmt.Errorf("%s and %s have the same review key %s", other, dir, key)
		}
		keys[key] = dir
		mod, err := loadModule(dir, root)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		described, err := moduleDirIn(tlaDir, models, dir)
		if err != nil {
			return nil, err
		}
		fresh, err := runMarkgateVerify(markgateArgs("verify", key, pkg, dir, described, mod.model.file))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		if !fresh {
			stale = append(stale, fmt.Sprintf("%s: no review is recorded for the current state of the model, %s and the TLA+ descriptions in %s; follow the skill verify-model, then run: go run ./cmd/spec-model review set %s", dir, mod.model.file, described, dir))
		}
		gates, err := scopedGates(models, root, pkg, dir, mod.model.file)
		if err != nil {
			return nil, err
		}
		for _, g := range gates {
			fresh, err := runMarkgateVerify(g.markgateArgs("verify", pkg))
			if err != nil {
				return nil, fmt.Errorf("%s: %w", dir, err)
			}
			if !fresh {
				stale = append(stale, fmt.Sprintf("%s: no review is recorded under %s for the current state of %s; follow the skill %s, then run: go run ./cmd/spec-model review set %s", dir, g.key, strings.Join(g.include, ", "), g.skill, g.key))
			}
		}
		uncompared, err := verifyComparison(models, dir, mod.model.root)
		if err != nil {
			return nil, err
		}
		stale = append(stale, uncompared...)
	}
	fresh, err := runMarkgateVerify(scopedArgs("verify", textReview))
	if err != nil {
		return nil, err
	}
	if !fresh {
		stale = append(stale, fmt.Sprintf("no review is recorded under %s for the current texts of the pages; follow the skill verify-page-texts, then run: %s", textReview, "go "+strings.Join(scopedArgs("set", textReview), " ")))
	}
	return stale, nil
}

// runMarkgateVerify は、記録が今の状態と合っているかを返す
func runMarkgateVerify(args []string) (bool, error) {
	out, err := exec.Command("go", args...).CombinedOutput() //nolint:gosec // 引数はモデルのパスから組み立てたもの
	if err == nil {
		return true, nil
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 1 {
		return false, nil
	}
	return false, fmt.Errorf("markgate verify: %w: %s", err, strings.TrimSpace(string(out)))
}

// setReview は、モジュールの今の状態をレビュー済みとして記録する
// check が問題を見つけるモデルは、記録しない
func setReview(models, root, dir string) error {
	mod, err := loadModule(dir, root)
	if err != nil {
		return err
	}
	if problems := checkModule(dir, mod); len(problems) > 0 {
		return fmt.Errorf("%s has %d problems; run check first", dir, len(problems))
	}
	key, err := reviewKey(modelReview, models, dir)
	if err != nil {
		return err
	}
	pkg, err := packagePath(root)
	if err != nil {
		return err
	}
	described, err := moduleDirIn(tlaDir, models, dir)
	if err != nil {
		return err
	}
	return runMarkgateSet(markgateArgs("set", key, pkg, dir, described, mod.model.file))
}

// setScopedReview は、scopedGates が返すレビューのうち key のものを、対象のファイルの今の状態で記録する
func setScopedReview(models, root, key string) error {
	dirs, err := moduleDirs(models)
	if err != nil {
		return err
	}
	pkg, err := packagePath(root)
	if err != nil {
		return err
	}
	for _, dir := range dirs {
		// キーはモジュールの名前で終わるので、ほかのモジュールのモデルは読まない
		name, err := reviewKey("-", models, dir)
		if err != nil {
			return err
		}
		if !strings.HasSuffix(key, name) {
			continue
		}
		mod, err := loadModule(dir, root)
		if err != nil {
			return err
		}
		gates, err := scopedGates(models, root, pkg, dir, mod.model.file)
		if err != nil {
			return err
		}
		for _, g := range gates {
			if g.key == key {
				return runMarkgateSet(g.markgateArgs("set", pkg))
			}
		}
	}
	return fmt.Errorf("no module has the review %s", key)
}

func runMarkgateSet(args []string) error {
	out, err := exec.Command("go", args...).CombinedOutput() //nolint:gosec // 引数はモデルのパスから組み立てたもの
	if err != nil {
		return fmt.Errorf("markgate set: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}
