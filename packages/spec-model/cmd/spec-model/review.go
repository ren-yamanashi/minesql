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

var notKeyCharacter = regexp.MustCompile(`[^a-z0-9]+`)

// reviewKey は、モジュールのレビュー済みの記録に付けるキーを返す
// markgate のキーは英小文字、数字、ハイフンだけなので、モデルのディレクトリのパスのほかの文字をハイフンにする
func reviewKey(models, dir string) (string, error) {
	rel, err := filepath.Rel(models, dir)
	if err != nil {
		return "", fmt.Errorf("name review of %s: %w", dir, err)
	}
	name := strings.Trim(notKeyCharacter.ReplaceAllString(strings.ToLower(filepath.ToSlash(rel)), "-"), "-")
	if name == "" {
		return "", fmt.Errorf("name review of %s: the path has no letter or digit", dir)
	}
	return "model-review-" + name, nil
}

// markgateArgs は、モジュールの仕様書とモデルを範囲にして markgate を呼ぶ引数を返す
// pkg は、リポジトリの直下からパッケージまでのパス (markgate はパスをリポジトリの直下から読む)
func markgateArgs(action, key, pkg, dir, specFile string) []string {
	return []string{
		"tool", "markgate", action, key,
		"--hash", "files",
		"--include", specFile,
		"--include", path.Join(pkg, filepath.ToSlash(dir), "**"),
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

// verifyReviews は、仕様書かモデルが最後のレビューの後に変わったモジュールを返す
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
		key, err := reviewKey(models, dir)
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
		fresh, err := runMarkgateVerify(markgateArgs("verify", key, pkg, dir, mod.model.file))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		if !fresh {
			stale = append(stale, fmt.Sprintf("%s: no review is recorded for the current state of the model and %s; review it as README.md describes, then run: go run ./cmd/spec-model review set %s", dir, mod.model.file, dir))
		}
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
// 仕様書の行との突き合わせが通っていないモデルは、記録しない
func setReview(models, root, dir string) error {
	mod, err := loadModule(dir, root)
	if err != nil {
		return err
	}
	if problems := check(parseSpec(mod.text), mod.model); len(problems) > 0 {
		return fmt.Errorf("%s has %d problems; run check first", dir, len(problems))
	}
	key, err := reviewKey(models, dir)
	if err != nil {
		return err
	}
	pkg, err := packagePath(root)
	if err != nil {
		return err
	}
	out, err := exec.Command("go", markgateArgs("set", key, pkg, dir, mod.model.file)...).CombinedOutput() //nolint:gosec // 引数はモデルのパスから組み立てたもの
	if err != nil {
		return fmt.Errorf("markgate set: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}
