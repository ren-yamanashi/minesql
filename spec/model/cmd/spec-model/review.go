package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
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

// propertyReview は、シミュレーションの性質をモデルと読み比べるレビューの記録に付けるキーの頭
const propertyReview = "property-review-"

// coverageReview は、ページがモデルを覆う表をページと読み比べるレビューの記録に付けるキーの頭
const coverageReview = "coverage-review-"

// textReview は、ページが見せる文のレビューの記録に付けるキー。文の一覧は 1 つなので、モジュールごとに分けない
const textReview = "text-review"

// coverageTables は、ページがモデルを覆う表を置くディレクトリ (リポジトリの直下からのパス)
const coverageTables = "spec/visualize/coverage"

// scopedReviews は、モデルのレビューのほかに、モジュールごとに記録するレビュー
// 記録の対象にするファイルは、リポジトリの直下の .markgate.yml がキーごとに持つ
var scopedReviews = []struct {
	prefix string // 記録に付けるキーの頭
	skill  string // レビューの手順を持つ skill
}{
	{prefix: "mysql-review-", skill: "verify-spec-against-mysql"},
	{prefix: propertyReview, skill: "verify-properties"},
	{prefix: coverageReview, skill: "verify-coverage"},
}

// hasCoverageTable は、dir のモジュールがページがモデルを覆う表を持つかを返す
func hasCoverageTable(models, root, dir string) (bool, error) {
	rel, err := filepath.Rel(models, dir)
	if err != nil {
		return false, fmt.Errorf("find table of %s: %w", dir, err)
	}
	_, err = os.Stat(filepath.Join(root, coverageTables, rel+".json"))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// hasSimulation は、dir のモジュールを meta.ts で名指しするページのうち、simulate ディレクトリを持つものがあるかを返す
func hasSimulation(models, root, dir string) (bool, error) {
	rel, err := filepath.Rel(models, dir)
	if err != nil {
		return false, fmt.Errorf("find simulation of %s: %w", dir, err)
	}
	site := filepath.Join(root, "spec", "visualize", "src")
	declared, err := os.ReadFile(filepath.Join(site, "model", "model.ts")) //nolint:gosec // リポジトリの中の決まったパス
	if err != nil {
		return false, fmt.Errorf("find simulation of %s: %w", dir, err)
	}
	constant := regexp.MustCompile(`export const (\w+) = "` + regexp.QuoteMeta(filepath.ToSlash(rel)) + `"`).FindSubmatch(declared)
	if constant == nil {
		return false, nil
	}
	simulations, err := filepath.Glob(filepath.Join(site, "pages", "*", "simulate"))
	if err != nil {
		return false, fmt.Errorf("find simulation of %s: %w", dir, err)
	}
	named := regexp.MustCompile(`\bmodule: ` + string(constant[1]) + `\b`)
	for _, simulation := range simulations {
		meta, err := os.ReadFile(filepath.Join(filepath.Dir(simulation), "meta.ts")) //nolint:gosec // リポジトリの中のページのパス
		if err != nil {
			return false, fmt.Errorf("find simulation of %s: %w", dir, err)
		}
		if named.Match(meta) {
			return true, nil
		}
	}
	return false, nil
}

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
		scoped, err := verifyScopedReviews(models, root, dir)
		if err != nil {
			return nil, err
		}
		stale = append(stale, scoped...)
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

// verifyScopedReviews は、dir のモジュールの scopedReviews のうち、対象のファイルが最後のレビューの後に変わったものを返す
// ページがモデルを覆う表を持たないモジュールには表のレビューの記録を、シミュレーションを持たないモジュールには性質のレビューの記録を求めない
func verifyScopedReviews(models, root, dir string) ([]string, error) {
	hasTable, err := hasCoverageTable(models, root, dir)
	if err != nil {
		return nil, err
	}
	simulated, err := hasSimulation(models, root, dir)
	if err != nil {
		return nil, err
	}
	var stale []string
	for _, review := range scopedReviews {
		if review.prefix == coverageReview && !hasTable || review.prefix == propertyReview && !simulated {
			continue
		}
		key, err := reviewKey(review.prefix, models, dir)
		if err != nil {
			return nil, err
		}
		fresh, err := runMarkgateVerify(scopedArgs("verify", key))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		if !fresh {
			stale = append(stale, fmt.Sprintf("%s: no review is recorded under %s for the current state of its files in .markgate.yml; follow the skill %s, then run: %s", dir, key, review.skill, "go "+strings.Join(scopedArgs("set", key), " ")))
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
	out, err := exec.Command("go", markgateArgs("set", key, pkg, dir, described, mod.model.file)...).CombinedOutput() //nolint:gosec // 引数はモデルのパスから組み立てたもの
	if err != nil {
		return fmt.Errorf("markgate set: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}
