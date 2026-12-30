package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

// mysqlReview は、仕様書を MySQL のソースと読み比べるレビューの記録に付けるキーの頭
const mysqlReview = "mysql-review-"

// propertyReview は、シミュレーションの性質をモデルと読み比べるレビューの記録に付けるキーの頭
const propertyReview = "property-review-"

// coverageReview は、ページがモデルを覆う表をページと読み比べるレビューの記録に付けるキーの頭
const coverageReview = "coverage-review-"

// coverageTables は、ページがモデルを覆う表を置くディレクトリ (リポジトリの直下からのパス)
const coverageTables = "spec/visualize/coverage"

// propertyFiles は、性質のレビューの対象にするファイルを、モジュールごとの JSON に持つディレクトリ (リポジトリの直下からのパス)
const propertyFiles = "spec/visualize/property-files"

// gate は、1 つのレビューの記録と、その対象のファイル
type gate struct {
	key     string
	skill   string   // レビューの手順を持つ skill
	include []string // リポジトリの直下からのパスか glob
}

// textReview は、ページが見せる文のレビューの記録に付けるキーの頭
const textReview = "text-review-"

// textLists は、ページが見せる文の一覧を置くディレクトリ (リポジトリの直下からのパス)
const textLists = "spec/visualize/texts"

// sharedTexts は、どのモジュールにも属さないファイルの文のレビュー
var sharedTexts = gate{key: textReview + "shared", skill: "verify-page-texts", include: []string{textLists + "/shared.json"}}

// scopedGates は、dir のモジュールの、モデルのレビューのほかのレビューを返す
// ページがモデルを覆う表を持たないモジュールには表のレビューを、シミュレーションを持たないモジュールには性質のレビューを入れない
func scopedGates(models, root, pkg, dir, specFile string) ([]gate, error) {
	rel, err := filepath.Rel(models, dir)
	if err != nil {
		return nil, fmt.Errorf("find the reviews of %s: %w", dir, err)
	}
	model := path.Join(pkg, filepath.ToSlash(dir), "**")
	gates := []gate{
		{key: mysqlReview, skill: "verify-spec-against-mysql", include: []string{specFile}},
		{key: textReview, skill: "verify-page-texts", include: []string{path.Join(textLists, filepath.ToSlash(rel)+".json")}},
	}
	simulated, err := hasSimulation(models, root, dir)
	if err != nil {
		return nil, err
	}
	if simulated {
		files, err := readPropertyFiles(root, rel)
		if err != nil {
			return nil, err
		}
		gates = append(gates, gate{key: propertyReview, skill: "verify-properties", include: append([]string{model}, files...)})
	}
	hasTable, err := hasCoverageTable(models, root, dir)
	if err != nil {
		return nil, err
	}
	if hasTable {
		table := path.Join(coverageTables, filepath.ToSlash(rel)+".json")
		gates = append(gates, gate{key: coverageReview, skill: "verify-coverage", include: []string{model, table}})
	}
	for i := range gates {
		if gates[i].key, err = reviewKey(gates[i].key, models, dir); err != nil {
			return nil, err
		}
	}
	return gates, nil
}

// findGate は、scopedGates が返すレビューと sharedTexts から、key のものを返す
// specFile は、モジュールのディレクトリから、仕様書のパスを返す
func findGate(models, root, pkg, key string, specFile func(dir string) (string, error)) (gate, error) {
	if key == sharedTexts.key {
		return sharedTexts, nil
	}
	dirs, err := moduleDirs(models)
	if err != nil {
		return gate{}, err
	}
	for _, dir := range dirs {
		// キーはモジュールの名前で終わるので、ほかのモジュールの仕様書のパスは求めない
		name, err := reviewKey("-", models, dir)
		if err != nil {
			return gate{}, err
		}
		if !strings.HasSuffix(key, name) {
			continue
		}
		file, err := specFile(dir)
		if err != nil {
			return gate{}, err
		}
		gates, err := scopedGates(models, root, pkg, dir, file)
		if err != nil {
			return gate{}, err
		}
		for _, g := range gates {
			if g.key == key {
				return g, nil
			}
		}
	}
	return gate{}, fmt.Errorf("no module has the review %s", key)
}

// readPropertyFiles は、rel のモジュールの性質のレビューの対象にする、モデルのほかのファイルを返す
func readPropertyFiles(root, rel string) ([]string, error) {
	file := path.Join(propertyFiles, filepath.ToSlash(rel)+".json")
	data, err := os.ReadFile(filepath.Join(root, file)) //nolint:gosec // リポジトリの中のモジュールのパス
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%s has a simulation, but %s does not list the files of its properties", rel, file)
	}
	if err != nil {
		return nil, fmt.Errorf("read the files of the properties: %w", err)
	}
	var files []string
	if err := json.Unmarshal(data, &files); err != nil {
		return nil, fmt.Errorf("parse %s: %w", file, err)
	}
	return files, nil
}

// markgateArgs は、g の対象のファイルを渡して markgate を呼ぶ引数を返す
// pkg は、リポジトリの直下からパッケージまでのパス (markgate はパスをリポジトリの直下から読む)
func (g gate) markgateArgs(action, pkg string) []string {
	args := []string{"tool", "markgate", action, g.key, "--hash", "files"}
	for _, file := range g.include {
		args = append(args, "--include", file)
	}
	return append(args, "--state-dir", path.Join(pkg, reviewedDir))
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
