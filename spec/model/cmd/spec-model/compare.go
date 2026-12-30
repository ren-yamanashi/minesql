package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
)

// comparisonsDir は、動いている MySQL との比較を、モジュールごとのディレクトリに置くディレクトリ (パッケージの直下からのパス)
const comparisonsDir = "mysql-compare"

// mysqlCompare は、MySQL との比較の記録に付けるキーの頭
const mysqlCompare = "mysql-compare-"

// uncomparedReasons は、比較の無い項目の理由の書き出しに使える語
var uncomparedReasons = []string{"Read in the source of MySQL: ", "Not compared yet: "}

// itemName は、比較のスクリプトの中で項目を名指しする文字列。部分を名指しするときは、項目の後ろに # と部分を付ける
var itemName = regexp.MustCompile(`"([a-z]+\.[A-Za-z0-9.-]+)(?:#([^"\n]+))?"`)

// comparison は、1 つのモジュールの MySQL との比較
type comparison struct {
	// named は、比較のスクリプトが名指しする項目の部分を、項目の位置から引く (項目の全体の名指しは空の文字列)
	named map[string][]string
	// uncompared は、比較の無い項目の理由を、項目の位置から引く
	uncompared map[string]string
	// compared は、最後に比べたときの項目の中身のハッシュを、項目の位置から引く
	compared map[string]string
}

// moduleDirIn は、base の下で、dir のモジュールのものを置くディレクトリを返す
func moduleDirIn(base, models, dir string) (string, error) {
	rel, err := filepath.Rel(models, dir)
	if err != nil {
		return "", fmt.Errorf("find the directory of %s: %w", dir, err)
	}
	return filepath.Join(base, rel), nil
}

// readComparison は、dir にある比較を読む。dir が無ければ、found は false になる
func readComparison(dir string, root map[string]any) (c comparison, found bool, err error) {
	if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
		return comparison{}, false, nil
	}
	scripts, err := filepath.Glob(filepath.Join(dir, "check_*.go"))
	if err != nil {
		return comparison{}, false, fmt.Errorf("list comparisons: %w", err)
	}
	c.named = map[string][]string{}
	for _, script := range scripts {
		if strings.HasSuffix(script, "_test.go") {
			continue
		}
		text, err := os.ReadFile(script) //nolint:gosec // dir は mysql-compare の下のパス
		if err != nil {
			return comparison{}, false, fmt.Errorf("read comparison: %w", err)
		}
		addNamed(c.named, root, string(text))
	}
	if err := readJSON(filepath.Join(dir, "uncompared.json"), &c.uncompared); err != nil {
		return comparison{}, false, err
	}
	var last struct {
		Items map[string]string `json:"items"`
	}
	if err := readJSON(filepath.Join(dir, "compared.json"), &last); err != nil {
		return comparison{}, false, err
	}
	c.compared = last.Items
	return c, true, nil
}

// readJSON は、path の JSON を target に読む。path が無ければ、何もしない
func readJSON(path string, target any) error {
	data, err := os.ReadFile(path) //nolint:gosec // mysql-compare の下のパス
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if err := json.Unmarshal(data, target); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	return nil
}

// addNamed は、text の中の項目の名指しを named に足す
func addNamed(named map[string][]string, root map[string]any, text string) {
	for _, found := range itemName.FindAllStringSubmatch(text, -1) {
		kind, _, _ := strings.Cut(found[1], ".")
		if _, ok := root[kind]; ok {
			named[found[1]] = append(named[found[1]], found[2])
		}
	}
}

// comparableItems は、MySQL と比べる対象になる項目の中身を、項目の位置から引く
func comparableItems(root map[string]any) map[string]map[string]any {
	items := map[string]map[string]any{}
	for kind, value := range root {
		if kind == "module" || kind == "references" {
			continue
		}
		entries, _ := value.(map[string]any)
		for id, entry := range entries {
			if fields, ok := entry.(map[string]any); ok {
				items[joinItem(kind, id)] = fields
			}
		}
	}
	return items
}

// checkComparison は、比較にも理由の表にも無い項目と、項目に合わない名指しと理由を返す
func checkComparison(root map[string]any, c comparison) []string {
	items := comparableItems(root)
	var problems []string
	for item, fields := range items {
		_, named := c.named[item]
		_, explained := c.uncompared[item]
		differs := fields[differsField] == true
		switch {
		case named && explained:
			problems = append(problems, item+" is named by a comparison with MySQL and has a reason not to be compared")
		case differs && explained:
			problems = append(problems, item+" differs from MySQL and needs no reason not to be compared")
		case !named && !explained && !differs:
			problems = append(problems, item+" is named by no comparison with MySQL and has no reason in uncompared.json")
		}
	}
	problems = append(problems, checkNamed(items, c.named, "a comparison with MySQL")...)
	for item, reason := range c.uncompared {
		if _, ok := items[item]; !ok {
			problems = append(problems, "uncompared.json has a reason for "+item+", which is not an item of the model")
		}
		if !hasReason(reason) {
			problems = append(problems, fmt.Sprintf("the reason of %s in uncompared.json does not start with one of %q, or says nothing after it", item, uncomparedReasons))
		}
	}
	sort.Strings(problems)
	return problems
}

// checkNamed は、namer が名指しする項目と部分のうち、items に無いものを述べる文を返す
func checkNamed(items map[string]map[string]any, named map[string][]string, namer string) []string {
	var problems []string
	for item, parts := range named {
		fields, ok := items[item]
		if !ok {
			problems = append(problems, fmt.Sprintf("%s names %s, which is not an item of the model", namer, item))
			continue
		}
		for _, part := range parts {
			if part != "" && !resolvePart(fields, part) {
				problems = append(problems, fmt.Sprintf("%s names %s of %s, which the item does not have", namer, part, item))
			}
		}
	}
	return problems
}

func hasReason(reason string) bool {
	return slices.ContainsFunc(uncomparedReasons, func(prefix string) bool {
		rest, ok := strings.CutPrefix(reason, prefix)
		return ok && strings.TrimSpace(rest) != ""
	})
}

// staleItems は、比較が名指しする項目のうち、最後に比べた後に述べる内容が変わったものと、まだ比べていないものを返す
func staleItems(c comparison, digests map[string]string) []string {
	var stale []string
	for item := range c.named {
		if c.compared[item] == "" || c.compared[item] != digests[item] {
			stale = append(stale, item)
		}
	}
	sort.Strings(stale)
	return stale
}

// verifyComparison は、dir のモジュールの比較が、今の項目と今のスクリプトで行われていなければ、そのことを述べる文を返す
func verifyComparison(models, dir string, root map[string]any) ([]string, error) {
	at, err := moduleDirIn(comparisonsDir, models, dir)
	if err != nil {
		return nil, err
	}
	c, found, err := readComparison(at, root)
	if err != nil || !found {
		return nil, err
	}
	again := fmt.Sprintf("run: go run ./cmd/compare-mysql %s", strings.TrimPrefix(filepath.ToSlash(at), comparisonsDir+"/"))
	digests, err := itemDigests(root)
	if err != nil {
		return nil, err
	}
	if stale := staleItems(c, digests); len(stale) > 0 {
		return []string{fmt.Sprintf("%s: %s changed after the last comparison with MySQL; %s", dir, strings.Join(stale, ", "), again)}, nil
	}
	key, err := reviewKey(mysqlCompare, models, dir)
	if err != nil {
		return nil, err
	}
	fresh, err := runMarkgateVerify(scopedArgs("verify", key))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", dir, err)
	}
	if !fresh {
		return []string{fmt.Sprintf("%s: the scripts of the comparison with MySQL changed after the last comparison; %s", dir, again)}, nil
	}
	return nil, nil
}

// setComparison は、dir のモジュールの比較を、今のスクリプトで行ったものとして記録する
func setComparison(models, dir string) error {
	key, err := reviewKey(mysqlCompare, models, dir)
	if err != nil {
		return err
	}
	out, err := exec.Command("go", scopedArgs("set", key)...).CombinedOutput() //nolint:gosec // 引数はモデルのパスから組み立てたもの
	if err != nil {
		return fmt.Errorf("markgate set: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}
