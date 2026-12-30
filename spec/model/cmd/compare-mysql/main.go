// compare-mysql は、モデルの項目が述べることを、動いている MySQL と比べる
//
//	compare-mysql 011_storage/003_buffer           すべて比べ、どれも一致したら記録する
//	compare-mysql 011_storage/003_buffer lru dump  名前を挙げたものだけを比べ、記録しない
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"time"

	buffer "github.com/ren-yamanashi/minesql/spec/model/mysql-compare/011_storage/003_buffer"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// comparisonsDir は、比較を置くディレクトリ (パッケージの直下からのパス)
const comparisonsDir = "mysql-compare"

// module は、1 つのモジュールの比較
type module struct {
	prepare func(*mysql.Server)
	checks  map[string]func(*mysql.Server, *report.Report)
}

var modules = map[string]module{
	"011_storage/003_buffer": {prepare: buffer.Prepare, checks: buffer.Checks},
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	name, m, chosen, err := parse(args)
	if err != nil {
		return err
	}
	digests, err := itemDigests(name)
	if err != nil {
		return err
	}
	before, err := sourceDigest(".", name)
	if err != nil {
		return err
	}
	names := chosen
	if len(names) == 0 {
		names = slices.Sorted(maps.Keys(m.checks))
	}
	r := report.New(os.Stdout)
	if err := mysql.Try(func() { compare(m, names, r) }); err != nil {
		return err
	}
	if missed := printSummary(os.Stdout, r); missed > 0 {
		return fmt.Errorf("%d comparisons do not match", missed)
	}
	if len(chosen) > 0 {
		return nil
	}
	after, err := sourceDigest(".", name)
	if err != nil {
		return err
	}
	if before != after {
		return errors.New("比べている間に比較のコードが変わったので、記録しない")
	}
	return record(name, r, digests)
}

// parse は、比べるモジュールと、名前を挙げた比較を返す
func parse(args []string) (name string, m module, chosen []string, err error) {
	if len(args) == 0 {
		return "", module{}, nil, errors.New("usage: compare-mysql <module> [comparison ...]")
	}
	m, ok := modules[args[0]]
	if !ok {
		return "", module{}, nil, fmt.Errorf("%s has no comparison with MySQL", args[0])
	}
	for _, check := range args[1:] {
		if m.checks[check] == nil {
			return "", module{}, nil, fmt.Errorf("%s has no comparison %s; it has %s", args[0], check, strings.Join(slices.Sorted(maps.Keys(m.checks)), ", "))
		}
	}
	return args[0], m, args[1:], nil
}

func compare(m module, names []string, r *report.Report) {
	server := mysql.Create(filepath.Join(comparisonsDir, "data"))
	defer server.Remove()
	interrupted := make(chan os.Signal, 1)
	signal.Notify(interrupted, os.Interrupt)
	go func() {
		<-interrupted
		_ = mysql.Try(server.Remove)
		os.Exit(130)
	}()
	m.prepare(server)
	for _, name := range names {
		fmt.Printf("== %s\n", name)
		started := time.Now()
		m.checks[name](server, r)
		fmt.Printf("-- %s: %.1f 秒\n", name, time.Since(started).Seconds())
	}
}

// printSummary は、結果の数と一致しなかった比較を out に書き、一致しなかった数を返す
func printSummary(out io.Writer, r *report.Report) int {
	missed := r.Mismatches()
	_, _ = fmt.Fprintf(out, "一致 %d、不一致 %d、動かし直した比較 %d\n", len(r.Results)-len(missed), len(missed), len(r.Retried))
	for _, result := range missed {
		_, _ = fmt.Fprintf(out, "不一致: %s\n    決まる値: %s\n    観測: %s\n", strings.Join(result.Items, " "), result.Expected, result.Observed)
	}
	return len(missed)
}

// itemDigests は、モジュールの項目の述べる内容のハッシュを、項目の ID から引く
func itemDigests(name string) (map[string]string, error) {
	out, err := specModel("compare", "digests", "models/"+name)
	if err != nil {
		return nil, err
	}
	var digests map[string]string
	if err := json.Unmarshal(out, &digests); err != nil {
		return nil, fmt.Errorf("read digests: %w", err)
	}
	return digests, nil
}

func specModel(args ...string) ([]byte, error) {
	cmd := exec.Command("go", append([]string{"run", "./cmd/spec-model"}, args...)...) //nolint:gosec // 引数は自分で組み立てたもの
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("spec-model %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}

// sourceDigest は、モジュールの比較のコードのハッシュを返す。対象は、.markgate.yml が比較の記録に入れる Go のファイルと同じ
func sourceDigest(root, name string) (string, error) {
	digest := sha256.New()
	for _, dir := range []string{"cmd/compare-mysql", comparisonsDir + "/mysql", comparisonsDir + "/report", comparisonsDir + "/" + name} {
		files, err := filepath.Glob(filepath.Join(root, dir, "*.go"))
		if err != nil {
			return "", fmt.Errorf("list the comparisons: %w", err)
		}
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			text, err := os.ReadFile(file) //nolint:gosec // 比較のコードのパス
			if err != nil {
				return "", fmt.Errorf("read the comparisons: %w", err)
			}
			digest.Write(text)
		}
	}
	return fmt.Sprintf("%x", digest.Sum(nil)), nil
}

// record は、比べた項目の今のハッシュを compared.json に書き、比べたものとして記録する
func record(name string, r *report.Report, digests map[string]string) error {
	text, err := comparedText(r, digests)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(comparisonsDir, name, "compared.json"), text, 0o644); err != nil { //nolint:gosec // git に入れるファイル
		return fmt.Errorf("write the result: %w", err)
	}
	_, err = specModel("compare", "set", "models/"+name)
	return err
}

func comparedText(r *report.Report, digests map[string]string) ([]byte, error) {
	items := map[string]string{}
	for _, item := range r.Compared() {
		if digests[item] == "" {
			return nil, fmt.Errorf("%s is not an item of the model", item)
		}
		items[item] = digests[item]
	}
	var text bytes.Buffer
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	err := encoder.Encode(struct {
		Image   string            `json:"image"`
		Items   map[string]string `json:"items"`
		Retried map[string]string `json:"retried"`
	}{mysql.Image, items, r.Retried})
	return text.Bytes(), err
}
