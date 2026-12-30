// check-tla は、TLA+ の記述を TLC で検査し、どの .cfg も、.cfg が述べるとおりの結果になることを確かめる
//
// .cfg の 1 行目が `\* Expect: <TLC の出す文>` なら、その違反が見つかることを確かめる (規則を外すと性質が破れることを示す)。無ければ、違反が無いことを確かめる
package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
)

// 公開の後に差し替えられても気づけるように、ハッシュとダイジェストで固定する
const (
	jarURL    = "https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
	jarSHA256 = "660e7b331afbf57249801377f8352d12d953c838bf94e1dedd6b4c42bc6766c8"
	java      = "eclipse-temurin@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b"
)

const (
	jarName = "tla2tools.jar"
	noError = "Model checking completed. No error has been found."
	expect  = `\* Expect: `
)

var states = regexp.MustCompile(`[\d,]+ states generated, [\d,]+ distinct states found`)

// result は、1 つの .cfg を検査した結果
type result struct {
	expected string
	matched  bool
	states   string
	log      string
	err      error
}

func main() {
	if err := run("tla"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run は、dir の下のすべての .cfg を検査し、述べるとおりにならないものがあれば誤りを返す
func run(dir string) error {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	cfgs, err := findCfgs(dir)
	if err != nil {
		return err
	}
	// data/ は git に入らない
	data := filepath.Join(dir, "data")
	if err := fetchJar(data); err != nil {
		return err
	}
	results := make([]result, len(cfgs))
	slots := make(chan struct{}, max(runtime.NumCPU()/2, 1))
	var all sync.WaitGroup
	for i, cfg := range cfgs {
		all.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			results[i] = check(cfg, data)
		})
	}
	all.Wait()
	failed := 0
	for i, r := range results {
		rel, err := filepath.Rel(dir, cfgs[i])
		if err != nil {
			return err
		}
		if r.matched {
			fmt.Printf("ok: %s: %s %s\n", rel, r.expected, r.states)
			continue
		}
		failed++
		fmt.Printf("FAILED: %s: %s %s\n%s\n", rel, r.expected, r.states, r.log)
		if r.err != nil {
			fmt.Println(r.err)
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d .cfg failed", failed, len(cfgs))
	}
	return nil
}

func findCfgs(dir string) ([]string, error) {
	var cfgs []string
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && filepath.Ext(path) == ".cfg" {
			cfgs = append(cfgs, path)
		}
		return err
	})
	if err == nil && len(cfgs) == 0 {
		err = errors.New("no .cfg was found")
	}
	return cfgs, err
}

// fetchJar は、決まったハッシュの TLC が data に無ければ、ダウンロードして置く
func fetchJar(data string) error {
	path := filepath.Join(data, jarName)
	kept, err := os.ReadFile(path) //nolint:gosec // tla の下の決まったパス
	if err == nil && isExpectedJar(kept) {
		return nil
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("read TLC: %w", err)
	}
	response, err := http.Get(jarURL)
	if err != nil {
		return fmt.Errorf("download TLC: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("download TLC: %s returned %s", jarURL, response.Status)
	}
	fetched, err := io.ReadAll(response.Body)
	if err != nil {
		return fmt.Errorf("download TLC: %w", err)
	}
	if !isExpectedJar(fetched) {
		return fmt.Errorf("%s does not have the expected SHA-256", jarURL)
	}
	if err := os.MkdirAll(data, 0o755); err != nil { //nolint:gosec // コンテナの中の利用者が読む
		return fmt.Errorf("write TLC: %w", err)
	}
	if err := os.WriteFile(path, fetched, 0o644); err != nil { //nolint:gosec // コンテナの中の利用者が読む
		return fmt.Errorf("write TLC: %w", err)
	}
	return nil
}

func isExpectedJar(jar []byte) bool {
	return fmt.Sprintf("%x", sha256.Sum256(jar)) == jarSHA256
}

// check は、cfg を TLC で検査する。data は TLC を置いたディレクトリ
func check(cfg, data string) result {
	text, err := os.ReadFile(cfg) //nolint:gosec // tla の下のパス
	if err != nil {
		return result{err: fmt.Errorf("read %s: %w", cfg, err)}
	}
	expected := expectedMessage(string(text))
	name := filepath.Base(cfg)
	out, err := exec.Command("docker", "run", "--rm", "--network", "none", "-v", data+":/jar:ro", "-v", filepath.Dir(cfg)+":/spec:ro", "-w", "/spec", java, //nolint:gosec // 引数は自分で組み立てたもの
		"java", "-XX:+UseParallelGC", "-cp", "/jar/"+jarName, "tlc2.TLC", "-deadlock", "-metadir", "/tmp/tlc", "-config", name, moduleOf(name)).CombinedOutput()
	r := result{expected: expected, matched: strings.Contains(string(out), expected), log: string(out)}
	if found := states.FindAllString(r.log, -1); len(found) > 0 {
		r.states = found[len(found)-1]
	}
	// TLC は違反を見つけると 0 以外で終わるので、終了の値では決めず、述べた文が出なかったときの手がかりとして残す
	if !r.matched {
		r.err = err
	}
	return r
}

// expectedMessage は、.cfg の中身から、TLC が出すはずの文を返す
func expectedMessage(cfg string) string {
	first, _, _ := strings.Cut(cfg, "\n")
	if message, ok := strings.CutPrefix(strings.TrimSuffix(first, "\r"), expect); ok {
		return message
	}
	return noError
}

// moduleOf は、.cfg の名前から、検査する .tla の名前を拡張子を除いて返す
func moduleOf(cfg string) string {
	module, _, _ := strings.Cut(strings.TrimSuffix(cfg, ".cfg"), "-")
	return module
}
