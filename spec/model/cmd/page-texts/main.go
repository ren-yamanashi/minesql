// page-texts は、ページが見せる日本語の文 (spec/visualize/texts/) を用語集と突き合わせ、文のレビューで先に読む所を並べる
//
//	check    用語集の「使わない言い換え」が、文に無いことを確かめる
//	changed  最後のレビューの後に変わった文を、場所ごとに書く
//	words    変わった文だけが使う語を、その語を使う文と一緒に書き、続けて、ほかの文が使う語を書く
//	clauses  変わった文のうち、目的語を取る動詞で終わる節に目的語が無いものを書く
//	new-words <ref>  分かれた後に、このブランチが使い始めた語と、ref (e.g. origin/main) が使い始めた語を、使う文と一緒に書く
package main

import (
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const glossaryFile = "spec/docs/glossary.md"

func main() {
	root := flag.String("root", "../..", "リポジトリの直下のディレクトリ")
	flag.Parse()

	problems, err := run(flag.Args(), *root, os.Stdout)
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
func run(args []string, root string, out io.Writer) ([]string, error) {
	switch {
	case len(args) == 2 && args[0] == "new-words":
		return nil, writeNewWords(root, args[1], out) //nolint:gosec // 長さは case の条件で確かめている
	case len(args) != 1 || !slices.Contains([]string{"check", "changed", "words", "clauses"}, args[0]):
		return nil, fmt.Errorf("usage: page-texts [-root dir] check | changed | words | clauses | new-words <ref>")
	}
	places, err := readLists(root)
	if err != nil {
		return nil, err
	}
	if args[0] == "check" {
		return checkList(root, places)
	}
	reviewed, err := reviewedPlaces(root)
	if err != nil {
		return nil, err
	}
	changed, kept := changedPlaces(reviewed, places)
	if args[0] == "changed" {
		return nil, writeLines(out, changedLines(changed))
	}
	split, err := newSplitter()
	if err != nil {
		return nil, err
	}
	if args[0] == "words" {
		return nil, writeLines(out, wordLines(wordsOf(split, changed), wordsOf(split, kept)))
	}
	return nil, writeLines(out, clauseLines(split, changed, transitiveVerbs(split, places)))
}

func writeLines(out io.Writer, lines []string) error {
	for _, line := range lines {
		if _, err := fmt.Fprintln(out, line); err != nil {
			return err
		}
	}
	return nil
}

func checkList(root string, places []place) ([]string, error) {
	text, err := os.ReadFile(filepath.Join(root, glossaryFile)) //nolint:gosec // リポジトリの中の決まったパス
	if err != nil {
		return nil, fmt.Errorf("read glossary: %w", err)
	}
	terms, err := readGlossary(string(text))
	if err != nil {
		return nil, err
	}
	problems := checkGlossary(terms, func(module string) bool {
		info, err := os.Stat(filepath.Join(root, filepath.Dir(glossaryFile), module))
		return err == nil && info.IsDir()
	})
	return append(problems, checkTexts(terms, places)...), nil
}

func changedLines(changed []place) []string {
	var lines []string
	for _, p := range changed {
		lines = append(lines, p.At)
		for _, text := range p.Texts {
			lines = append(lines, "  "+text)
		}
	}
	return lines
}

func wordLines(changed, kept map[string]string) []string {
	lines := []string{"# words that only the changed texts use"}
	for _, word := range slices.Sorted(maps.Keys(changed)) {
		if _, ok := kept[word]; !ok {
			lines = append(lines, word+"\t"+changed[word])
		}
	}
	return append(lines, "# words that the other texts use", strings.Join(slices.Sorted(maps.Keys(kept)), " "))
}

func clauseLines(split func(string) []morpheme, changed []place, transitive map[string]bool) []string {
	var lines []string
	for _, p := range changed {
		for _, text := range p.Texts {
			for _, verb := range clausesWithoutObject(split(text), transitive) {
				lines = append(lines, fmt.Sprintf("%s\t%s: %s", verb, p.At, text))
			}
		}
	}
	return lines
}
