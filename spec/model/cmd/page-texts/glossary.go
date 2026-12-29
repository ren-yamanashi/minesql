package main

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// 用語集の表の列の見出し
const (
	wordColumn      = "採用する語"
	avoidedColumn   = "使わない言い換え"
	modulesColumn   = "当てはめるモジュール"
	unsearchedTitle = "機械が探さない言い換え"
)

// term は、用語集の 1 つの行
type term struct {
	words      []string // 採用する語
	avoided    []string // 使わない言い換え
	modules    []string // 当てはめるモジュール。空なら、すべてのモジュール
	unsearched []string // 使わない言い換えのうち、機械が探さないもの
}

var (
	cellBorder = regexp.MustCompile(`(\\\|)|\|`)
	note       = regexp.MustCompile(`\s*[(（].*$`)
)

// readGlossary は、用語集の表の行を読む
func readGlossary(text string) ([]term, error) {
	var terms []term
	var titles []string
	for line := range strings.Lines(text) {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "|") {
			titles = nil
			continue
		}
		cells := splitRow(line)
		if titles == nil {
			titles = cells
			for _, title := range []string{wordColumn, avoidedColumn, modulesColumn, unsearchedTitle} {
				if !slices.Contains(titles, title) {
					return nil, fmt.Errorf("a table of the glossary has no column %s", title)
				}
			}
			continue
		}
		if strings.Trim(strings.Join(cells, ""), "-: ") == "" {
			continue
		}
		if len(cells) != len(titles) {
			return nil, fmt.Errorf("the row of %s has %d cells, and its table has %d columns", cells[0], len(cells), len(titles))
		}
		cell := func(title string) []string { return splitWords(cells[slices.Index(titles, title)]) }
		terms = append(terms, term{words: cell(wordColumn), avoided: cell(avoidedColumn), modules: cell(modulesColumn), unsearched: cell(unsearchedTitle)})
	}
	return terms, nil
}

// splitRow は、表の行をセルに分ける。\| はセルの区切りにしない
func splitRow(line string) []string {
	const border = "\x00"
	line = cellBorder.ReplaceAllStringFunc(line, func(found string) string {
		if found == "|" {
			return border
		}
		return "|"
	})
	cells := strings.Split(strings.Trim(line, border), border)
	for i, cell := range cells {
		cells[i] = strings.TrimSpace(cell)
	}
	return cells
}

// splitWords は、セルを「、」と「 / 」で語に分け、括弧の注記とバッククォートを外す。括弧の中では分けない
func splitWords(cell string) []string {
	var words []string
	depth, start := 0, 0
	add := func(word string) {
		word = strings.Trim(note.ReplaceAllString(strings.TrimSpace(word), ""), "`")
		if word != "" {
			words = append(words, word)
		}
	}
	cell = strings.ReplaceAll(cell, " / ", "、")
	for at, letter := range cell {
		switch letter {
		case '(', '（':
			depth++
		case ')', '）':
			depth--
		case '、':
			if depth == 0 {
				add(cell[start:at])
				start = at + len("、")
			}
		}
	}
	add(cell[start:])
	return words
}

// checkGlossary は、用語集の行のうち、検査に使えないものを返す
func checkGlossary(terms []term, hasModule func(string) bool) []string {
	var problems []string
	for _, t := range terms {
		for _, module := range t.modules {
			if !hasModule(module) {
				problems = append(problems, fmt.Sprintf("the row of %s names the module %s, which spec/docs does not have", t.words[0], module))
			}
		}
		for _, word := range t.unsearched {
			if !slices.Contains(t.avoided, word) {
				problems = append(problems, fmt.Sprintf("the row of %s marks %s, which is not a word that the row tells not to use", t.words[0], word))
			}
		}
	}
	return problems
}

// appliesTo は、用語集の行を module の文に当てはめるかを返す
func (t term) appliesTo(module string) bool {
	return len(t.modules) == 0 || slices.ContainsFunc(t.modules, func(scope string) bool {
		return module == scope || strings.HasPrefix(module, scope+"/")
	})
}

// checkTexts は、文にある、使わない言い換えを返す
func checkTexts(terms []term, places []place) []string {
	var problems []string
	for _, t := range terms {
		for _, word := range t.avoided {
			if slices.Contains(t.unsearched, word) || slices.Contains(t.words, word) {
				continue
			}
			whole := wholeWord(word)
			covers := coveringWords(terms, word)
			for _, p := range places {
				if !t.appliesTo(p.Module) {
					continue
				}
				for _, text := range p.Texts {
					if hasUncovered(text, whole, covers) {
						problems = append(problems, fmt.Sprintf("%s: %q has %s; the glossary tells to write %s", p.At, text, word, strings.Join(t.words, " / ")))
					}
				}
			}
		}
	}
	return problems
}

// wholeWord は、word を探す正規表現を返す。英数字の語は、別の英数字の語の一部としては見つけない
func wholeWord(word string) *regexp.Regexp {
	pattern := regexp.QuoteMeta(word)
	if isWordLetter(word[0]) {
		pattern = `\b` + pattern
	}
	if isWordLetter(word[len(word)-1]) {
		pattern += `\b`
	}
	return regexp.MustCompile(pattern)
}

func isWordLetter(letter byte) bool {
	return letter == '_' || '0' <= letter && letter <= '9' || 'a' <= letter && letter <= 'z' || 'A' <= letter && letter <= 'Z'
}

// coveringWords は、採用する語のうち、word を一部に含むものを返す
func coveringWords(terms []term, word string) []string {
	var covers []string
	for _, t := range terms {
		for _, adopted := range t.words {
			if adopted != word && strings.Contains(adopted, word) {
				covers = append(covers, adopted)
			}
		}
	}
	return covers
}

// hasUncovered は、text に、採用する語の一部ではない word があるかを返す
func hasUncovered(text string, word *regexp.Regexp, covers []string) bool {
	return slices.ContainsFunc(word.FindAllStringIndex(text, -1), func(found []int) bool {
		return !slices.ContainsFunc(covers, func(cover string) bool {
			for from := 0; ; {
				at := strings.Index(text[from:], cover)
				if at < 0 {
					return false
				}
				start := from + at
				if start <= found[0] && found[1] <= start+len(cover) {
					return true
				}
				from = start + 1
			}
		})
	})
}
