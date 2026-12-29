package main

import (
	"fmt"
	"regexp"
	"slices"

	"github.com/ikawaha/kagome-dict/uni"
	"github.com/ikawaha/kagome/v2/tokenizer"
)

var japanese = regexp.MustCompile(`[\p{Hiragana}\p{Katakana}\p{Han}]`)

// contentKinds は、ものや動作を表す語の品詞。助詞や助動詞は、同じものを指す語の候補にならない
var contentKinds = []string{"名詞", "動詞", "形容詞", "形状詞", "副詞"}

// morpheme は、文を分けた 1 つの語
type morpheme struct {
	surface string
	base    string // 活用をもとに戻した形。辞書に無い語では surface と同じ
	kind    string // 品詞
	detail  string // 品詞の細分類
	form    string // 活用形
}

// newSplitter は、文を語に分ける関数を返す
func newSplitter() (func(string) []morpheme, error) {
	t, err := tokenizer.New(uni.Dict(), tokenizer.OmitBosEos())
	if err != nil {
		return nil, fmt.Errorf("start the morphological analyzer: %w", err)
	}
	return func(text string) []morpheme {
		var found []morpheme
		for _, token := range t.Tokenize(text) {
			pos := append(token.POS(), "", "")
			if pos[0] == "空白" {
				continue
			}
			base, ok := token.BaseForm()
			if !ok || base == "" {
				base = token.Surface
			}
			form, _ := token.InflectionalForm()
			found = append(found, morpheme{surface: token.Surface, base: base, kind: pos[0], detail: pos[1], form: form})
		}
		return found
	}, nil
}

// wordsOf は、places の文が使う語から、その語を最初に使う文を引く表を返す
func wordsOf(split func(string) []morpheme, places []place) map[string]string {
	words := map[string]string{}
	for _, p := range places {
		for _, text := range p.Texts {
			for _, m := range split(text) {
				if !slices.Contains(contentKinds, m.kind) || !japanese.MatchString(m.base) {
					continue
				}
				if _, ok := words[m.base]; !ok {
					words[m.base] = fmt.Sprintf("%s: %s", p.At, text)
				}
			}
		}
	}
	return words
}
