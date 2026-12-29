package main

import (
	"slices"
	"strings"
)

// voices は、付くと目的語が主語になる、または目的語が変わる語
var voices = []string{"れる", "られる", "せる", "させる", "できる"}

// verb は、文の中の 1 つの動詞
type verb struct {
	at   int    // 動詞の先頭の語の位置
	end  int    // 動詞の次の語の位置
	base string // e.g. 書く、解放する
}

// verbsOf は、文の動詞を並びの順に返す。補助の動詞 (e.g. 書いている の いる) と、名詞の一部 (e.g. 書き出し中 の 書き出し) は返さない
func verbsOf(sentence []morpheme) []verb {
	var verbs []verb
	for i, m := range sentence {
		if m.kind != "動詞" {
			continue
		}
		if i > 0 && m.base == "する" && sentence[i-1].kind == "名詞" {
			verbs = append(verbs, verb{at: i - 1, end: i + 1, base: sentence[i-1].base + "する"})
			continue
		}
		isAuxiliary := m.detail == "非自立可能" && i > 0 && (sentence[i-1].kind == "動詞" || sentence[i-1].detail == "接続助詞")
		isNoun := strings.HasPrefix(m.form, "連用形") && i+1 < len(sentence) && slices.Contains([]string{"名詞", "接尾辞"}, sentence[i+1].kind)
		if !isAuxiliary && !isNoun {
			verbs = append(verbs, verb{at: i, end: i + 1, base: m.base})
		}
	}
	return verbs
}

func isObjectMark(m morpheme) bool {
	return m.detail == "格助詞" && m.surface == "を"
}

// transitiveVerbs は、places の文のどれかで「を」の直後にある動詞を返す。辞書は、動詞が目的語を取るかを持たない
func transitiveVerbs(split func(string) []morpheme, places []place) map[string]bool {
	found := map[string]bool{}
	for _, p := range places {
		for _, text := range p.Texts {
			sentence := split(text)
			for _, v := range verbsOf(sentence) {
				if v.at > 0 && isObjectMark(sentence[v.at-1]) {
					found[v.base] = true
				}
			}
		}
	}
	return found
}

// endsClause は、動詞が節の終わりにあるかを返す。名詞の前の動詞 (e.g. 書くページ) は、節の終わりにしない
func endsClause(sentence []morpheme, v verb) bool {
	for _, m := range sentence[v.end:] {
		switch {
		case slices.Contains(voices, m.base):
			return false
		case m.detail == "接続助詞" || m.kind == "補助記号":
			return true
		case m.kind == "助動詞" || m.kind == "動詞":
			continue
		default:
			return false
		}
	}
	return true
}

// clausesWithoutObject は、文の節のうち、目的語を取る動詞で終わり、目的語を持たないものの動詞を返す
func clausesWithoutObject(sentence []morpheme, transitive map[string]bool) []string {
	var found []string
	from := 0
	for _, v := range verbsOf(sentence) {
		if !transitive[v.base] {
			continue
		}
		hasObject := slices.ContainsFunc(sentence[from:v.at], isObjectMark)
		if !hasObject && endsClause(sentence, v) {
			found = append(found, v.base)
		}
		from = v.end
	}
	return found
}
