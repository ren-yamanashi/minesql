package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
)

// sheet は、モデルをレビューするときに読む紙を返す
// 項目ごとに、出どころの行の仕様書の文と、モデルの項目の中身を並べ、その後に出どころを持たない項目と、入れない行を並べる
// sections を渡すと、指す行のうち最も上の行が sections の節にある項目と、sections の節にある入れない行だけを書き、出どころを持たない項目は書かない
// 書いた項目が名指す項目のうち紙に無いものは、値が文字列か文字列の並びの欄だけにして最後に並べる
// sections に仕様書に無い節があるときはエラーを返す
func sheet(text string, m model, sections []string) (string, error) {
	inSheet, err := sectionFilter(text, sections)
	if err != nil {
		return "", err
	}
	lines := strings.Split(text, "\n")
	written := map[string]bool{}
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n", m.file)
	for _, c := range inSpecOrder(m.sources) {
		if !inSheet(firstLine(c.lines)) {
			continue
		}
		written[c.item] = true
		fmt.Fprintf(&b, "\n## %s (%s)\n\n", c.item, strings.Join(c.sections, ", "))
		writeSpecLines(&b, lines, c.lines)
		body, err := marshalItem(m.items[c.item])
		if err != nil {
			return "", fmt.Errorf("write %s: %w", c.item, err)
		}
		fmt.Fprintf(&b, "\n%s", body)
	}
	if len(sections) == 0 {
		for _, item := range m.unsourced {
			written[item] = true
			body, err := marshalItem(m.items[item])
			if err != nil {
				return "", fmt.Errorf("write %s: %w", item, err)
			}
			fmt.Fprintf(&b, "\n## %s (cites no line)\n\n%s", item, body)
		}
	}
	for _, ex := range m.excluded {
		exLines := linesIn(ex.lines, inSheet)
		if len(exLines) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\n## excluded.%s\n\n", ex.id)
		if ex.partial {
			fmt.Fprintf(&b, "part: %s\n", ex.part)
		}
		fmt.Fprintf(&b, "reason: %s\n\n", ex.reason)
		writeSpecLines(&b, lines, exLines)
	}
	if err := writeNamedOutside(&b, m.items, written); err != nil {
		return "", err
	}
	return b.String(), nil
}

// sectionFilter は、行番号を受け取り、その行が sections のどれかの節にあるかを返す関数を返す
// sections が空なら、どの行も紙に入れる
func sectionFilter(text string, sections []string) (func(int) bool, error) {
	if len(sections) == 0 {
		return func(int) bool { return true }, nil
	}
	s := parseSpec(text)
	known := map[string]bool{}
	for _, section := range s.section {
		known[section] = true
	}
	for _, section := range sections {
		if !known[section] {
			return nil, fmt.Errorf("the specification has no section %q", section)
		}
	}
	return func(line int) bool { return slices.Contains(sections, s.section[line]) }, nil
}

func linesIn(numbers []int, inSheet func(int) bool) []int {
	var kept []int
	for _, number := range numbers {
		if inSheet(number) {
			kept = append(kept, number)
		}
	}
	return kept
}

// writeNamedOutside は、紙に書いた項目が名指す項目のうち、紙に無いものを、値が文字列か文字列の並びの欄だけにして並べる
func writeNamedOutside(b *strings.Builder, items map[string]map[string]any, written map[string]bool) error {
	outside := map[string]bool{}
	for item := range written {
		for _, l := range collectLinks(items[item]) {
			if !written[l.to] {
				outside[l.to] = true
			}
		}
	}
	if len(outside) == 0 {
		return nil
	}
	fmt.Fprint(b, "\n## named items not in this sheet\n\n")
	encoder := json.NewEncoder(b)
	encoder.SetEscapeHTML(false)
	for _, item := range slices.Sorted(maps.Keys(outside)) {
		fmt.Fprintf(b, "- %s: ", item)
		if err := encoder.Encode(textFields(items[item])); err != nil {
			return fmt.Errorf("write %s: %w", item, err)
		}
	}
	return nil
}

// textFields は、項目の欄のうち、値が文字列か文字列の並びのものを返す
func textFields(item map[string]any) map[string]any {
	kept := map[string]any{}
	for key, value := range item {
		if isText(value) {
			kept[key] = value
		}
	}
	return kept
}

func isText(value any) bool {
	switch v := value.(type) {
	case string:
		return true
	case []any:
		for _, element := range v {
			if _, ok := element.(string); !ok {
				return false
			}
		}
		return len(v) > 0
	}
	return false
}

// citation は、1 つの項目が出どころにする節と行
type citation struct {
	item     string
	sections []string
	lines    []int
}

// inSpecOrder は、出どころを項目ごとにまとめ、指す行のうち最も上の行の順に並べて返す
func inSpecOrder(sources []source) []citation {
	var ordered []citation
	index := map[string]int{}
	for _, src := range sources {
		i, ok := index[src.item]
		if !ok {
			i = len(ordered)
			index[src.item] = i
			ordered = append(ordered, citation{item: src.item})
		}
		ordered[i].sections = append(ordered[i].sections, src.section)
		ordered[i].lines = append(ordered[i].lines, src.lines...)
	}
	for _, c := range ordered {
		sort.Ints(c.lines)
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		return firstLine(ordered[i].lines) < firstLine(ordered[j].lines)
	})
	return ordered
}

func firstLine(lines []int) int {
	first := math.MaxInt
	for _, line := range lines {
		first = min(first, line)
	}
	return first
}

func writeSpecLines(b *strings.Builder, lines []string, numbers []int) {
	for _, number := range numbers {
		if number < 1 || number > len(lines) {
			continue
		}
		fmt.Fprintf(b, "%d: %s\n", number, lines[number-1])
	}
}

// marshalItem は、項目の中身を JSON で返す。出どころは、行の文として紙に書いてあるので除く
func marshalItem(item map[string]any) (string, error) {
	body := map[string]any{}
	for key, value := range item {
		if key != "source" {
			body[key] = value
		}
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(body); err != nil {
		return "", err
	}
	return out.String(), nil
}
