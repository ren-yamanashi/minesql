package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
)

// sheet は、モデルをレビューするときに読む紙を返す
// 項目ごとに、出どころの行の仕様書の文と、モデルの項目の中身を並べ、その後に出どころを持たない項目と、入れない行を並べる
func sheet(text string, m model) (string, error) {
	lines := strings.Split(text, "\n")
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n", m.file)
	for _, c := range inSpecOrder(m.sources) {
		fmt.Fprintf(&b, "\n## %s (%s)\n\n", c.item, strings.Join(c.sections, ", "))
		writeSpecLines(&b, lines, c.lines)
		body, err := marshalItem(m.items[c.item])
		if err != nil {
			return "", fmt.Errorf("write %s: %w", c.item, err)
		}
		fmt.Fprintf(&b, "\n%s", body)
	}
	for _, item := range m.unsourced {
		body, err := marshalItem(m.items[item])
		if err != nil {
			return "", fmt.Errorf("write %s: %w", item, err)
		}
		fmt.Fprintf(&b, "\n## %s (cites no line)\n\n%s", item, body)
	}
	for _, ex := range m.excluded {
		fmt.Fprintf(&b, "\n## excluded.%s\n\n", ex.id)
		if ex.partial {
			fmt.Fprintf(&b, "part: %s\n", ex.part)
		}
		fmt.Fprintf(&b, "reason: %s\n\n", ex.reason)
		writeSpecLines(&b, lines, ex.lines)
	}
	return b.String(), nil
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
