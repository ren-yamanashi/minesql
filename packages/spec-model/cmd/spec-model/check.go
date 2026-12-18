package main

import (
	"encoding/json"
	"fmt"
	"sort"
)

// source は、モデルの 1 つの項目が持つ出どころ
type source struct {
	// item は、モデルの中での項目の位置 (e.g. rules.slot-split)
	item    string
	section string
	lines   []int
}

// excluded は、モデルに入れない行の 1 つのまとまり
type excluded struct {
	id    string
	lines []int
	// partial は、行の一部だけを入れないことを表す
	partial bool
	// part は、行のうち入れない部分 (行ごと入れないときは空)
	part   string
	reason string
}

// model は、1 つのモジュールのモデルのうち、仕様書と突き合わせる部分
type model struct {
	file     string
	sources  []source
	excluded []excluded
	// items は、出どころを持つ項目の中身を、項目の位置から引く
	items map[string]map[string]any
	// unsourced は、出どころを持たない項目の位置
	unsourced []string
	// root は、入れない行を除いたモデルの全体
	root map[string]any
}

// readModel は、cue export が書き出した JSON からモデルを読む
func readModel(data []byte) (model, error) {
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		return model{}, fmt.Errorf("parse model: %w", err)
	}
	m := model{items: map[string]map[string]any{}}
	if module, ok := root["module"].(map[string]any); ok {
		m.file, _ = module["file"].(string)
	}
	if m.file == "" {
		return model{}, fmt.Errorf("module.file is missing")
	}
	entries, _ := root["excluded"].(map[string]any)
	for id, entry := range entries {
		fields, _ := entry.(map[string]any)
		part, partial := fields["part"].(string)
		reason, _ := fields["reason"].(string)
		m.excluded = append(m.excluded, excluded{id: id, lines: toLines(fields["lines"]), partial: partial, part: part, reason: reason})
	}
	delete(root, "excluded")
	m.root = root
	m.sources = collectSources("", root, m.items)
	m.unsourced = collectUnsourced(root, m.items)
	sort.SliceStable(m.sources, func(i, j int) bool { return m.sources[i].item < m.sources[j].item })
	sort.Slice(m.excluded, func(i, j int) bool { return m.excluded[i].id < m.excluded[j].id })
	return m, nil
}

// collectSources は、value の下にある出どころを集め、出どころを持つ項目の中身を items に入れる
func collectSources(item string, value any, items map[string]map[string]any) []source {
	switch v := value.(type) {
	case []any:
		var found []source
		for i, element := range v {
			found = append(found, collectSources(fmt.Sprintf("%s[%d]", item, i), element, items)...)
		}
		return found
	case map[string]any:
		var found []source
		for key, child := range v {
			if key == "source" {
				found = append(found, toSources(item, child)...)
				items[item] = v
				continue
			}
			found = append(found, collectSources(joinItem(item, key), child, items)...)
		}
		return found
	}
	return nil
}

// toSources は、項目の出どころの欄を読む。欄は、1 つの節の出どころか、節ごとの出どころの並び
func toSources(item string, value any) []source {
	entries, isList := value.([]any)
	if !isList {
		entries = []any{value}
	}
	found := make([]source, 0, len(entries))
	for _, entry := range entries {
		fields, _ := entry.(map[string]any)
		section, _ := fields["section"].(string)
		found = append(found, source{item: item, section: section, lines: toLines(fields["lines"])})
	}
	return found
}

// collectUnsourced は、最上位の種類 (e.g. elements、rules) の下の項目のうち、出どころを持たないものの位置を返し、中身を items に入れる
func collectUnsourced(root map[string]any, items map[string]map[string]any) []string {
	var found []string
	for kind, value := range root {
		if kind == "module" {
			continue
		}
		entries, _ := value.(map[string]any)
		for id, entry := range entries {
			fields, isStruct := entry.(map[string]any)
			if !isStruct {
				continue
			}
			item := joinItem(kind, id)
			if _, ok := items[item]; ok {
				continue
			}
			items[item] = fields
			found = append(found, item)
		}
	}
	sort.Strings(found)
	return found
}

func joinItem(item, key string) string {
	if item == "" {
		return key
	}
	return item + "." + key
}

func toLines(value any) []int {
	values, _ := value.([]any)
	lines := make([]int, 0, len(values))
	for _, v := range values {
		if number, ok := v.(float64); ok {
			lines = append(lines, int(number))
		}
	}
	return lines
}

// check は、仕様書とモデルの出どころが食い違う点を、行番号の順に返す
func check(s spec, m model) []string {
	cited := map[int]bool{}
	var problems []problem
	for _, src := range m.sources {
		for _, line := range src.lines {
			cited[line] = true
			if !s.content[line] {
				problems = append(problems, problem{line, fmt.Sprintf("%s cites a line that is not a list item, a table row or a diagram line", src.item)})
				continue
			}
			if s.section[line] != src.section {
				problems = append(problems, problem{line, fmt.Sprintf("%s says section %q, but the line is under %q", src.item, src.section, s.section[line])})
			}
		}
	}
	wholly := map[int]bool{}
	for _, ex := range m.excluded {
		for _, line := range ex.lines {
			if !s.content[line] {
				problems = append(problems, problem{line, fmt.Sprintf("excluded.%s lists a line that is not a list item, a table row or a diagram line", ex.id)})
				continue
			}
			if ex.partial && !cited[line] {
				problems = append(problems, problem{line, fmt.Sprintf("excluded.%s excludes a part of the line, but no item cites the line", ex.id)})
			}
			if !ex.partial && cited[line] {
				problems = append(problems, problem{line, fmt.Sprintf("excluded.%s excludes the line, but an item cites it", ex.id)})
			}
			if !ex.partial {
				wholly[line] = true
			}
		}
	}
	for line := range s.content {
		if !cited[line] && !wholly[line] {
			problems = append(problems, problem{line, "no item cites the line and excluded does not list it"})
		}
	}
	sort.Slice(problems, func(i, j int) bool {
		if problems[i].line != problems[j].line {
			return problems[i].line < problems[j].line
		}
		return problems[i].text < problems[j].text
	})
	texts := make([]string, 0, len(problems))
	for _, p := range problems {
		texts = append(texts, fmt.Sprintf("%d: %s", p.line, p.text))
	}
	return texts
}

type problem struct {
	line int
	text string
}
