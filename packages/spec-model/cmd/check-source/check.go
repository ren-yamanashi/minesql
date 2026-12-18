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
}

// model は、1 つのモジュールのモデルのうち、仕様書と突き合わせる部分
type model struct {
	file     string
	sources  []source
	excluded []excluded
}

// readModel は、cue export が書き出した JSON からモデルを読む
func readModel(data []byte) (model, error) {
	var root map[string]any
	if err := json.Unmarshal(data, &root); err != nil {
		return model{}, fmt.Errorf("parse model: %w", err)
	}
	m := model{}
	if module, ok := root["module"].(map[string]any); ok {
		m.file, _ = module["file"].(string)
	}
	if m.file == "" {
		return model{}, fmt.Errorf("module.file is missing")
	}
	entries, _ := root["excluded"].(map[string]any)
	for id, entry := range entries {
		fields, _ := entry.(map[string]any)
		_, partial := fields["part"]
		m.excluded = append(m.excluded, excluded{id: id, lines: toLines(fields["lines"]), partial: partial})
	}
	delete(root, "excluded")
	m.sources = collectSources("", root)
	sort.Slice(m.sources, func(i, j int) bool { return m.sources[i].item < m.sources[j].item })
	sort.Slice(m.excluded, func(i, j int) bool { return m.excluded[i].id < m.excluded[j].id })
	return m, nil
}

func collectSources(item string, value any) []source {
	switch v := value.(type) {
	case []any:
		var found []source
		for i, element := range v {
			found = append(found, collectSources(fmt.Sprintf("%s[%d]", item, i), element)...)
		}
		return found
	case map[string]any:
		var found []source
		for key, child := range v {
			fields, isStruct := child.(map[string]any)
			if key == "source" && isStruct {
				section, _ := fields["section"].(string)
				found = append(found, source{item: item, section: section, lines: toLines(fields["lines"])})
				continue
			}
			found = append(found, collectSources(joinItem(item, key), child)...)
		}
		return found
	}
	return nil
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
