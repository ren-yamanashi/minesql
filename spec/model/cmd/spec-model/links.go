package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// link は、項目がほかの項目を名指しする 1 つの欄
type link struct {
	to   string
	part string
}

// checkLinks は、モデルの名指しのうち、指す先がモデルに無いものを返す
func checkLinks(root map[string]any) []string {
	var problems []string
	for kind, value := range root {
		entries, _ := value.(map[string]any)
		for id, entry := range entries {
			for _, l := range collectLinks(entry) {
				if p := resolveLink(root, l); p != "" {
					problems = append(problems, joinItem(kind, id)+" "+p)
				}
			}
		}
	}
	sort.Strings(problems)
	return problems
}

// checkRefinements は、細目の名指し (refines) をたどると自分に戻る項目を返す
func checkRefinements(root map[string]any) []string {
	refined := map[string][]string{}
	for kind, value := range root {
		entries, _ := value.(map[string]any)
		for id, entry := range entries {
			refined[joinItem(kind, id)] = refinedItems(entry)
		}
	}
	var problems []string
	for item := range refined {
		if reaches(refined, item, item, map[string]bool{}) {
			problems = append(problems, item+" refines itself, directly or through other items")
		}
	}
	sort.Strings(problems)
	return problems
}

// refinedItems は、項目が全体として細目になっている先の項目を返す。from のある名指しは、項目の一部だけが細目であることを表すので含めない
func refinedItems(entry any) []string {
	fields, _ := entry.(map[string]any)
	links, _ := fields["links"].([]any)
	var items []string
	for _, l := range links {
		link, _ := l.(map[string]any)
		to, _ := link["to"].(string)
		if _, partial := link["from"]; !partial && link["as"] == "refines" {
			items = append(items, to)
		}
	}
	return items
}

// reaches は、item から refined をたどって goal に着くかを返す
func reaches(refined map[string][]string, item, goal string, seen map[string]bool) bool {
	for _, next := range refined[item] {
		if next == goal {
			return true
		}
		if seen[next] {
			continue
		}
		seen[next] = true
		if reaches(refined, next, goal, seen) {
			return true
		}
	}
	return false
}

// collectLinks は、value の下にある名指しを集める
func collectLinks(value any) []link {
	switch v := value.(type) {
	case []any:
		var found []link
		for _, element := range v {
			found = append(found, collectLinks(element)...)
		}
		return found
	case map[string]any:
		var found []link
		for key, child := range v {
			if key != "links" {
				found = append(found, collectLinks(child)...)
				continue
			}
			entries, _ := child.([]any)
			for _, entry := range entries {
				fields, _ := entry.(map[string]any)
				to, _ := fields["to"].(string)
				part, _ := fields["part"].(string)
				found = append(found, link{to: to, part: part})
			}
		}
		return found
	}
	return nil
}

// resolveLink は、名指しの指す先がモデルに無いときに、無いものを述べる文を返す
func resolveLink(root map[string]any, l link) string {
	kind, id, _ := strings.Cut(l.to, ".")
	entries, _ := root[kind].(map[string]any)
	target, ok := entries[id].(map[string]any)
	if !ok {
		return fmt.Sprintf("names %s, which is not an item of the model", l.to)
	}
	if l.part == "" || resolvePart(target, l.part) {
		return ""
	}
	return fmt.Sprintf("names %s of %s, which the item does not have", l.part, l.to)
}

// resolvePart は、項目の中に part の指す部分があるかを返す
// part は、欄の名前か、欄の名前と欄の中の部分を "." で繋いだもの
func resolvePart(target map[string]any, part string) bool {
	collection, key, keyed := strings.Cut(part, ".")
	if !keyed {
		_, ok := target[collection]
		return ok
	}
	return hasPart(target[collection], key)
}

// hasPart は、項目の中の部分の集まりに、key の指す部分があるかを返す
// 並びの中の部分は、name、" / " で繋いだ key、1 から数えた順番のどれかで指す
func hasPart(collection any, key string) bool {
	switch v := collection.(type) {
	case map[string]any:
		_, ok := v[key]
		return ok
	case []any:
		for _, entry := range v {
			fields, _ := entry.(map[string]any)
			if name, _ := fields["name"].(string); name != "" && name == key {
				return true
			}
			if cells, ok := fields["key"].([]any); ok && joinCells(cells) == key {
				return true
			}
		}
		position, err := strconv.Atoi(key)
		return err == nil && position >= 1 && position <= len(v)
	}
	return false
}

func joinCells(cells []any) string {
	texts := make([]string, 0, len(cells))
	for _, cell := range cells {
		text, _ := cell.(string)
		texts = append(texts, text)
	}
	return strings.Join(texts, " / ")
}
