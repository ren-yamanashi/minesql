package main

import (
	"fmt"
	"sort"
)

// pointerFields は、項目の中の文を指す欄と、その欄で文を指す名前。文に添える欄は part で、名指しは from で、自分の項目の文を指す
var pointerFields = map[string]string{
	"quantities": "part",
	"reasons":    "part",
	"latches":    "part",
	"examples":   "part",
	"links":      "from",
}

// checkParts は、文に添える欄の part のうち、欄を持つ項目か手順に指す先が無いものを返す
func checkParts(root map[string]any) []string {
	var problems []string
	for kind, value := range root {
		entries, _ := value.(map[string]any)
		for id, entry := range entries {
			for _, missing := range missingParts(entry) {
				problems = append(problems, joinItem(kind, id)+" "+missing)
			}
		}
	}
	sort.Strings(problems)
	return problems
}

// missingParts は、value の下にある文に添える欄の part のうち、指す先が無いものを述べる文を返す
func missingParts(value any) []string {
	switch v := value.(type) {
	case []any:
		var missing []string
		for _, element := range v {
			missing = append(missing, missingParts(element)...)
		}
		return missing
	case map[string]any:
		var missing []string
		for key, child := range v {
			missing = append(missing, missingParts(child)...)
			field, ok := pointerFields[key]
			if !ok {
				continue
			}
			entries, _ := child.([]any)
			for _, entry := range entries {
				fields, _ := entry.(map[string]any)
				part, _ := fields[field].(string)
				if part != "" && !resolvePart(v, part) {
					missing = append(missing, fmt.Sprintf("puts %s on %s, which the item does not have", key, part))
				}
			}
		}
		return missing
	}
	return nil
}
