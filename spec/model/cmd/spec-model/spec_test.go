package main

import (
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestParseSpec(t *testing.T) {
	t.Run("箇条書き、番号付きの行、表の値の行、図の節点と矢印の行を確かめる行にする", func(t *testing.T) {
		// GIVEN
		text := strings.Join([]string{
			"# 題",                    // 1
			"",                       // 2
			"- 箇条書き",                 // 3
			"  - 入れ子の箇条書き",           // 4
			"",                       // 5
			"## 節",                   // 6
			"",                       // 7
			"本文の段落",                  // 8
			"",                       // 9
			"1. 番号付きの行",              // 10
			"",                       // 11
			"| 欄 | 意味 |",             // 12
			"| --- | :--- |",         // 13
			"| a | b |",              // 14
			"",                       // 15
			"```mermaid",             // 16
			"flowchart TD",           // 17
			"    subgraph g [\"枠\"]", // 18
			"        A[\"節点\"]",      // 19
			"    end",                // 20
			"    A --> B",            // 21
			"```",                    // 22
			"",                       // 23
			"```txt",                 // 24
			"- 図ではないコードの行",           // 25
			"```",                    // 26
			"- 図の後の箇条書き",             // 27
		}, "\n")

		// WHEN
		s := parseSpec(text)

		// THEN
		var content []int
		for line := range s.content {
			content = append(content, line)
		}
		sort.Ints(content)
		want := []int{3, 4, 10, 14, 19, 21, 27}
		if !reflect.DeepEqual(content, want) {
			t.Errorf("content = %v, want %v", content, want)
		}
	})

	t.Run("行の上で最も近い見出しを、その行の節にする", func(t *testing.T) {
		// GIVEN
		text := strings.Join([]string{
			"# 題",         // 1
			"- 題の下",       // 2
			"## 節",        // 3
			"- 節の下",       // 4
			"### 小さい節",    // 5
			"```mermaid",  // 6
			"    A --> B", // 7
			"```",         // 8
			"## 次の節",      // 9
			"| a | b |",   // 10
		}, "\n")

		// WHEN
		s := parseSpec(text)

		// THEN
		want := map[int]string{2: "題", 4: "節", 7: "小さい節", 10: "次の節"}
		if !reflect.DeepEqual(s.section, want) {
			t.Errorf("section = %v, want %v", s.section, want)
		}
	})
}
