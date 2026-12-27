package main

import (
	"regexp"
	"strings"
)

var (
	headingPattern   = regexp.MustCompile(`^#+ (.+)$`)
	numberedPattern  = regexp.MustCompile(`^\d+\. `)
	separatorPattern = regexp.MustCompile(`^\|[ :|-]+$`)
)

// spec は仕様書のうち、モデルの出どころと突き合わせる部分
type spec struct {
	// content は、モデルに入っているかを確かめる行 (箇条書き、番号付きの行、表の行、mermaid の図の行) の行番号
	content map[int]bool
	// section は、行番号から、その行の上で最も近い見出しを引く
	section map[int]string
}

// parseSpec は仕様書の Markdown を読み、確かめる行と、行ごとの見出しを返す
func parseSpec(text string) spec {
	s := spec{content: map[int]bool{}, section: map[int]string{}}
	lines := strings.Split(text, "\n")
	heading := ""
	inFence := false
	inMermaid := false
	for i, raw := range lines {
		number := i + 1
		line := strings.TrimSpace(raw)
		if strings.HasPrefix(line, "```") {
			inMermaid = !inFence && line == "```mermaid"
			inFence = !inFence
			continue
		}
		if inFence {
			if inMermaid && isDiagramContent(line) {
				s.content[number] = true
				s.section[number] = heading
			}
			continue
		}
		if m := headingPattern.FindStringSubmatch(line); m != nil {
			heading = m[1]
			continue
		}
		if !isListItem(line) && !isTableRow(lines, i) {
			continue
		}
		s.content[number] = true
		s.section[number] = heading
	}
	return s
}

// isDiagramContent は、mermaid の図の行が節点か矢印を書く行かを返す
func isDiagramContent(line string) bool {
	if line == "" || line == "end" {
		return false
	}
	return !strings.HasPrefix(line, "flowchart") && !strings.HasPrefix(line, "subgraph")
}

func isListItem(line string) bool {
	return strings.HasPrefix(line, "- ") || numberedPattern.MatchString(line)
}

// isTableRow は、lines[i] が表の値の行 (見出しの行と区切りの行を除く) かを返す
func isTableRow(lines []string, i int) bool {
	line := strings.TrimSpace(lines[i])
	if !strings.HasPrefix(line, "|") || separatorPattern.MatchString(line) {
		return false
	}
	if i+1 >= len(lines) {
		return true
	}
	return !separatorPattern.MatchString(strings.TrimSpace(lines[i+1]))
}
