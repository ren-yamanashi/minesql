// Package report は、モデルの項目が述べることと MySQL の動きを比べた結果を集める
package report

import (
	"fmt"
	"io"
	"slices"
	"strings"
)

// Result は、1 つの比較の結果
type Result struct {
	// Items は、比べた項目の ID。項目の一部だけを比べたときは、ID の後ろに # と部分の名前を付ける (e.g. rules.lru-scan-action#rows.クリーンなブロック)
	Items    []string
	Expected string
	Observed string
	Matched  bool
}

// Report は、比べた結果の集まり
type Report struct {
	Results []Result
	// Retried は、動かし直した比較の 1 回目の観測を、空白でつないだ項目の ID から引く
	Retried map[string]string
	out     io.Writer
}

// New は、比べるたびに結果を out に書く Report を返す
func New(out io.Writer) *Report {
	return &Report{Retried: map[string]string{}, out: out}
}

// Add は、項目の述べることから決まる値 expected と、operation を行って MySQL で観測した値 observed を比べた結果を足す
func (r *Report) Add(items []string, operation, expected, observed string, matched bool) {
	r.Results = append(r.Results, Result{Items: items, Expected: expected, Observed: observed, Matched: matched})
	mark := "不一致"
	if matched {
		mark = "一致"
	}
	_, _ = fmt.Fprintf(r.out, "[%s] %s\n    操作: %s\n    決まる値: %s\n    観測: %s\n", mark, strings.Join(items, " "), operation, expected, observed)
}

// Twice は、compare の結果に不一致があれば 1 回だけ動かし直し、2 回目の結果を採る
func (r *Report) Twice(compare func()) {
	start := len(r.Results)
	compare()
	missed := false
	for _, result := range r.Results[start:] {
		if !result.Matched {
			missed = true
			r.Retried[strings.Join(result.Items, " ")] = result.Observed
		}
	}
	if !missed {
		return
	}
	_, _ = fmt.Fprintln(r.out, "-- 不一致があったので動かし直す")
	r.Results = r.Results[:start]
	compare()
}

// Mismatches は、一致しなかった結果を返す
func (r *Report) Mismatches() []Result {
	var missed []Result
	for _, result := range r.Results {
		if !result.Matched {
			missed = append(missed, result)
		}
	}
	return missed
}

// Compared は、比べた項目の ID を、部分の名前を除いて返す
func (r *Report) Compared() []string {
	var ids []string
	for _, result := range r.Results {
		for _, item := range result.Items {
			id, _, _ := strings.Cut(item, "#")
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}
