package main

import (
	"maps"
	"reflect"
	"slices"
	"testing"
)

// splitter は、文を語に分ける関数を作る
func splitter(t *testing.T) func(string) []morpheme {
	t.Helper()
	split, err := newSplitter()
	if err != nil {
		t.Fatalf("newSplitter: %v", err)
	}
	return split
}

func TestNewSplitter(t *testing.T) {
	t.Run("活用した語をもとの形に戻し、空白を語にしない", func(t *testing.T) {
		// WHEN
		got := splitter(t)("redo を書か")

		// THEN
		var bases []string
		for _, m := range got {
			bases = append(bases, m.base)
		}
		if want := []string{"redo", "を", "書く"}; !reflect.DeepEqual(bases, want) {
			t.Errorf("bases = %v, want %v", bases, want)
		}
	})
}

func TestWordsOf(t *testing.T) {
	t.Run("漢字とひらがなで書く語も 1 語にし、最初に使う文と一緒に返す", func(t *testing.T) {
		// GIVEN
		places := []place{{At: "a", Texts: []string{"当てはまる決まり", "決まりを読む"}}}

		// WHEN
		got := wordsOf(splitter(t), places)

		// THEN
		if want := "a: 当てはまる決まり"; got["決まり"] != want {
			t.Errorf("決まり = %q, want %q", got["決まり"], want)
		}
		if want := []string{"当てはまる", "決まり", "読む"}; !reflect.DeepEqual(slices.Sorted(maps.Keys(got)), want) {
			t.Errorf("words = %v, want %v", slices.Sorted(maps.Keys(got)), want)
		}
	})
}
