package main

import (
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// splitter は、文を語に分ける関数を作る
func splitter(t *testing.T) func(string) []morpheme {
	t.Helper()
	split, err := newSplitter()
	require.NoError(t, err)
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
		assert.Equal(t, []string{"redo", "を", "書く"}, bases)
	})
}

func TestWordsOf(t *testing.T) {
	t.Run("漢字とひらがなで書く語も 1 語にし、最初に使う文と一緒に返す", func(t *testing.T) {
		// GIVEN
		places := []place{{At: "a", Texts: []string{"当てはまる決まり", "決まりを読む"}}}

		// WHEN
		got := wordsOf(splitter(t), places)

		// THEN
		assert.Equal(t, "a: 当てはまる決まり", got["決まり"])
		assert.Equal(t, []string{"当てはまる", "決まり", "読む"}, slices.Sorted(maps.Keys(got)))
	})
}
