package buffer

import (
	"maps"
	"slices"
	"testing"
)

func TestSorted(t *testing.T) {
	t.Run("要素を小さい順に返す", func(t *testing.T) {
		// WHEN
		got := sorted(set[int]{3: true, 1: true, 2: true})

		// THEN
		if want := []int{1, 2, 3}; !slices.Equal(got, want) {
			t.Errorf("sorted = %v, want %v", got, want)
		}
	})
}

func TestSet_Common(t *testing.T) {
	t.Run("両方にあるものだけを返す", func(t *testing.T) {
		// GIVEN
		a, b := setOf([]int{1, 2, 3}, same), setOf([]int{2, 3, 4}, same)

		// WHEN
		got := a.common(b)

		// THEN
		if want := setOf([]int{2, 3}, same); !maps.Equal(got, want) {
			t.Errorf("common = %v, want %v", got, want)
		}
	})
}

func TestSet_Without(t *testing.T) {
	t.Run("相手に無いものだけを返す", func(t *testing.T) {
		// GIVEN
		a, b := setOf([]int{1, 2, 3}, same), setOf([]int{2, 3, 4}, same)

		// WHEN
		got := a.without(b)

		// THEN
		if want := setOf([]int{1}, same); !maps.Equal(got, want) {
			t.Errorf("without = %v, want %v", got, want)
		}
	})
}
