package buffer

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSorted(t *testing.T) {
	t.Run("要素を小さい順に返す", func(t *testing.T) {
		// WHEN
		got := sorted(set[int]{3: true, 1: true, 2: true})

		// THEN
		assert.Equal(t, []int{1, 2, 3}, got)
	})
}

func TestCommon(t *testing.T) {
	t.Run("両方にあるものだけを返す", func(t *testing.T) {
		// GIVEN
		a, b := setOf([]int{1, 2, 3}, same), setOf([]int{2, 3, 4}, same)

		// WHEN
		got := a.common(b)

		// THEN
		assert.Equal(t, set[int]{2: true, 3: true}, got)
	})
}

func TestWithout(t *testing.T) {
	t.Run("相手に無いものだけを返す", func(t *testing.T) {
		// GIVEN
		a, b := setOf([]int{1, 2, 3}, same), setOf([]int{2, 3, 4}, same)

		// WHEN
		got := a.without(b)

		// THEN
		assert.Equal(t, set[int]{1: true}, got)
	})
}
