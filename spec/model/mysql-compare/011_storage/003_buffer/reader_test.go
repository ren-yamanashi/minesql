package buffer

import (
	"reflect"
	"slices"
	"testing"
)

func TestStraightUnits(t *testing.T) {
	t.Run("前後の単位まで、次のページ番号が 1 ずつ増える単位の先頭だけを返す", func(t *testing.T) {
		// GIVEN
		x := reader{leaves: map[int]leaf{}}
		for no := 4; no < 24; no++ {
			x.leaves[no] = leaf{page: no, next: no + 1}
		}
		x.leaves[21] = leaf{page: 21, next: 40}

		// WHEN
		got := x.straightUnits(4)

		// THEN
		if want := []int{8, 12}; !reflect.DeepEqual(got, want) {
			t.Errorf("straightUnits = %v, want %v", got, want)
		}
	})
}

func TestSkipping(t *testing.T) {
	t.Run("単位の昇順から、連続しない n ページを抜く", func(t *testing.T) {
		// WHEN
		got := skipping(64, 2)

		// THEN
		want := slices.Concat(span(64, 68), span(69, 73), span(74, 128))
		if !reflect.DeepEqual(got, want) {
			t.Errorf("skipping = %v, want %v", got, want)
		}
	})
}

func TestSwapping(t *testing.T) {
	t.Run("隣り合う 2 ページの順序を n 組だけ逆にする", func(t *testing.T) {
		// WHEN
		got := swapping(64, 2)

		// THEN
		want := slices.Concat(span(64, 68), []int{69, 68}, span(70, 73), []int{74, 73}, span(75, 128))
		if !reflect.DeepEqual(got, want) {
			t.Errorf("swapping = %v, want %v", got, want)
		}
	})
}
