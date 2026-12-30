package buffer

import (
	"cmp"
	"maps"
	"slices"
)

type set[T comparable] map[T]bool

// setOf は、values を key で変えたものの集合を返す
func setOf[V any, T comparable](values []V, key func(V) T) set[T] {
	s := set[T]{}
	for _, v := range values {
		s[key(v)] = true
	}
	return s
}

func same[T any](v T) T { return v }

// sorted は、s の要素を小さい順に返す
func sorted[T cmp.Ordered](s set[T]) []T { return slices.Sorted(maps.Keys(s)) }

// common は、s と other の両方にあるものの集合を返す
func (s set[T]) common(other set[T]) set[T] {
	both := set[T]{}
	for v := range s {
		if other[v] {
			both[v] = true
		}
	}
	return both
}

// without は、s にあって other に無いものの集合を返す
func (s set[T]) without(other set[T]) set[T] {
	rest := set[T]{}
	for v := range s {
		if !other[v] {
			rest[v] = true
		}
	}
	return rest
}
