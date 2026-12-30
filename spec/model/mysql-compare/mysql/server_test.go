package mysql

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestConfText(t *testing.T) {
	t.Run("既定の設定に重ねて書き、値が空なら名前だけを、- なら何も書かない", func(t *testing.T) {
		// WHEN
		lines := strings.Split(confText(Conf{"innodb_buffer_pool_load_at_startup": "-", "mysqlx": "1", "innodb_io_capacity": "100"}), "\n")

		// THEN
		if lines[0] != "[mysqld]" {
			t.Errorf("first line = %q, want [mysqld]", lines[0])
		}
		for _, want := range []string{"skip-log-bin", "mysqlx=1", "innodb_io_capacity=100"} {
			if !slices.Contains(lines, want) {
				t.Errorf("confText = %q, want a line %q", lines, want)
			}
		}
		if slices.ContainsFunc(lines, func(line string) bool { return strings.HasPrefix(line, "innodb_buffer_pool_load_at_startup") }) {
			t.Errorf("confText = %q, want no innodb_buffer_pool_load_at_startup", lines)
		}
	})
}

func TestConf_With(t *testing.T) {
	t.Run("重ねた設定を返し、元の設定は変えない", func(t *testing.T) {
		// GIVEN
		base := Conf{"a": "1", "b": "2"}

		// WHEN
		got := base.With(Conf{"b": "3"})

		// THEN
		if want := (Conf{"a": "1", "b": "3"}); !reflect.DeepEqual(got, want) {
			t.Errorf("With = %v, want %v", got, want)
		}
		if base["b"] != "2" {
			t.Errorf("base = %v, want b to stay 2", base)
		}
	})
}
