package mysql

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWith(t *testing.T) {
	t.Run("重ねた設定を返し、元の設定は変えない", func(t *testing.T) {
		// GIVEN
		base := Conf{"a": "1", "b": "2"}

		// WHEN
		got := base.With(Conf{"b": "3"})

		// THEN
		assert.Equal(t, Conf{"a": "1", "b": "3"}, got)
		assert.Equal(t, Conf{"a": "1", "b": "2"}, base)
	})
}

func TestConfText(t *testing.T) {
	t.Run("既定の設定に重ねて書き、値が空なら名前だけを、- なら何も書かない", func(t *testing.T) {
		// WHEN
		got := confText(Conf{"innodb_buffer_pool_load_at_startup": "-", "mysqlx": "1", "innodb_io_capacity": "100"})

		// THEN
		lines := strings.Split(got, "\n")
		assert.Equal(t, "[mysqld]", lines[0])
		assert.Subset(t, lines, []string{"skip-log-bin", "mysqlx=1", "innodb_io_capacity=100"})
		assert.NotContains(t, got, "innodb_buffer_pool_load_at_startup")
	})
}
