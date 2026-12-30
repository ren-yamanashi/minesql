package mysql

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTry(t *testing.T) {
	t.Run("Fail で止まると、その内容を error で返す", func(t *testing.T) {
		// WHEN
		err := Try(func() { Fail("page %d", 3) })

		// THEN
		assert.EqualError(t, err, "page 3")
	})

	t.Run("最後まで進めば nil を返す", func(t *testing.T) {
		// WHEN
		err := Try(func() {})

		// THEN
		assert.NoError(t, err)
	})

	t.Run("Fail ではない panic は、そのまま伝える", func(t *testing.T) {
		// WHEN
		try := func() { _ = Try(func() { panic("bug") }) }

		// THEN
		assert.PanicsWithValue(t, "bug", try)
	})
}
