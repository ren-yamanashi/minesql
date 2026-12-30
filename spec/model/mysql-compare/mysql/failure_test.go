package mysql

import "testing"

func TestTry(t *testing.T) {
	t.Run("Fail で止まると、その内容を error で返す", func(t *testing.T) {
		// WHEN
		err := Try(func() { Fail("page %d", 3) })

		// THEN
		if err == nil || err.Error() != "page 3" {
			t.Errorf("Try = %v, want page 3", err)
		}
	})

	t.Run("最後まで進めば nil を返す", func(t *testing.T) {
		// WHEN
		err := Try(func() {})

		// THEN
		if err != nil {
			t.Errorf("Try = %v, want nil", err)
		}
	})

	t.Run("Fail ではない panic は、そのまま伝える", func(t *testing.T) {
		// GIVEN
		defer func() {
			// THEN
			if got := recover(); got != "bug" {
				t.Errorf("recover = %v, want bug", got)
			}
		}()

		// WHEN
		_ = Try(func() { panic("bug") })
	})
}
