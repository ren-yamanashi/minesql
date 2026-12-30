package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestFindCfgs(t *testing.T) {
	t.Run("下のディレクトリの .cfg を、名前の順に返す", func(t *testing.T) {
		// GIVEN
		dir := t.TempDir()
		for _, name := range []string{"b/B.cfg", "a/A-without.cfg", "a/A.tla"} {
			path := filepath.Join(dir, name)
			if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
				t.Fatalf("make directory: %v", err)
			}
			if err := os.WriteFile(path, nil, 0o600); err != nil {
				t.Fatalf("write: %v", err)
			}
		}

		// WHEN
		got, err := findCfgs(dir)

		// THEN
		if want := []string{filepath.Join(dir, "a/A-without.cfg"), filepath.Join(dir, "b/B.cfg")}; err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("findCfgs = %v, %v, want %v", got, err, want)
		}
	})

	t.Run(".cfg が 1 つも無ければ、誤りにする", func(t *testing.T) {
		// WHEN
		_, err := findCfgs(t.TempDir())

		// THEN
		if err == nil {
			t.Error("findCfgs returned no error")
		}
	})
}

func TestIsExpectedJar(t *testing.T) {
	t.Run("ハッシュの違う中身を受け付けない", func(t *testing.T) {
		// WHEN
		got := isExpectedJar([]byte("other"))

		// THEN
		if got {
			t.Error("isExpectedJar = true, want false")
		}
	})
}

func TestExpectedMessage(t *testing.T) {
	for name, tt := range map[string]struct{ cfg, want string }{
		"1 行目が Expect なら、その文を返す":    {"\\* Expect: Invariant A is violated.\nSPECIFICATION Spec\n", "Invariant A is violated."},
		"Expect が無ければ、違反が無いときの文を返す": {"SPECIFICATION Spec\n\\* Expect: x\n", noError},
	} {
		t.Run(name, func(t *testing.T) {
			// WHEN
			got := expectedMessage(tt.cfg)

			// THEN
			if got != tt.want {
				t.Errorf("expectedMessage = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestModuleOf(t *testing.T) {
	t.Run("最初の - より前を返す", func(t *testing.T) {
		// WHEN
		plain, variant := moduleOf("BackwardScan.cfg"), moduleOf("BackwardScan-without-count.cfg")

		// THEN
		if plain != "BackwardScan" || variant != "BackwardScan" {
			t.Errorf("moduleOf = %q, %q, want BackwardScan", plain, variant)
		}
	})
}
