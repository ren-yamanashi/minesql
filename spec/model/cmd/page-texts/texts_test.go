package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// repository は、文の一覧と記録を置いた git のリポジトリを作る
func repository(t *testing.T, texts string) (root string, write func(file, text string), commit func()) {
	t.Helper()
	root = t.TempDir()
	write = func(file, text string) {
		t.Helper()
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(root, file)), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(root, file), []byte(text), 0o600))
	}
	run := func(args ...string) {
		t.Helper()
		_, err := git(root, args...)
		require.NoError(t, err)
	}
	commit = func() {
		t.Helper()
		run("add", ".")
		run("-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", "commit", "-qm", "c")
	}
	run("init", "-q")
	write(listFile, texts)
	return root, write, commit
}

func TestReadPlaces(t *testing.T) {
	t.Run("場所の名前の順に読む", func(t *testing.T) {
		// WHEN
		got, err := readPlaces([]byte(`{"b": {"texts": ["い"]}, "a": {"module": "m", "texts": ["あ"]}}`))

		// THEN
		want := []place{{At: "a", Module: "m", Texts: []string{"あ"}}, {At: "b", Texts: []string{"い"}}}
		assert.NoError(t, err)
		assert.Equal(t, want, got)
	})
}

func TestReviewedPlaces(t *testing.T) {
	t.Run("記録を作ったコミットでの文を返し、その後の文を返さない", func(t *testing.T) {
		// GIVEN
		root, write, commit := repository(t, `{"a": {"texts": ["前"]}}`)
		write(recordFile, "{}")
		commit()
		write(listFile, `{"a": {"texts": ["後"]}}`)
		commit()

		// WHEN
		got, err := reviewedPlaces(root)

		// THEN
		want := []place{{At: "a", Texts: []string{"前"}}}
		assert.NoError(t, err)
		assert.Equal(t, want, got)
	})

	t.Run("記録が無ければ、何も返さない", func(t *testing.T) {
		// GIVEN
		root, _, commit := repository(t, `{"a": {"texts": ["前"]}}`)
		commit()

		// WHEN
		got, err := reviewedPlaces(root)

		// THEN
		assert.NoError(t, err)
		assert.Empty(t, got)
	})
}

func TestChangedPlaces(t *testing.T) {
	t.Run("同じ場所に前からある文だけを、変わっていない文にする", func(t *testing.T) {
		// GIVEN
		before := []place{{At: "a", Texts: []string{"あ", "い"}}}
		now := []place{{At: "a", Texts: []string{"い", "う"}}, {At: "b", Texts: []string{"あ"}}}

		// WHEN
		changed, kept := changedPlaces(before, now)

		// THEN
		wantChanged := []place{{At: "a", Texts: []string{"う"}}, {At: "b", Texts: []string{"あ"}}}
		wantKept := []place{{At: "a", Texts: []string{"い"}}}
		assert.Equal(t, wantChanged, changed)
		assert.Equal(t, wantKept, kept)
	})
}
