package main

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

// writeNewWords は、ref と分かれた時点の文に無い語のうち、今の一覧の文が使う語と、ref が使う語を、使う文と一緒に書く
// どちらかに新しい語が無ければ、見比べる語が無いことを書く
func writeNewWords(root, ref string, out io.Writer) error {
	now, err := readLists(root)
	if err != nil {
		return err
	}
	base, err := git(root, "merge-base", "HEAD", ref)
	if err != nil {
		return err
	}
	before, err := placesAt(root, base)
	if err != nil {
		return err
	}
	theirs, err := placesAt(root, ref)
	if err != nil {
		return err
	}
	split, err := newSplitter()
	if err != nil {
		return err
	}
	old := wordsOf(split, before)
	here, there := newWords(split, old, before, now), newWords(split, old, before, theirs)
	if len(here) == 0 || len(there) == 0 {
		return writeLines(out, []string{fmt.Sprintf("nothing to compare: this branch has %d new words, and %s has %d", len(here), ref, len(there))})
	}
	lines := append([]string{"# new words of this branch"}, usedWords(here)...)
	lines = append(lines, "# new words of "+ref)
	return writeLines(out, append(lines, usedWords(there)...))
}

// placesAt は、commit でのすべての一覧の文を返す。一覧が無い commit は、どの語も新しい語に見えるので誤りにする
func placesAt(root, commit string) ([]place, error) {
	files, err := git(root, "ls-tree", "-r", "--name-only", commit, "--", listsDir)
	if err != nil {
		return nil, err
	}
	if files == "" {
		return nil, fmt.Errorf("%s has no list in %s", commit, listsDir)
	}
	var places []place
	for _, file := range strings.Fields(files) {
		data, err := git(root, "show", commit+":"+file)
		if err != nil {
			return nil, err
		}
		found, err := readPlaces(file, []byte(data))
		if err != nil {
			return nil, err
		}
		places = append(places, found...)
	}
	return places, nil
}

// newWords は、before から変わった now の文が使う語のうち、old に無いものを返す
func newWords(split func(string) []morpheme, old map[string]string, before, now []place) map[string]string {
	changed, _ := changedPlaces(before, now)
	words := wordsOf(split, changed)
	maps.DeleteFunc(words, func(word, _ string) bool {
		_, ok := old[word]
		return ok
	})
	return words
}

// usedWords は、語の順に、語とその語を使う文の行を返す
func usedWords(words map[string]string) []string {
	lines := make([]string, 0, len(words))
	for _, word := range slices.Sorted(maps.Keys(words)) {
		lines = append(lines, word+"\t"+words[word])
	}
	return lines
}
