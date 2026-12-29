package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

// リポジトリの直下からのパス
const (
	listFile   = "spec/visualize/texts.json"
	recordFile = "spec/model/reviewed/text-review.json"
)

// place は、モデルの 1 つの項目か、ページのコードの 1 つのファイルが持つ文
type place struct {
	At     string   `json:"-"`
	Module string   `json:"module"` // どのモジュールの文でもないときは空
	Texts  []string `json:"texts"`
}

// readPlaces は、文の一覧を、場所の名前の順に読む
func readPlaces(data []byte) ([]place, error) {
	var listed map[string]place
	if err := json.Unmarshal(data, &listed); err != nil {
		return nil, fmt.Errorf("parse %s: %w", listFile, err)
	}
	places := make([]place, 0, len(listed))
	for at, p := range listed {
		p.At = at
		places = append(places, p)
	}
	slices.SortFunc(places, func(a, b place) int { return strings.Compare(a.At, b.At) })
	return places, nil
}

func readList(root string) ([]place, error) {
	data, err := os.ReadFile(filepath.Join(root, listFile)) //nolint:gosec // リポジトリの中の決まったパス
	if err != nil {
		return nil, fmt.Errorf("read texts: %w", err)
	}
	return readPlaces(data)
}

// reviewedPlaces は、最後のレビューを記録したコミットでの文の一覧を返す。記録が無ければ、空の一覧を返す
func reviewedPlaces(root string) ([]place, error) {
	if _, err := os.Stat(filepath.Join(root, recordFile)); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	commit, err := git(root, "log", "-1", "--format=%H", "--", recordFile)
	if err != nil {
		return nil, err
	}
	if commit == "" {
		return nil, nil
	}
	data, err := git(root, "show", commit+":"+path.Clean(listFile))
	if err != nil {
		return nil, err
	}
	return readPlaces([]byte(data))
}

func git(root string, args ...string) (string, error) {
	out, err := exec.Command("git", append([]string{"-C", root}, args...)...).Output() //nolint:gosec // 引数は決まったパスとコミット
	if err != nil {
		return "", fmt.Errorf("git %s: %w", args[0], err)
	}
	return strings.TrimSpace(string(out)), nil
}

// changedPlaces は、now の文を、before の同じ場所に無い文と、ある文に分ける
func changedPlaces(before, now []place) (changed, kept []place) {
	old := map[string][]string{}
	for _, p := range before {
		old[p.At] = p.Texts
	}
	for _, p := range now {
		added, same := p, p
		added.Texts, same.Texts = nil, nil
		for _, text := range p.Texts {
			if slices.Contains(old[p.At], text) {
				same.Texts = append(same.Texts, text)
			} else {
				added.Texts = append(added.Texts, text)
			}
		}
		if len(added.Texts) > 0 {
			changed = append(changed, added)
		}
		if len(same.Texts) > 0 {
			kept = append(kept, same)
		}
	}
	return changed, kept
}
