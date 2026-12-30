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
	"regexp"
	"slices"
	"strings"
)

// リポジトリの直下からのパス
const (
	listsDir   = "spec/visualize/texts"
	recordsDir = "spec/model/reviewed"
)

// place は、モデルの 1 つの項目か、ページのコードの 1 つのファイルが持つ文
type place struct {
	At     string   `json:"-"`
	Module string   `json:"module"` // どのモジュールの文でもないときは空
	Texts  []string `json:"texts"`
}

// readPlaces は、文の一覧の file の中身を、場所の名前の順に読む
func readPlaces(file string, data []byte) ([]place, error) {
	var listed map[string]place
	if err := json.Unmarshal(data, &listed); err != nil {
		return nil, fmt.Errorf("parse %s: %w", file, err)
	}
	places := make([]place, 0, len(listed))
	for at, p := range listed {
		p.At = at
		places = append(places, p)
	}
	slices.SortFunc(places, func(a, b place) int { return strings.Compare(a.At, b.At) })
	return places, nil
}

// listFiles は、文の一覧のファイルを、リポジトリの直下からのパスで返す
func listFiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(filepath.Join(root, listsDir), func(at string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || filepath.Ext(at) != ".json" {
			return err
		}
		file, err := filepath.Rel(root, at)
		files = append(files, filepath.ToSlash(file))
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("find texts: %w", err)
	}
	return files, nil
}

// readLists は、すべての一覧の文を返す
func readLists(root string) ([]place, error) {
	return collectPlaces(root, func(file string) ([]place, error) {
		data, err := os.ReadFile(filepath.Join(root, file)) //nolint:gosec // リポジトリの中の決まったディレクトリの下のパス
		if err != nil {
			return nil, fmt.Errorf("read texts: %w", err)
		}
		return readPlaces(file, data)
	})
}

// reviewedPlaces は、一覧ごとに、その一覧の最後のレビューを記録したコミットでの文を返す。記録が無い一覧の文は返さない
func reviewedPlaces(root string) ([]place, error) {
	return collectPlaces(root, func(file string) ([]place, error) {
		record := recordOf(file)
		if _, err := os.Stat(filepath.Join(root, record)); errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		commit, err := git(root, "log", "-1", "--format=%H", "--", record)
		if err != nil || commit == "" {
			return nil, err
		}
		data, err := git(root, "show", commit+":"+file)
		if err != nil {
			return nil, err
		}
		return readPlaces(file, []byte(data))
	})
}

func collectPlaces(root string, read func(file string) ([]place, error)) ([]place, error) {
	files, err := listFiles(root)
	if err != nil {
		return nil, err
	}
	var places []place
	for _, file := range files {
		found, err := read(file)
		if err != nil {
			return nil, err
		}
		places = append(places, found...)
	}
	return places, nil
}

var notKeyCharacter = regexp.MustCompile(`[^a-z0-9]+`)

// recordOf は、一覧の file のレビューの記録のパスを返す。名前は、spec-model が記録に付けるキーと同じ
func recordOf(file string) string {
	name := strings.TrimSuffix(strings.TrimPrefix(file, listsDir+"/"), ".json")
	return path.Join(recordsDir, "text-review-"+notKeyCharacter.ReplaceAllString(strings.ToLower(name), "-")+".json")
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
