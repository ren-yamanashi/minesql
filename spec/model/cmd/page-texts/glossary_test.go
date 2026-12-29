package main

import (
	"reflect"
	"strings"
	"testing"
)

const glossaryHead = `| 採用する語 | 使わない言い換え | 当てはめるモジュール | 機械が探さない言い換え | 意味 |
| --- | --- | --- | --- | --- |
`

func TestReadGlossary(t *testing.T) {
	t.Run("括弧の注記とバッククォートを外し、括弧の外の「、」で語を分ける", func(t *testing.T) {
		// GIVEN
		text := glossaryHead + "| 受け付ける / 受付 | 実行 (段階、時点)、`prepare` | `001_protocol`、`011_storage/003_buffer` | 実行 | a \\| b |\n"

		// WHEN
		got, err := readGlossary(text)

		// THEN
		want := []term{{
			words:      []string{"受け付ける", "受付"},
			avoided:    []string{"実行", "prepare"},
			modules:    []string{"001_protocol", "011_storage/003_buffer"},
			unsearched: []string{"実行"},
		}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("readGlossary = %+v, %v, want %+v", got, err, want)
		}
	})

	t.Run("要る列が表に無ければ、誤りにする", func(t *testing.T) {
		// WHEN
		_, err := readGlossary("| 採用する語 | 使わない言い換え |\n| --- | --- |\n")

		// THEN
		if err == nil || !strings.Contains(err.Error(), modulesColumn) {
			t.Errorf("readGlossary error = %v, want one that names %s", err, modulesColumn)
		}
	})

	t.Run("セルの数が列の数と違う行は、誤りにする", func(t *testing.T) {
		// WHEN
		_, err := readGlossary(glossaryHead + "| Pin | 固定 |\n")

		// THEN
		if err == nil || !strings.Contains(err.Error(), "Pin") {
			t.Errorf("readGlossary error = %v, want one that names the row", err)
		}
	})
}

func TestCheckGlossary(t *testing.T) {
	t.Run("無いモジュールと、使わない言い換えに無い語の印を返す", func(t *testing.T) {
		// GIVEN
		terms := []term{{words: []string{"Pin"}, avoided: []string{"固定"}, modules: []string{"003_buffer"}, unsearched: []string{"留め"}}}

		// WHEN
		got := checkGlossary(terms, func(string) bool { return false })

		// THEN
		want := []string{
			"the row of Pin names the module 003_buffer, which spec/docs does not have",
			"the row of Pin marks 留め, which is not a word that the row tells not to use",
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("checkGlossary = %v, want %v", got, want)
		}
	})
}

func TestCheckTexts(t *testing.T) {
	in := func(module, text string) []place {
		return []place{{At: "here", Module: module, Texts: []string{text}}}
	}
	lsn := []term{{words: []string{"LSN"}, avoided: []string{"ログシーケンス番号"}}}
	level := []term{{words: []string{"深刻度"}, avoided: []string{"レベル"}, modules: []string{"001_protocol"}}}
	recovery := []term{{words: []string{"クラッシュリカバリ"}, avoided: []string{"リカバリ"}}}

	for _, c := range []struct {
		name   string
		terms  []term
		places []place
		found  int
	}{
		{"使わない言い換えがある文を返す", lsn, in("011_storage", "ログシーケンス番号まで書く"), 1},
		{"当てはめるモジュールの下のモジュールの文も探す", level, in("001_protocol/x", "エラーのレベル"), 1},
		{"当てはめるモジュールの外の文は探さない", level, in("011_storage/004_btree", "ツリーのレベル"), 0},
		{"どのモジュールのものでもない文には、モジュールを限る行を当てはめない", level, in("", "レベル"), 0},
		{"採用する語の一部は、使わない言い換えとしない", recovery, in("", "クラッシュリカバリを行う"), 0},
		{"採用する語の外にもあれば返す", recovery, in("", "クラッシュリカバリはリカバリの一種"), 1},
		{"印を付けた語は探さない", []term{{words: []string{"Pin"}, avoided: []string{"固定"}, unsearched: []string{"固定"}}}, in("", "16 で固定"), 0},
		{"英数字の語は、別の語の一部としては見つけない", []term{{words: []string{"外部キー"}, avoided: []string{"FK"}}}, in("", "FKX を読む"), 0},
		{"英数字の語が日本語に続いていても見つける", []term{{words: []string{"外部キー"}, avoided: []string{"FK"}}}, in("", "親のFKを読む"), 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			// WHEN
			got := checkTexts(c.terms, c.places)

			// THEN
			if len(got) != c.found {
				t.Errorf("checkTexts = %v, want %d problems", got, c.found)
			}
		})
	}
}
