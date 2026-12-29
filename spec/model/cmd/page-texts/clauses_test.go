package main

import (
	"reflect"
	"testing"
)

func TestTransitiveVerbs(t *testing.T) {
	t.Run("どれかの文で「を」の直後にある動詞だけを返す", func(t *testing.T) {
		// GIVEN
		places := []place{{Texts: []string{"ラッチを解放する", "ページをディスクに書く", "値を持つ", "番号は変わる"}}}

		// WHEN
		got := transitiveVerbs(splitter(t), places)

		// THEN
		if want := map[string]bool{"解放する": true, "持つ": true}; !reflect.DeepEqual(got, want) {
			t.Errorf("transitiveVerbs = %v, want %v", got, want)
		}
	})
}

func TestClausesWithoutObject(t *testing.T) {
	split := splitter(t)
	transitive := map[string]bool{"持つ": true, "書く": true, "解放する": true, "取る": true, "書き出す": true, "する": true}

	for _, c := range []struct {
		name string
		text string
		want []string
	}{
		{"文の終わりの動詞に目的語が無ければ返す", "番号は変わらず、ディクショナリの定義が持つ", []string{"持つ"}},
		{"目的語があれば返さない", "定義が番号を持つ", nil},
		{"目的語と動詞の間に語があっても返さない", "ページをディスクに書く", nil},
		{"前の節の目的語は、次の節の目的語にしない", "ラッチを取り、解放する", []string{"解放する"}},
		{"名詞の前の動詞は、節の終わりにしない", "ディスクに書くスレッド", nil},
		{"受け身の動詞は返さない", "ディスクに書かれる", nil},
		{"活用した動詞も返す", "先に書いてから、待っている", []string{"書く"}},
		{"名詞の一部の動詞は、目的語を取らない", "I/O の状態を書き出し中にする", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			// WHEN
			got := clausesWithoutObject(split(c.text), transitive)

			// THEN
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("clausesWithoutObject = %v, want %v", got, c.want)
			}
		})
	}
}
