package buffer

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// join は、values を text で文字列にし、読点でつなぐ
func join[T any](values []T, text func(T) string) string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = text(v)
	}
	return strings.Join(parts, "、")
}

func quoted(name string) string { return "`" + name + "`" }

// choose は、cond が成り立てば yes を、成り立たなければ no を返す
func choose(cond bool, yes, no string) string {
	if cond {
		return yes
	}
	return no
}

// clip は、text の先頭の n 文字を返す
func clip(text string, n int) string {
	runes := []rune(text)
	return string(runes[:min(n, len(runes))])
}

// before は、text のうち最初の mark より前を返す
func before(text, mark string) string {
	head, _, _ := strings.Cut(text, mark)
	return head
}

func seconds(d time.Duration) string { return fmt.Sprintf("%.1f 秒", d.Seconds()) }

func itoa(n int) string { return strconv.Itoa(n) }

// letter は、a から i 番目の英字を返す。z の次は a に戻る
func letter(i int) string { return string(rune('a' + i%26)) }

// newLetter は、動かすたびに違う値を書けるように、時刻から決めた英字を返す
func newLetter() string { return letter(int(time.Now().Unix() % 26)) }
