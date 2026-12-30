// Package mysql は、比較用の MySQL をコンテナで動かし、SQL を実行する
//
// 比較は操作の失敗から立て直せず、失敗したら全体をやめる。このため操作は error を返さず、Fail で止まる。呼ぶ側は Try で失敗を受け取る
package mysql

import "fmt"

type failure struct{ err error }

// Fail は、比較を続けられない失敗を Try まで伝える
func Fail(format string, args ...any) {
	panic(failure{fmt.Errorf(format, args...)})
}

// Try は、f を実行し、その中の Fail を error として返す
func Try(f func()) (err error) {
	defer func() {
		switch v := recover().(type) {
		case nil:
		case failure:
			err = v.err
		default:
			panic(v)
		}
	}()
	f()
	return nil
}
