// Package buffer は、バッファプールのモデルの項目が述べることを、動いている MySQL と比べる
package buffer

import (
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// Checks は、比較を名前から引く。どの比較も、Prepare がテーブルを作った後に、単独でも動かせる
var Checks = map[string]func(*mysql.Server, *report.Report){
	"corruption":     checkCorruption,
	"dump":           checkDump,
	"flush_list":     checkFlushList,
	"flush_switches": checkFlushSwitches,
	"flush_target":   checkFlushTarget,
	"io_state":       checkIOState,
	"lru":            checkLRU,
	"page_cleaner":   checkPageCleaner,
	"read_ahead":     checkReadAhead,
	"settings":       checkSettings,
	"small_pool":     checkSmallPool,
	"write_order":    checkWriteOrder,
}

// Prepare は、比べるテーブルを作る。big はバッファプールの 2 倍を超える大きさにする
func Prepare(m *mysql.Server) {
	s := m.Restart(nil)
	createTable(s, "big", 60000, 1)
	createTable(s, "small", 900, 1)
	waitClean(s)
	s.Close()
}
