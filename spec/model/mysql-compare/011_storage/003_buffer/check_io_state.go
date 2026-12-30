package buffer

import (
	"fmt"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// checkIOState は、読み書きが続く間に、ブロックの I/O の状態に現れる値を比べる
func checkIOState(m *mysql.Server, r *report.Report) {
	s := m.Restart(mysql.Conf{"innodb_buffer_pool_size": "16M"})
	pages := leaves(m, "big", allLeaves)
	r.Twice(func() {
		states := statesWhileBusy(m, s, pages)
		all := setOf([]string{"IO_NONE", "IO_READ", "IO_WRITE"}, same)
		rest := states.without(all)
		delete(rest, "IO_PIN")
		r.Add([]string{"elements.buffer.block#attributes.I/O の状態"},
			"16 の接続で UPDATE を続ける間に、`INNODB_BUFFER_PAGE.IO_FIX` に現れる値を 1 秒の間、繰り返し読む",
			"IO_NONE、IO_READ、IO_WRITE (固定の IO_PIN は、現れなくても一致とする)", join(sorted(states), same),
			len(all.without(states)) == 0 && len(rest) == 0)
	})
	s.Close()
}

func statesWhileBusy(m *mysql.Server, s *mysql.Session, pages []leaf) set[string] {
	busy := make([]*mysql.Session, 16)
	for i := range busy {
		busy[i] = m.Connect()
	}
	for i, x := range busy {
		updateEach(x, letter(i), pages[1000+i*500:1500+i*500])
	}
	states := set[string]{}
	// 書き出しは UPDATE が始まってから少し後に始まるので、回数ではなく時間で区切る
	limit := time.Now().Add(time.Second)
	for time.Now().Before(limit) {
		for _, row := range s.Query("select distinct io_fix from information_schema.innodb_buffer_page where page_state='FILE_PAGE'") {
			states[row[0]] = true
		}
	}
	for _, x := range busy {
		x.Receive(false)
		x.Close()
	}
	return states
}

// updateEach は、pages の行を 1 ページずつ value に変える UPDATE を、結果を待たずに送る
func updateEach(s *mysql.Session, value string, pages []leaf) {
	statements := make([]string, len(pages))
	for i, l := range pages {
		statements[i] = fmt.Sprintf("update cmp.big set v=repeat('%s', %d) where id=%d", value, rowBytes, l.readID)
	}
	s.Send(strings.Join(statements, "; "))
}
