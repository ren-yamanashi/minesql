package buffer

import (
	"bytes"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

const (
	brokenFile = mysql.DataDir + "/cmp/broken.ibd"
	brokenCopy = mysql.DataDir + "/cmp_broken.copy"
)

var clientError = regexp.MustCompile(`ERROR \d+ \(\w+\)[^"]*`)

// checkCorruption は、壊れたページを読んだときの動きと、二重書き込みファイルの写しからの修復を比べる
func checkCorruption(m *mysql.Server, r *report.Report) {
	checkBrokenRead(m, r)
	checkRepair(m, r)
}

// breakPage は、ページの中ほどの 4096 バイトだけを書き換え、途中で止まった書き込みと同じ形にする
func breakPage(m *mysql.Server, no int) {
	m.Shell(fmt.Sprintf(`head -c 4096 /dev/zero | tr '\0' 'X' | dd of=%s bs=4096 seek=%d conv=notrunc status=none`, brokenFile, no*4+2))
}

func checkBrokenRead(m *mysql.Server, r *report.Report) {
	s := m.Restart(nil)
	createTable(s, "broken", 300, 1)
	waitClean(s)
	s.Close()
	s = m.Restart(nil)
	target := leaves(m, "broken", 5000)[50]
	m.Shell(fmt.Sprintf("cp %s %s", brokenFile, brokenCopy))
	breakPage(m, target.page)
	started, answer := time.Now(), ""
	err := mysql.Try(func() {
		s.Send(fmt.Sprintf("select id, length(v) from cmp.broken where id=%d", target.readID))
		for _, row := range s.Receive(true) {
			answer += strings.Join(row, "\t") + " "
		}
	})
	if err != nil {
		if answer = clientError.FindString(err.Error()); answer == "" {
			answer = "応答がないまま接続が切れた"
		}
	}
	time.Sleep(2 * time.Second)
	alive, log := m.Running(), m.Logs(started)
	fatal := ""
	for line := range strings.SplitSeq(log, "\n") {
		if at := strings.Index(line, "Unable to read page"); at >= 0 {
			fatal = line[at:]
			break
		}
	}
	tries := strings.Count(log, "Database page corruption on disk")
	if !alive {
		m.Start()
	}
	m.Shell(fmt.Sprintf("cat %s > %s", brokenCopy, brokenFile))
	s = m.Restart(nil)
	back := s.Query(fmt.Sprintf("select length(v) from cmp.broken where id=%d", target.readID))
	s.Close()
	fmt.Printf("    元に戻したあとの読み取り: %v\n", back)
	r.Add([]string{"responsibilities.provide-page#cases.3", "responsibilities.provide-page#cases.4", "responsibilities.provide-page#cases.5"},
		"バッファプールにないリーフページの途中の 4096 バイトをデータファイルの中で書き換え、そのページの行を SELECT する",
		"100 回やり直してから、サーバーが止まる (初めの 1 回を足して、破損の記録は 101 回)",
		fmt.Sprintf("SELECT の結果は「%s」。サーバーは%s。エラーログには破損の記録が %d 回あり、停止の直前は「%s」",
			clip(answer, 120), choose(alive, "動き続けた", "停止した"), tries, before(fatal, ". ")),
		!alive && tries == 101 && strings.Contains(fatal, "after 100 attempts"))
}

func checkRepair(m *mysql.Server, r *report.Report) {
	s := m.Restart(mysql.Conf{"innodb_io_capacity": "100", "innodb_io_capacity_max": "100"})
	space, pages := spaceID(s, "broken"), leaves(m, "broken", 5000)
	s.Query(fmt.Sprintf("update cmp.broken set v=repeat('m', %d) where id between %d and %d", rowBytes, pages[10].firstID, pages[14].readID))
	waitClean(s)
	s.Query("set global innodb_idle_flush_pct=0")
	time.Sleep(2 * time.Second)
	// チェックポイントより後にこのテーブルの redo ログを残し、クラッシュリカバリがデータファイルを開くようにする
	s.Query(fmt.Sprintf("update cmp.broken set v=repeat('n', %d) where id >= %d", rowBytes, pages[40].firstID))
	copies := map[int][]byte{}
	for _, slot := range dblwrSlots(m, listFile) {
		if slot.space == space {
			copies[slot.page] = slot.raw
		}
	}
	dirty := setOf(filter(lru(s), func(b block) bool { return b.space == space && isDirty(b) }), func(b block) int { return b.page })
	i := slices.IndexFunc(pages, func(l leaf) bool {
		written := copies[l.page]
		return written != nil && !dirty[l.page] && bytes.Equal(readPage(m, "broken", l.page), written)
	})
	if i < 0 {
		mysql.Fail("no written page has a copy in %s", listFile)
	}
	target := pages[i]
	good := readPage(m, "broken", target.page)
	breakPage(m, target.page)
	broken := !bytes.Equal(readPage(m, "broken", target.page), good)
	started := time.Now()
	m.Kill()
	s.Wait()
	m.Start()
	repaired := bytes.Equal(readPage(m, "broken", target.page), good)
	log := ""
	for line := range strings.SplitSeq(m.Logs(started), "\n") {
		if lower := strings.ToLower(line); strings.Contains(lower, "doublewrite") || strings.Contains(lower, "dblwr") {
			log = fmt.Sprintf("。ログは「%s」", clip(strings.TrimSpace(line[strings.LastIndex(line, "]")+1:]), 110))
			break
		}
	}
	s = m.Connect()
	row := fmt.Sprint(s.Query(fmt.Sprintf("select length(v) from cmp.broken where id=%d", target.readID)))
	s.Close()
	r.Add([]string{"rules.recover-from-copy", "relations.recovery-doublewrite", "rationales.copy-first#because.2"},
		fmt.Sprintf("書き出しが済んで写しが `%s` に残るページの途中の 4096 バイトをデータファイルの中で書き換え、`docker kill` で止めて起動し直す", listFile),
		"データファイルのページが書き換える前と同じに戻り、行を読める",
		fmt.Sprintf("書き換えたあとは前と%s、起動し直したあとは前と%s。行の長さ %s%s", choose(broken, "違い", "同じ"), choose(repaired, "同じ", "違う"), row, log),
		broken && repaired && row == fmt.Sprintf("[[%d]]", rowBytes))
}
