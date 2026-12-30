package buffer

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// flushListLag は、フラッシュリストの並びで前後を許す幅
const flushListLag = 2 << 20

// checkFlushList は、ページの変更の LSN、フラッシュリストの並び、処理がないときの書き出しを比べる
func checkFlushList(m *mysql.Server, r *report.Report) {
	s := m.Restart(nil)
	waitClean(s)
	s.Query("set global innodb_io_capacity=100; set global innodb_io_capacity_max=100; set global innodb_idle_flush_pct=0")
	space, pages := spaceID(s, "big"), leaves(m, "big", allLeaves)
	checkLSN(r, s, space, pages[5000])
	checkIdleFlush(r, s, space, pages)
	checkClean(r, s, space)
	s.Close()
}

// dirtyPages は、space のダーティーページの最初の変更の LSN を、ページ番号から引く
func dirtyPages(s *mysql.Session, space int) map[int]int {
	pages := map[int]int{}
	for _, b := range lru(s) {
		if b.space == space && isDirty(b) {
			pages[b.page] = b.oldest
		}
	}
	return pages
}

func checkLSN(r *report.Report, s *mysql.Session, space int, target leaf) {
	update := func(value string) (after int, changed block) {
		s.Query(fmt.Sprintf("update cmp.big set v=repeat('%s', %d) where id=%d", value, rowBytes, target.readID))
		return logStatus(s, "LSN"), find(lru(s), space, target.page)
	}
	read(s, "big", target)
	clean := find(lru(s), space, target.page)
	lsn0 := logStatus(s, "LSN")
	lsn1, one := update("b")
	lsn2, two := update("c")
	r.Add([]string{"rules.record-lsn", "elements.buffer.block#attributes.最新の変更の LSN"},
		"1 行の UPDATE の前後で `performance_schema.log_status` の LSN を読み、`NEWEST_MODIFICATION` と比べる (2 回)",
		"1 回目と 2 回目の UPDATE の前後の LSN の間に、それぞれの値が入る",
		fmt.Sprintf("%d < %d ≤ %d、%d < %d ≤ %d", lsn0, one.newest, lsn1, lsn1, two.newest, lsn2),
		lsn0 < one.newest && one.newest <= lsn1 && lsn1 < two.newest && two.newest <= lsn2)
	r.Add([]string{"rules.first-modification-lsn", "elements.buffer.block#attributes.最初の変更の LSN"},
		"同じ UPDATE の `OLDEST_MODIFICATION` を読む。開始 LSN そのものは外から読めないので、範囲だけを比べる",
		"変更前は 0。1 回目の UPDATE の前の LSN 以上で、最新の変更の LSN より小さい",
		fmt.Sprintf("変更前は %d。%d ≤ %d < %d", clean.oldest, lsn0, one.oldest, one.newest),
		clean.oldest == 0 && lsn0 <= one.oldest && one.oldest < one.newest)
	r.Add([]string{"rules.first-modification", "flows.modify-page#steps.is-first"},
		"ダーティーになったページをもう 1 度 UPDATE し、`OLDEST_MODIFICATION` を読む", "2 回目の UPDATE では変わらない",
		fmt.Sprintf("%d → %d", one.oldest, two.oldest), one.oldest == two.oldest && two.oldest > 0)
}

func checkCheckpoint(r *report.Report, s *mysql.Session) {
	time.Sleep(3 * time.Second)
	dirty := filter(lru(s), isDirty)
	if len(dirty) == 0 {
		mysql.Fail("no dirty page is left")
	}
	oldest := slices.MinFunc(dirty, func(a, b block) int { return a.oldest - b.oldest }).oldest
	checkpoint := logStatus(s, "LSN_checkpoint")
	r.Add([]string{"rules.checkpoint-from-tail", "relations.redo-flush"},
		"ダーティーページを残したまま 3 秒待ち、`performance_schema.log_status` の LSN_checkpoint を `OLDEST_MODIFICATION` の最小の値と比べる",
		"最小の値以下で、差は前後を許す幅 (2 MiB = 2097152) 以内",
		fmt.Sprintf("最小の値 %d、チェックポイント %d (差 %d)", oldest, checkpoint, oldest-checkpoint),
		0 <= oldest-checkpoint && oldest-checkpoint <= flushListLag)
}

func checkIdleFlush(r *report.Report, s *mysql.Session, space int, pages []leaf) {
	for _, l := range pages[:3000] {
		s.Query(fmt.Sprintf("update cmp.big set v=repeat('d', %d) where id=%d", rowBytes, l.readID))
	}
	start := dirtyPages(s, space)
	checkCheckpoint(r, s)
	full, half := idleFlush(s, 100), idleFlush(s, 50)
	s.Query("set global innodb_idle_flush_pct=0")
	end := dirtyPages(s, space)
	flushed, left, last, first := 0, 0, 0, math.MaxInt
	for page, oldest := range start {
		if _, ok := end[page]; ok {
			left, first = left+1, min(first, oldest)
		} else {
			flushed, last = flushed+1, max(last, oldest)
		}
	}
	r.Add([]string{"relations.cleaner-flush", "flows.cleaner-round#steps.idle-flush"},
		fmt.Sprintf("3000 ページを 1 ページずつ順に UPDATE し、一部だけを書き出させて、書き出された %d ページと残った %d ページの `OLDEST_MODIFICATION` を比べる", flushed, left),
		"書き出されたページの最大 ≤ 残ったページの最小 + 2 MiB", fmt.Sprintf("最大 %d、最小 %d (差 %d)", last, first, last-first),
		flushed > 500 && left > 500 && last <= first+flushListLag)
	r.Add([]string{"rules.cleaner-interval"},
		fmt.Sprintf("処理がない間の書き出しの回数 (`buffer_flush_background`) を %s数える", seconds(full.spent)), "1 秒に 1 回",
		fmt.Sprintf("%d 回", full.rounds), math.Abs(float64(full.rounds)-full.spent.Seconds()) <= 1.5)
	r.Add([]string{"rules.idle-flush", "flows.cleaner-round#steps.idle-flush"},
		"`innodb_io_capacity` を 100、`innodb_idle_flush_pct` を 100 と 50 にし、1 回あたりのページ数 (`buffer_flush_background_total_pages` / 回数) と、"+
			"目標を計算した書き出しの回数 (`buffer_flush_adaptive`) を読む",
		"100 ページと 50 ページ、目標を計算した書き出しは 0 回",
		fmt.Sprintf("100%% なら %.6g ページ、50%% なら %.6g ページ、目標を計算した書き出しは %d 回", full.perRound(), half.perRound(), full.adaptive+half.adaptive),
		full.perRound() == 100 && half.perRound() == 50 && full.adaptive+half.adaptive == 0)
}

// idleRounds は、処理がない間に数えた、書き出しの回数とページ数
type idleRounds struct {
	rounds, pages, adaptive int
	spent                   time.Duration
}

func (i idleRounds) perRound() float64 { return float64(i.pages) / float64(max(i.rounds, 1)) }

// idleFlush は、innodb_idle_flush_pct を pct にして、8 秒の間の書き出しを数える
func idleFlush(s *mysql.Session, pct int) idleRounds {
	const rounds, pages, adaptive = "buffer_flush_background", "buffer_flush_background_total_pages", "buffer_flush_adaptive"
	s.Query(fmt.Sprintf("set global innodb_idle_flush_pct=%d", pct))
	time.Sleep(2 * time.Second)
	a, started := s.Metrics(rounds, pages, adaptive), time.Now()
	time.Sleep(8 * time.Second)
	b := s.Metrics(rounds, pages, adaptive)
	return idleRounds{rounds: b[rounds] - a[rounds], pages: b[pages] - a[pages], adaptive: b[adaptive] - a[adaptive], spent: time.Since(started)}
}

func checkClean(r *report.Report, s *mysql.Session, space int) {
	s.Query("set global innodb_io_capacity_max=20000; set global innodb_io_capacity=10000; set global innodb_idle_flush_pct=100")
	pages := dirtyPages(s, space)
	waitClean(s)
	kept := filter(lru(s), func(b block) bool { return b.space == space && pages[b.page] > 0 })
	r.Add([]string{"rules.clean-after-write", "flows.write-page#steps.clean"},
		"残りをすべて書き出させ、書き出す前にダーティーだったページの `OLDEST_MODIFICATION` を読む",
		"どのページも LRU リストに残ったまま 0",
		fmt.Sprintf("%d ページのうち %d ページが残り、0 でないものは %d", len(pages), len(kept), count(kept, isDirty)),
		len(kept) == len(pages) && count(kept, isDirty) == 0)
}
