package buffer

import (
	"bytes"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// lazyRedo は、コミットで redo ログを同期しない設定。同期が起きれば、ページを書く処理が求めたもの
var lazyRedo = mysql.Conf{"innodb_flush_log_at_trx_commit": "0", "innodb_flush_log_at_timeout": "2700"}

// checkWriteOrder は、redo ログ、二重書き込みファイル、データファイルへの書き込みの順序と中身を比べる
func checkWriteOrder(m *mysql.Server, r *report.Report) {
	s := m.Restart(nil)
	space, pages := spaceID(s, "big"), leaves(m, "big", allLeaves)
	use := s.One("select @@innodb_use_fdatasync")
	r.Add([]string{"rules.sync-method"}, "`innodb_use_fdatasync` の既定値を読む", "1", use, use == "1")
	s.Close()
	byList := checkListWrites(m, r, space, pages)
	byLRU := checkTailWrites(m, r, space, pages)
	r.Add([]string{"rules.dblwr-files", "elements.buffer.doublewrite.file"},
		"フラッシュリストからの書き出しだけが起きる間と、LRU リストの末尾からの書き出しだけが起きる間に、書き込まれた二重書き込みファイルの名前を読む",
		fmt.Sprintf("フラッシュリストからは `%s`、LRU リストの末尾からは `%s`", listFile, lruFile),
		fmt.Sprintf("フラッシュリストからは %v、LRU リストの末尾からは %v", sorted(byList), sorted(byLRU)),
		maps.Equal(byList, set[string]{listFile: true}) && maps.Equal(byLRU, set[string]{lruFile: true}))
	checkFsyncMethod(m, r, pages)
}

// dblwrFilesOf は、events が書き込んだ二重書き込みファイルの名前を返す
func dblwrFilesOf(events []event) set[string] {
	return setOf(filter(events, func(e event) bool { return e.op == "write" && strings.HasSuffix(e.file, ".dblwr") }),
		func(e event) string { return e.file })
}

// checkListWrites は、フラッシュリストからの書き出しを比べ、書き込まれた二重書き込みファイルの名前を返す
func checkListWrites(m *mysql.Server, r *report.Report, space int, pages []leaf) set[string] {
	const syncedLSN = "Innodb_redo_log_flushed_to_disk_lsn"
	s := m.Restart(lazyRedo.With(mysql.Conf{"innodb_io_capacity": "300", "innodb_io_capacity_max": "300",
		"innodb_idle_flush_pct": "0", "innodb_max_dirty_pages_pct_lwm": "0"}))
	time.Sleep(5 * time.Second)
	watchFiles(s)
	clearEvents(s)
	// 周の途中で redo ログが同期されるとその周の前後を比べられないので、1 つの文で変えて直後に読む
	s.Query(fmt.Sprintf("update cmp.big set v=repeat('%s', %d) where id between %d and %d", newLetter(), rowBytes, pages[3000].firstID, pages[3299].readID))
	newest := 0
	for _, b := range lru(s) {
		if b.space == space && isDirty(b) {
			newest = max(newest, b.newest)
		}
	}
	syncedAtUpdate := s.Status(syncedLSN)
	time.Sleep(3 * time.Second)
	s.Query("set global innodb_idle_flush_pct=100")
	time.Sleep(3 * time.Second)
	s.Query("set global innodb_idle_flush_pct=0")
	events := fileEvents(s)
	dblwr := firstEvent(events, func(e event) bool { return e.writes(listFile) })
	write := firstEvent(events, func(e event) bool { return e.writes(bigFile) })
	if dblwr == nil || write == nil {
		mysql.Fail("the page cleaner wrote no page of %s", bigFile)
	}
	redo := firstEvent(events, func(e event) bool { return e.op == "sync" && strings.HasPrefix(e.file, "#ib_redo") })
	synced := firstEvent(events, func(e event) bool { return e.syncs(bigFile) && e.start > write.end })
	base := dblwr.start
	if redo != nil {
		base = redo.start
	}
	syncedAtEnd := s.Status(syncedLSN)
	r.Add([]string{"rules.wal-before-page", "relations.cleaner-redo", "flows.write-page#steps.sync-redo", "responsibilities.flush#notes.1"},
		"コミットで redo ログを同期しない設定 (`innodb_flush_log_at_trx_commit` = 0) で 300 ページを UPDATE し、ページクリーナーに書き出させて、"+
			"`events_waits_history_long` でファイルの読み書きの時刻を、`Innodb_redo_log_flushed_to_disk_lsn` で同期した位置を読む",
		"UPDATE の直後は同期した位置 < ページの最新の変更の LSN。redo ログの同期が、最初のページの書き込みより先に終わる",
		fmt.Sprintf("UPDATE の直後は %d < %d、書き出しのあとは %d。redo ログの同期 %s、二重書き込みファイル %s、データファイル %s",
			syncedAtUpdate, newest, syncedAtEnd, shownTime(redo, base), shownTime(dblwr, base), shownTime(write, base)),
		redo != nil && syncedAtUpdate < newest && newest <= syncedAtEnd && redo.end <= dblwr.start && redo.end <= write.start)
	copied, n := copiesFirst(events)
	r.Add([]string{"flows.write-page#steps.write-copy", "flows.write-page#steps.write-data", "relations.doublewrite-tablespace", "rules.all-through-doublewrite"},
		"同じ記録で、データファイルと undo のファイルへの書き込みごとに、それより前に終わった二重書き込みファイルへの書き込みのページ数を数える",
		"どの書き込みの前にも、そのページまでの数の写しが書き終わっている",
		fmt.Sprintf("%d ページの書き込みのすべてで%s。最初の書き込みは二重書き込みファイル %s、データファイル %s",
			n, choose(copied, "成り立つ", "は成り立たない"), shownTime(dblwr, base), shownTime(write, base)), copied)
	var sizes []int
	largest := 0
	for _, e := range events {
		if e.writes(listFile) {
			sizes = append(sizes, e.bytes/pageSize)
			largest = max(largest, e.bytes/pageSize)
		}
	}
	syncs := count(events, func(e event) bool { return e.syncs(listFile) })
	r.Add([]string{"flows.batch-write#steps.write-copies", "flows.batch-write#steps.is-direct"},
		"同じ記録で、二重書き込みファイルへの 1 回の書き込みのページ数と、そのファイルの同期の回数を読む (既定の `innodb_flush_method` = O_DIRECT)",
		"満杯の 128 ページか、区切りまでの残りのページ数で書く。O_DIRECT が使えるので同期しない",
		fmt.Sprintf("書き込みは %v ページ、同期は %d 回", sizes, syncs), largest == 128 && syncs == 0)
	r.Add([]string{"rules.sync-after-write"}, "同じ記録で、データファイルの書き込みのあとの同期を読む", "同期がある",
		fmt.Sprintf("データファイルへの %d ページの書き込みのあと、同期 %s", count(events, func(e event) bool { return e.writes(bigFile) }), shownTime(synced, base)),
		synced != nil)
	syncThread := "なし"
	if synced != nil {
		syncThread = synced.thread
	}
	r.Add([]string{"rules.async-io"},
		"同じ記録で、データファイルへ書き込みを出したスレッドと、書き込みが終わったあとの同期をしたスレッドの名前を読む",
		"書き込みを出すのはページクリーナー、完了後の処理は書き込み用の I/O スレッド",
		fmt.Sprintf("出したのは %s、同期は %s", write.thread, syncThread),
		write.thread == "page_flush_coordinator_thread" && syncThread == "io_write_thread")
	checkCopies(m, r, s, space)
	s.Close()
	return dblwrFilesOf(events)
}

func checkCopies(m *mysql.Server, r *report.Report, s *mysql.Session, space int) {
	cached := setOf(lru(s), idOf)
	slots := filter(dblwrSlots(m, listFile), func(x slot) bool { return x.space == space && cached[pageID{x.space, x.page}] })
	equal := count(slots[:min(20, len(slots))], func(x slot) bool { return bytes.Equal(readPage(m, "big", x.page), x.raw) })
	r.Add([]string{"responsibilities.doublewrite"},
		fmt.Sprintf("書き出しのあとに `%s` を読み、入っているページのうち 20 ページをデータファイルの同じページとバイト単位で比べる", listFile),
		"20 ページとも同じ", fmt.Sprintf("%d ページが同じ", equal), equal == 20)
}

func checkFsyncMethod(m *mysql.Server, r *report.Report, pages []leaf) {
	s := m.Restart(mysql.Conf{"innodb_flush_method": "fsync", "innodb_io_capacity": "300", "innodb_io_capacity_max": "300"})
	watchFiles(s)
	clearEvents(s)
	updateEach(s, newLetter(), pages[3000:3100])
	s.Receive(false)
	time.Sleep(3 * time.Second)
	events := fileEvents(s)
	writes, syncs := count(events, func(e event) bool { return e.writes(listFile) }), count(events, func(e event) bool { return e.syncs(listFile) })
	direct := count(openFiles(m), func(f openFile) bool {
		return f.direct && (strings.HasSuffix(f.path, ".ibd") || strings.HasSuffix(f.path, ".dblwr"))
	})
	r.Add([]string{"rules.open-direct#exceptions.1", "flows.batch-write#steps.sync-copies"},
		"O_DIRECT を使わない設定 (`innodb_flush_method` = fsync) で起動し、開いたファイルのフラグと、二重書き込みファイルの書き込みと同期を読む "+
			"(O_DIRECT で開けないファイルシステムでの動きは確かめていない)",
		"O_DIRECT の付いたファイルがなく、書き込みのあとに同期がある",
		fmt.Sprintf("O_DIRECT の付いたファイル %d、`%s` は書き込み %d 回、同期 %d 回", direct, listFile, writes, syncs),
		direct == 0 && syncs > 0)
	s.Close()
}
