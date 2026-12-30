package buffer

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// connectionThread は、接続の SQL を実行するスレッドの名前
const connectionThread = "one_connection"

// checkTailWrites は、LRU リストの末尾からの書き出しを比べ、まとめ書きが書き込んだ二重書き込みファイルの名前を返す
func checkTailWrites(m *mysql.Server, r *report.Report, space int, pages []leaf) set[string] {
	s := m.Restart(keepDirty.With(lazyRedo))
	watchFiles(s)
	s.Query(fmt.Sprintf("update cmp.big set v=repeat('%s', %d) where id < 27000", newLetter(), rowBytes))
	time.Sleep(12 * time.Second)
	at := useUpFreeList(s, pages, 10000)
	var single []event
	written := func(e event) bool { return e.file == lruFile }
	for i := 0; i < 3000 && !slices.ContainsFunc(single, written); i++ {
		if i%300 == 0 {
			scanFromTail(s, pages[at])
			at++
		}
		clearEvents(s)
		read(s, "big", pages[at])
		at++
		single = filter(fileEvents(s), func(e event) bool {
			return e.thread == connectionThread && slices.Contains([]string{lruFile, bigFile, "undo_001", "undo_002"}, e.file)
		})
	}
	time.Sleep(time.Second)
	checkSingleFlush(m, r, space, single)
	used := batchFiles(s, pages, at)
	s.Close()
	return used
}

// checkSingleFlush は、1 ページの読み込みの間にその接続のスレッドが行った読み書き single から、単一ページフラッシュを比べる
func checkSingleFlush(m *mysql.Server, r *report.Report, space int, single []event) {
	dblwr := slices.IndexFunc(single, func(e event) bool { return e.file == lruFile })
	write := slices.IndexFunc(single, func(e event) bool { return e.op == "write" && e.file != lruFile })
	steps := make([]string, len(single))
	for i, e := range single {
		steps[i] = fmt.Sprintf("%s `%s`", e.op, e.file)
	}
	shown := strings.Join(steps, " → ")
	r.Add([]string{"flows.single-page-flush#steps.write-copy", "flows.single-page-flush#steps.write-page"},
		"LRU リストの末尾の 100 ブロックがダーティーなときに 1 ページを読み、読んだ接続のスレッドが行ったファイルの読み書きを順に読む",
		fmt.Sprintf("同じスレッドが `%s` に書いてから、データファイルに書く", lruFile), shown, 0 <= dblwr && dblwr < write)
	syncs := count(single, func(e event) bool { return e.syncs(lruFile) })
	r.Add([]string{"flows.single-page-flush#steps.is-direct"},
		"同じ記録で、二重書き込みファイルの同期を探す", fmt.Sprintf("O_DIRECT が使えるので、`%s` の同期はない", lruFile),
		fmt.Sprintf("%s。`%s` の同期は %d 回", shown, lruFile, syncs),
		syncs == 0 && slices.ContainsFunc(single, func(e event) bool { return e.writes(lruFile) }))
	region := filter(dblwrSlots(m, lruFile), func(x slot) bool { return x.space == space && x.no >= 256 })
	at := ""
	if len(region) > 0 {
		at = fmt.Sprintf(" (枠 %d〜%d)", region[0].no, region[len(region)-1].no)
	}
	r.Add([]string{"rules.dblwr-single-slots"},
		fmt.Sprintf("単一ページフラッシュのあとに `%s` を読み、`cmp.big` のページが入った枠の番号 (0 から数える) を調べる", lruFile),
		"まとめ書きの 256 枠 (0〜255) の後ろ (256〜767) にもページがある",
		fmt.Sprintf("256 以降の枠に %d ページ%s", len(region), at), len(region) > 0 && region[len(region)-1].no < 768)
}

// batchFiles は、LRU リストのまとめ書きだけが起きるまで読み続け、その間に書き込まれた二重書き込みファイルの名前を返す
func batchFiles(s *mysql.Session, pages []leaf, at int) set[string] {
	others := []string{"buffer_flush_adaptive_total_pages", "buffer_flush_background_total_pages", "buffer_flush_sync_total_pages"}
	names := append([]string{batchFlush}, others...)
	for at+101 <= len(pages) {
		beActive(s)
		scanFromTail(s, pages[at])
		at++
		start := s.Metrics(names...)
		clearEvents(s)
		read(s, "big", pages[at:at+100]...)
		at += 100
		time.Sleep(200 * time.Millisecond)
		events, end := fileEvents(s), s.Metrics(names...)
		if end[batchFlush] == start[batchFlush] || slices.ContainsFunc(others, func(name string) bool { return end[name] != start[name] }) {
			continue
		}
		used := dblwrFilesOf(filter(events, func(e event) bool { return e.thread != connectionThread }))
		if len(used) > 0 {
			return used
		}
	}
	return nil
}
