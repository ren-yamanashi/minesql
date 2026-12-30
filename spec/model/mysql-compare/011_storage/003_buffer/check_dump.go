package buffer

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

var pageIDLine = regexp.MustCompile(`^\d+,\d+$`)

// checkDump は、LRU リストのページ ID の書き出しと読み戻しを比べる
func checkDump(m *mysql.Server, r *report.Report) {
	pages := leaves(m, "big", allLeaves)
	s := m.Restart(nil)
	read(s, "big", pages[2000:5000]...)
	checkDumpNow(m, r, s)
	checkShutdownAndStartup(m, r, s, pages)
	checkLoad(m, r, pages)
	checkLoadPace(m, r, pages)
	checkOnePageDump(m, r)
}

// dumpLines は、書き出されたファイルの行を返す
func dumpLines(m *mysql.Server, name string) []string {
	return strings.FieldsFunc(m.Shell(fmt.Sprintf("cat %s/%s", mysql.DataDir, name)), func(c rune) bool { return c == '\n' })
}

// writeDump は、読み戻すファイルを置き、読み戻しの対象にする
func writeDump(m *mysql.Server, s *mysql.Session, name string, lines []string) {
	m.Shell(fmt.Sprintf(`printf '%%s\n' %s > %s/%s`, strings.Join(lines, " "), mysql.DataDir, name))
	setDumpFile(s, name)
}

func setDumpFile(s *mysql.Session, name string) {
	s.Query(fmt.Sprintf("set global innodb_buffer_pool_filename='%s'", name))
}

func lineOf(id pageID) string { return fmt.Sprintf("%d,%d", id.space, id.page) }

// lruLines は、LRU リストのページ ID を、書き出すファイルの行の形で、先頭から順に返す
func lruLines(s *mysql.Session) []string {
	blocks := lru(s)
	lines := make([]string, len(blocks))
	for i, b := range blocks {
		lines[i] = lineOf(b.pageID)
	}
	return lines
}

// dumpState は、kind (dump か load) の状態変数の文を返す
func dumpState(s *mysql.Session, kind string) string {
	return s.One(fmt.Sprintf("select variable_value from performance_schema.global_status where variable_name='Innodb_buffer_pool_%s_status'", kind))
}

// requestDump は、kind (dump か load) を要求し、状態の文が done を含むまで interval ごとに確かめて、かかった時間を返す
func requestDump(s *mysql.Session, kind, done string, interval time.Duration) time.Duration {
	old := dumpState(s, kind)
	// 状態の文には秒までの時刻しか入らないので、同じ秒に 2 回要求すると変わったことが分からない
	time.Sleep(1100 * time.Millisecond)
	started := time.Now()
	s.Query(fmt.Sprintf("set global innodb_buffer_pool_%s_now=ON", kind))
	mysql.WaitUntil(fmt.Sprintf("the %s with %q", kind, done), 60*time.Second, interval, func() bool {
		now := dumpState(s, kind)
		return now != old && strings.Contains(now, done)
	})
	return time.Since(started)
}

const pollDump = 200 * time.Millisecond

func checkDumpNow(m *mysql.Server, r *report.Report, s *mysql.Session) {
	// 初めの要求は、要求の処理に使うページをバッファプールに入れて並びを変えるので、1 度捨てる
	lruLines(s)
	requestDump(s, "dump", "completed", pollDump)
	start := lruLines(s)
	requestDump(s, "dump", "completed", pollDump)
	end, lines := lruLines(s), dumpLines(m, "ib_buffer_pool")
	n := len(start) * 25 / 100
	r.Add([]string{"flows.dump-at-shutdown#steps.write-incomplete"},
		"`innodb_buffer_pool_dump_now` で書き出し、前後の `INNODB_BUFFER_PAGE_LRU` の並びと、ファイルの行の並びを比べる",
		fmt.Sprintf("LRU リストの長さ %d の 25%% の %d 行で、先頭からの並びと同じ", len(start), n),
		fmt.Sprintf("%d 行。書き出しの前後で並びは%s、ファイルと先頭からの並びは%s", len(lines), choose(slices.Equal(start, end), "同じ", "違う"),
			choose(slices.Equal(lines, start[:min(len(lines), len(start))]), "同じ", "違う")),
		slices.Equal(lines, start[:n]))
	bad := count(lines, func(line string) bool { return !pageIDLine.MatchString(line) })
	r.Add([]string{"rules.dump-file#notes.1"},
		"書き出したファイルの全行を、数字 + カンマ + 数字の形と比べる", "すべての行がこの形",
		fmt.Sprintf("%d 行のうち違う形は %d 行 (e.g. `%s`)", len(lines), bad, strings.Join(lines[:min(1, len(lines))], "")), bad == 0 && len(lines) > 0)
	requestDump(s, "load", "completed", pollDump)
	dumped, loaded := dumpState(s, "dump"), dumpState(s, "load")
	r.Add([]string{"rules.no-online-dump"},
		"`SET GLOBAL innodb_buffer_pool_dump_now = ON` と `innodb_buffer_pool_load_now = ON` を実行し、状態変数で終わりを待つ", "どちらも終わる",
		fmt.Sprintf("「%s」、「%s」", before(dumped, " at "), before(loaded, " at ")), strings.Contains(dumped, "completed") && strings.Contains(loaded, "completed"))
	setDumpFile(s, "cmp_pool_ids")
	requestDump(s, "dump", "completed", pollDump)
	renamed := dumpLines(m, "cmp_pool_ids")
	r.Add([]string{"rules.dump-file#statement"},
		"既定の名前のファイルと、`innodb_buffer_pool_filename` を変えて書き出したファイルがデータディレクトリにあるかを調べる", "どちらもある",
		fmt.Sprintf("`ib_buffer_pool` %d 行、`cmp_pool_ids` %d 行", len(lines), len(renamed)), len(lines) > 0 && len(renamed) > 0)
	// 名前を変える先がディレクトリだと、最後の段だけが失敗し、途中のファイルが残る
	m.Shell(fmt.Sprintf("mkdir -p %s/cmp/dump_dir/x", mysql.DataDir))
	setDumpFile(s, "cmp/dump_dir")
	requestDump(s, "dump", "Cannot", pollDump)
	left := dumpLines(m, "cmp/dump_dir.incomplete")
	r.Add([]string{"rules.dump-write-order"},
		"書き出し先の名前と同じディレクトリを先に作り、名前を変える段を失敗させて、残るファイルを読む",
		"`.incomplete` の付いたファイルに全行が残る",
		fmt.Sprintf("`dump_dir.incomplete` に %d 行。状態は「%s」", len(left), before(dumpState(s, "dump"), ":")),
		len(left) == len(lruLines(s))*25/100)
	setDumpFile(s, "ib_buffer_pool")
}

func checkShutdownAndStartup(m *mysql.Server, r *report.Report, s *mysql.Session, pages []leaf) {
	// 埋まっていると、終了の処理の間にページクリーナーが末尾を空けて長さが変わるので、埋めずに終了する
	read(s, "big", pages[8000:9500]...)
	start := lruLines(s)
	s.Close()
	s = m.Restart(mysql.Conf{"innodb_buffer_pool_load_at_startup": "ON"})
	lines := dumpLines(m, "ib_buffer_pool")
	n := len(start) * 25 / 100
	shared := len(setOf(lines, same).common(setOf(start[:n], same)))
	r.Add([]string{"rules.dump#then", "responsibilities.dump-restore#text"},
		"LRU リストの並びを控えてから MySQL を終了し、`ib_buffer_pool` を読む。終了の処理もページを読むので、並びの一致は上の書き出しの行で確かめ、ここでは数と重なりを見る",
		fmt.Sprintf("控えた長さ %d の 25%% の %d 行 (±1%%)、控えた先頭側と 95%% 以上が重なる", len(start), n), fmt.Sprintf("%d 行、重なりは %d 行", len(lines), shared),
		max(len(lines)-n, n-len(lines)) <= n/100 && shared >= n*95/100)
	mysql.WaitUntil("the load at startup", 60*time.Second, pollDump, func() bool { return strings.Contains(dumpState(s, "load"), "completed") })
	now, names := setOf(lruLines(s), same), set[string]{}
	for _, row := range s.Query("select space, name from information_schema.innodb_tablespaces") {
		names[row[0]] = true
	}
	missing, total, gone := map[string]int{}, 0, false
	for _, line := range lines {
		if now[line] {
			continue
		}
		space := before(line, ",")
		missing[space]++
		total++
		// 一時テーブルスペースは起動のたびに作り直すので、前のページは存在しない
		if names[space] && mysql.Atoi(space) < 4243767290 {
			gone = true
		}
	}
	space := spaceID(s, "big")
	inBig := setOf(lines, same).common(setOf(pages, func(l leaf) string { return lineOf(pageID{space, l.page}) }))
	threads := s.Int("select count(*) from performance_schema.threads where name='thread/innodb/buf_dump_thread'")
	absent := "なし"
	if total > 0 {
		absent = join(slices.Sorted(maps.Keys(missing)), func(space string) string { return fmt.Sprintf("スペース %s に %d", space, missing[space]) })
	}
	r.Add([]string{"rules.restore#then", "responsibilities.dump-restore#cases.1", "flows.restore-at-startup#steps.read-page"},
		"`innodb_buffer_pool_load_at_startup` を ON にして起動し、読み戻しが終わったあとに、ファイルの各行のページが LRU リストにあるかを調べる。"+
			"`performance_schema.threads` で専用のスレッドを数える", "すべてのページがある。専用のスレッドが 1 つある",
		fmt.Sprintf("%d ページのうち %d ページがある (うち `cmp.big` のリーフページは %d、ないページの内訳は %s)。`buf_dump_thread` は %d",
			len(lines), len(lines)-total, len(inBig), absent, threads),
		!gone && threads == 1)
	s.Close()
}
