package buffer

import (
	"cmp"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

func checkBlocks(r *report.Report, s *mysql.Session) {
	size := s.Int("select pool_size from " + poolStats)
	const states = "select page_state, count(*) from information_schema.innodb_buffer_page group by page_state"
	s.Query(states)
	time.Sleep(time.Second)
	rows, now := s.Query(states), lengths(s)
	total, byState := 0, map[string]int{}
	for _, row := range rows {
		byState[row[0]] = mysql.Atoi(row[1])
		total += byState[row[0]]
	}
	r.Add([]string{"rules.block-count"},
		"`INNODB_BUFFER_POOL_STATS.POOL_SIZE` と `INNODB_BUFFER_PAGE` の行数を読む",
		"128 MiB / 16 KB = 8192。MySQL では、確保した領域の先頭の番地によって 1 つ少ない 8191",
		fmt.Sprintf("POOL_SIZE = %d、INNODB_BUFFER_PAGE は %d 行 (状態変数 `Innodb_buffer_pool_pages_total` は %d)", size, total, s.Status("Innodb_buffer_pool_pages_total")),
		size == total && (size == 8191 || size == 8192))
	repeated := s.Query("select space, page_number, count(*) n from information_schema.innodb_buffer_page " +
		"where page_state='FILE_PAGE' group by 1, 2 having n > 1")
	r.Add([]string{"rules.one-page-per-block"},
		"`INNODB_BUFFER_PAGE` で、同じページ ID が 2 つ以上のブロックにあるかを調べる",
		"0 件", fmt.Sprintf("%d 件 (ページが入ったブロックと空きの合計 %d)", len(repeated), s.Status("Innodb_buffer_pool_pages_data")+freeBlocks(s)), len(repeated) == 0)
	r.Add([]string{"rules.block-state#rows.空", "rules.block-state#rows.ページが入っている", "relations.free-block", "relations.lru-block"},
		"`INNODB_BUFFER_PAGE.PAGE_STATE` の種類ごとの数を、フリーリストと LRU リストの長さと比べる",
		"NOT_USED の数 = フリーリストの長さ、FILE_PAGE の数 = LRU リストの長さ",
		fmt.Sprintf("%s。フリーリスト %d、LRU リスト %d。使う準備ができた状態のブロックは 0 件だった",
			join(rows, func(row []string) string { return row[0] + " " + row[1] }), now.free, now.lru),
		maps.Equal(byState, map[string]int{"NOT_USED": now.free, "FILE_PAGE": now.lru}))
}

func checkPageCounts(m *mysql.Server, r *report.Report, s *mysql.Session) {
	space := spaceID(s, "big")
	s.Query("select sum(length(v)) from cmp.big where id between 1000 and 4000")
	all := setOf(leaves(m, "big", allLeaves), pageOf)
	time.Sleep(time.Second)
	counted := s.Int(fmt.Sprintf("select sum(c.n_cached_pages) from information_schema.innodb_cached_indexes c where c.space_id=%d", space))
	pages := setOf(s.Query(fmt.Sprintf("select page_number from information_schema.innodb_buffer_page where space=%d and index_name='PRIMARY'", space)),
		func(row []string) int { return mysql.Atoi(row[0]) })
	cached := len(pages.common(all))
	r.Add([]string{"elements.buffer.pageCount"},
		"`INNODB_CACHED_INDEXES.N_CACHED_PAGES` を、`INNODB_BUFFER_PAGE` にあるそのインデックスのリーフページの数と比べる",
		itoa(cached), fmt.Sprintf("%d (リーフでないページは、ほかに %d ページある)", counted, len(pages)-cached),
		counted == cached && cached < len(pages))
	locks := s.One("select count(*) from performance_schema.rwlock_instances where name='wait/synch/sxlock/innodb/hash_table_locks'")
	r.Add([]string{"rules.page-table-locks"}, "`performance_schema.rwlock_instances` で `hash_table_locks` の数を数える", "16", locks, locks == "16")
}

func checkOpenFiles(m *mysql.Server, r *report.Report, s *mysql.Session) {
	data, redo := map[string]bool{}, false
	for _, f := range openFiles(m) {
		if !strings.HasPrefix(f.path, mysql.DataDir) {
			continue
		}
		if strings.HasSuffix(f.path, ".ibd") || strings.HasSuffix(f.path, ".dblwr") || strings.HasSuffix(f.path, "ibdata1") {
			data[path.Base(f.path)] = f.direct
		}
		if strings.Contains(f.path, "#ib_redo") {
			redo = redo || f.direct
		}
	}
	names := slices.Sorted(maps.Keys(data))
	r.Add([]string{"rules.open-direct#statement"},
		"mysqld が開いているファイルのフラグを `/proc/1/fdinfo` で読む", "どのファイルにも O_DIRECT が付く",
		join(names, func(name string) string { return quoted(name) + choose(data[name], " あり", " なし") })+
			fmt.Sprintf(" (比較のため、redo ログのファイルは %s)", choose(redo, "あり", "なし")),
		len(data) >= 4 && !slices.ContainsFunc(names, func(name string) bool { return !data[name] }))
	aio, used := s.One("select @@innodb_use_native_aio"), mysql.Atoi(m.Shell("cat /proc/sys/fs/aio-nr"))
	r.Add([]string{"rules.async-io-by-os#rows.Linux"}, "`innodb_use_native_aio` と、カーネルの非同期 I/O の枠の使用数 (`/proc/sys/fs/aio-nr`) を読む",
		"1、使用数は 0 より大きい", fmt.Sprintf("%s、%d", aio, used), aio == "1" && used > 0)
}

func checkThreads(m *mysql.Server, r *report.Report, s *mysql.Session) {
	cpus := mysql.Atoi(m.Shell("nproc"))
	want := min(max(cpus/2, 4), 64)
	readers := s.Int("select count(*) from performance_schema.threads where name='thread/innodb/io_read_thread'")
	r.Add([]string{"rules.io-threads#rows.読み込みのスレッド"},
		"`performance_schema.threads` の `io_read_thread` を数える (使えるのはこのマシンの CPU の数だけなので、下限の 4 と上限の 64 は確かめていない)",
		fmt.Sprintf("CPU が %d なので %d", cpus, want), itoa(readers), readers == want)
	writers := s.One("select count(*) from performance_schema.threads where name='thread/innodb/io_write_thread'")
	r.Add([]string{"rules.io-threads#rows.書き込みのスレッド"}, "`performance_schema.threads` の `io_write_thread` を数える", "4", writers, writers == "4")
}

// sizedFile は、ファイルの名前とバイト数
type sizedFile struct {
	name string
	size int
}

// dblwrFiles は、データディレクトリの二重書き込みファイルを名前の順に返す
func dblwrFiles(m *mysql.Server) []sizedFile {
	var files []sizedFile
	for line := range strings.Lines(m.Shell(fmt.Sprintf("cd %s && stat -c '%%n %%s' *.dblwr", mysql.DataDir))) {
		name, size, _ := strings.Cut(line, " ")
		files = append(files, sizedFile{name, mysql.Atoi(size)})
	}
	slices.SortFunc(files, func(a, b sizedFile) int { return cmp.Compare(a.name, b.name) })
	return files
}

func checkDoublewriteFiles(m *mysql.Server, r *report.Report) {
	files := dblwrFiles(m)
	names, sizes := make([]string, len(files)), map[string]int{}
	for i, f := range files {
		names[i], sizes[f.name] = f.name, f.size
	}
	shown := join(files, func(f sizedFile) string { return fmt.Sprintf("`%s` %d MiB", f.name, f.size>>20) })
	r.Add([]string{"rules.dblwr-file-names"},
		"データディレクトリの `*.dblwr` を並べる", "この 2 つだけ", join(names, same), slices.Equal(names, []string{listFile, lruFile}))
	r.Add([]string{"rules.dblwr-file-size#rows.フラッシュリスト用"}, fmt.Sprintf("`%s` の大きさを読む", listFile), "4 MiB", shown, sizes[listFile] == 4<<20)
	r.Add([]string{"rules.dblwr-file-size#rows.LRU 用"}, fmt.Sprintf("`%s` の大きさを読む", lruFile), "12 MiB", shown, sizes[lruFile] == 12<<20)
}

func checkDoublewriteSizes(m *mysql.Server, r *report.Report) {
	add := func(items []string, operation, expected string, list int, files []sizedFile) {
		want := []sizedFile{{listFile, list * pageSize}, {lruFile, (list + 512) * pageSize}}
		r.Add(items, operation, fmt.Sprintf("%s%d、LRU 用は %d", expected, want[0].size, want[1].size),
			join(files, func(f sizedFile) string { return itoa(f.size) }), slices.Equal(files, want))
	}
	s := m.Restart(mysql.Conf{"innodb_doublewrite_pages": "32"})
	small := dblwrFiles(m)
	s.Close()
	add([]string{"rules.dblwr-file-size"}, "`innodb_doublewrite_pages` を 32 にして起動し直し、2 つのファイルの大きさを読む", "", 32*2, small)
	s = m.Restart(mysql.Conf{"innodb_buffer_pool_size": "1G", "innodb_buffer_pool_instances": "4"})
	many := dblwrFiles(m)
	cleaners := s.One("select count(*) from performance_schema.threads where name like '%page_flush%'")
	s.Close()
	add([]string{"rules.dblwr-segments"}, "バッファプールを 1 GiB、4 インスタンスにして起動し、2 つのファイルの大きさから区画の数を出す",
		"区画は 8 (ファイルごとに 4) なので ", 4*128, many)
	r.Add([]string{"rules.cleaner-threads"},
		"同じ 4 インスタンスの構成で、`performance_schema.threads` のページクリーナーのスレッドを数える", "4", cleaners, cleaners == "4")
}
