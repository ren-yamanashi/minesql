package buffer

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/mysql"
	"github.com/ren-yamanashi/minesql/spec/model/mysql-compare/report"
)

// checkSettings は、設定の既定値、ファイル、スレッド、ブロックの数を比べる
func checkSettings(m *mysql.Server, r *report.Report) {
	s := m.Restart(mysql.Conf{"innodb_buffer_pool_load_at_startup": "-"})
	checkDefaults(r, s)
	checkBlocks(r, s)
	checkPageCounts(m, r, s)
	checkRequests(m, r, s)
	checkNames(r, s)
	checkOpenFiles(m, r, s)
	checkThreads(m, r, s)
	checkDoublewriteFiles(m, r)
	s.Close()
	checkDoublewriteSizes(m, r)
	checkRuntimeChanges(m, r)
	checkOptimizer(m, r)
}

func checkDefaults(r *report.Report, s *mysql.Session) {
	for _, x := range []struct {
		items, names, want []string
	}{
		{[]string{"rules.cleaner-config#rows.I/O 容量"}, []string{"innodb_io_capacity"}, []string{"10000"}},
		{[]string{"rules.cleaner-config#rows.ダーティーページ率の下限"}, []string{"innodb_max_dirty_pages_pct_lwm"}, []string{"10.000000"}},
		{[]string{"rules.cleaner-config#rows.ダーティーページ率の上限"}, []string{"innodb_max_dirty_pages_pct"}, []string{"90.000000"}},
		{
			[]string{"rules.cleaner-config#rows.適応型フラッシュを使うか", "rules.cleaner-config#rows.redo ログの量の下限"},
			[]string{"innodb_adaptive_flushing", "innodb_adaptive_flushing_lwm"}, []string{"1", "10"},
		},
		{
			[]string{"rules.cleaner-config#rows.平均を取る周の数", "rules.cleaner-config#rows.サーバーに処理がないときの書き出しの割合"},
			[]string{"innodb_flushing_avg_loops", "innodb_idle_flush_pct"}, []string{"30", "100"},
		},
		{[]string{"rules.cleaner-config#rows.同期フラッシュで上限を無視するか"}, []string{"innodb_flush_sync"}, []string{"1"}},
		{
			[]string{"rules.dump-enabled"},
			[]string{"innodb_buffer_pool_dump_at_shutdown", "innodb_buffer_pool_load_at_startup"}, []string{"1", "1"},
		},
		{
			[]string{"rules.dblwr-config#rows", "rules.dblwr-segment-pages"},
			[]string{"innodb_doublewrite_pages", "innodb_doublewrite_files", "innodb_doublewrite_dir"}, []string{"128", "2", "NULL"},
		},
		{[]string{"responsibilities.no-neighbor-flush#notes.1"}, []string{"innodb_flush_neighbors"}, []string{"0"}},
		{
			[]string{"rationales.fixed-configuration#notes.1"},
			[]string{"innodb_adaptive_hash_index", "innodb_change_buffering", "innodb_random_read_ahead", "innodb_flush_neighbors"},
			[]string{"0", "none", "0", "0"},
		},
		{
			[]string{"rationales.fixed-configuration#claim"},
			[]string{"innodb_buffer_pool_size", "innodb_buffer_pool_instances"}, []string{itoa(128 << 20), "1"},
		},
	} {
		got := make([]string, len(x.names))
		for i, name := range x.names {
			got[i] = s.One("select @@global." + name)
		}
		r.Add(x.items, "設定を変えずに起動し、"+join(x.names, quoted)+" を読む", join(x.want, same), join(got, same), slices.Equal(got, x.want))
	}
}

func checkRequests(m *mysql.Server, r *report.Report, s *mysql.Session) {
	// 同じ親ページの別のリーフを先に読み、1 回目の読み込みを対象のリーフ 1 ページだけにする
	pages := leaves(m, "big", allLeaves)
	read(s, "big", pages[5000])
	readCount := func() int {
		start := s.Status("Innodb_buffer_pool_reads")
		read(s, "big", pages[5010])
		return s.Status("Innodb_buffer_pool_reads") - start
	}
	first, second := readCount(), readCount()
	r.Add([]string{"responsibilities.provide-page#cases.1", "responsibilities.provide-page#cases.2"},
		"バッファプールにないリーフページの行を 2 回続けて読み、`Innodb_buffer_pool_reads` の増分を読む", "1 回目は 1、2 回目は 0",
		fmt.Sprintf("1 回目は %d、2 回目は %d", first, second), first == 1 && second == 0)
}

func checkNames(r *report.Report, s *mysql.Session) {
	found := set[string]{}
	for _, row := range s.Query("select variable_name from performance_schema.global_variables where variable_name like 'innodb%'") {
		found[row[0]] = true
	}
	for _, x := range []struct{ item, names string }{
		{"rules.io-config", "innodb_flush_method innodb_use_fdatasync innodb_use_native_aio innodb_read_io_threads innodb_write_io_threads"},
		{"rules.lru-config", "innodb_old_blocks_pct innodb_old_blocks_time innodb_lru_scan_depth"},
		{"rules.dblwr-config#name", "innodb_doublewrite_pages innodb_doublewrite_files innodb_doublewrite_dir"},
		{"rules.dump-config", "innodb_buffer_pool_dump_pct innodb_buffer_pool_filename"},
	} {
		names := strings.Fields(x.names)
		n := count(names, func(name string) bool { return found[name] })
		r.Add([]string{x.item}, "`performance_schema.global_variables` で、"+join(names, quoted)+" を探す",
			fmt.Sprintf("%d つともある", len(names)), fmt.Sprintf("%d つある", n), n == len(names))
	}
	version, hasLocks := s.One("select version()"), found["innodb_page_hash_locks"]
	r.Add([]string{"rules.page-table-locks"},
		"デバッグ版ではない MySQL で `innodb_page_hash_locks` を探す (デバッグ版で変えられることは確かめていない)", "通常の版にはない",
		fmt.Sprintf("%s では%s", version, choose(hasLocks, "ある", "ない")), !hasLocks)
}

func checkRuntimeChanges(m *mysql.Server, r *report.Report) {
	s := m.Restart(mysql.Conf{"innodb_io_capacity": "700"})
	ioMax := s.One("select @@innodb_io_capacity_max")
	s.Query("set global innodb_buffer_pool_size=256*1024*1024")
	mysql.WaitUntil("the resize of the buffer pool", 30*time.Second, 200*time.Millisecond, func() bool {
		return strings.Contains(s.One("select variable_value from performance_schema.global_status where variable_name='Innodb_buffer_pool_resize_status'"), "Completed")
	})
	size := s.Int("select pool_size from " + poolStats)
	r.Add([]string{"rules.size-from-config", "responsibilities.no-resize"},
		"`SET GLOBAL innodb_buffer_pool_size` で 128 MiB から 256 MiB に変え、`POOL_SIZE` を読む",
		"起動し直さずに、ブロックの数が約 2 倍になる", itoa(size), 16000 < size && size <= 16384)
	r.Add([]string{"rules.cleaner-config#rows.I/O 容量の上限"}, "`innodb_io_capacity` だけを 700 にして起動し、`innodb_io_capacity_max` を読む", "1400", ioMax, ioMax == "1400")
	const doublewrite = "select @@innodb_doublewrite"
	modes := []string{s.One(doublewrite)}
	for _, mode := range []string{"DETECT_ONLY", "DETECT_AND_RECOVER"} {
		s.Query(fmt.Sprintf("set global innodb_doublewrite='%s'", mode))
		modes = append(modes, s.One(doublewrite))
	}
	s.Close()
	s = m.Restart(mysql.Conf{"innodb_doublewrite": "OFF"})
	modes = append(modes, s.One(doublewrite))
	s.Close()
	r.Add([]string{"rules.dblwr-always-on"},
		"既定の値を読み、`innodb_doublewrite` に DETECT_ONLY、DETECT_AND_RECOVER を SET し、OFF は設定ファイルに書いて起動する",
		"4 つとも受け付ける", join(modes, same), slices.Equal(modes, []string{"ON", "DETECT_ONLY", "DETECT_AND_RECOVER", "OFF"}))
}

var queryCost = regexp.MustCompile(`"query_cost": "([\d.]+)"`)

func checkOptimizer(m *mysql.Server, r *report.Report) {
	s := m.Restart(nil)
	s.Query("analyze table cmp.small")
	s.Close()
	s = m.Restart(nil)
	const scan = "explain format=json select sum(length(v)) from cmp.small"
	space := spaceID(s, "small")
	s.Query(scan)
	estimate := func() (cached int, cost float64) {
		cached = s.Int(fmt.Sprintf("select ifnull(sum(n_cached_pages), 0) from information_schema.innodb_cached_indexes where space_id=%d", space))
		found := queryCost.FindStringSubmatch(s.One(scan))
		if found == nil {
			mysql.Fail("EXPLAIN shows no query_cost")
		}
		cost, err := strconv.ParseFloat(found[1], 64)
		if err != nil {
			mysql.Fail("read query_cost: %w", err)
		}
		return cached, cost
	}
	cached1, cost1 := estimate()
	s.Query("select sum(length(v)) from cmp.small")
	cached2, cost2 := estimate()
	s.Close()
	r.Add([]string{"responsibilities.page-count", "relations.optimizer-count"},
		"`ANALYZE TABLE` のあとに起動し直し、`cmp.small` の全件走査の見積もりコスト (`EXPLAIN FORMAT=JSON` の `query_cost`) を、テーブルを読む前と、全ページを読んだあとで比べる",
		"ページが増えると、見積もりコストが下がる",
		fmt.Sprintf("`N_CACHED_PAGES` が %d のとき %g、%d のとき %g", cached1, cost1, cached2, cost2), cached1 < cached2 && cost1 > cost2)
}
