"""設定の既定値、ファイル、スレッド、ブロックの数を比べる。"""

import re
import time

import mysql_server as m
import pool as p
from report import add

DIRECT = 0o200000 if m.docker("version", "--format", "{{.Server.Arch}}").strip() == "arm64" else 0o40000


def variables(s, *names):
    return [s.one(f"select @@global.{n}") for n in names]


def compare_defaults(s):
    for items, names, want in (
            ("rules.cleaner-config#rows.I/O 容量", ["innodb_io_capacity"], ["10000"]),
            ("rules.cleaner-config#rows.ダーティーページ率の下限",
             ["innodb_max_dirty_pages_pct_lwm"], ["10.000000"]),
            ("rules.cleaner-config#rows.ダーティーページ率の上限", ["innodb_max_dirty_pages_pct"], ["90.000000"]),
            (["rules.cleaner-config#rows.適応型フラッシュを使うか", "rules.cleaner-config#rows.redo ログの量の下限"],
             ["innodb_adaptive_flushing", "innodb_adaptive_flushing_lwm"], ["1", "10"]),
            (["rules.cleaner-config#rows.平均を取る周の数", "rules.cleaner-config#rows.サーバーに処理がないときの書き出しの割合"],
             ["innodb_flushing_avg_loops", "innodb_idle_flush_pct"], ["30", "100"]),
            ("rules.cleaner-config#rows.同期フラッシュで上限を無視するか", ["innodb_flush_sync"], ["1"]),
            ("rules.dump-enabled",
             ["innodb_buffer_pool_dump_at_shutdown", "innodb_buffer_pool_load_at_startup"], ["1", "1"]),
            (["rules.dblwr-config#rows", "rules.dblwr-segment-pages"],
             ["innodb_doublewrite_pages", "innodb_doublewrite_files", "innodb_doublewrite_dir"], ["128", "2", "NULL"]),
            ("responsibilities.no-neighbor-flush#notes.1", ["innodb_flush_neighbors"], ["0"]),
            ("rationales.fixed-configuration#notes.1",
             ["innodb_adaptive_hash_index", "innodb_change_buffering", "innodb_random_read_ahead", "innodb_flush_neighbors"],
             ["0", "none", "0", "0"]),
            ("rationales.fixed-configuration#claim",
             ["innodb_buffer_pool_size", "innodb_buffer_pool_instances"], [str(128 << 20), "1"])):
        got = variables(s, *names)
        add(items, "設定を変えずに起動し、" + "、".join(f"`{n}`" for n in names) + " を読む",
            "、".join(want), "、".join(got), got == want)


def compare_blocks(s):
    size = int(s.one("select pool_size from information_schema.innodb_buffer_pool_stats"))
    states = "select page_state, count(*) from information_schema.innodb_buffer_page group by page_state"
    lengths = "select free_buffers, database_pages from information_schema.innodb_buffer_pool_stats"
    s.q(states)
    time.sleep(1)
    rows, (free, in_lru) = s.q(states), s.q(lengths)[0]
    total = sum(int(n) for _, n in rows)
    add("rules.block-count",
        "`INNODB_BUFFER_POOL_STATS.POOL_SIZE` と `INNODB_BUFFER_PAGE` の行数を読む",
        "128 MiB / 16 KB = 8192。MySQL では、確保した領域の先頭の番地によって 1 つ少ない 8191",
        f"POOL_SIZE = {size}、INNODB_BUFFER_PAGE は {total} 行 (状態変数 `Innodb_buffer_pool_pages_total` は "
        f"{m.status(s, 'Innodb_buffer_pool_pages_total')})", size == total and size in (8191, 8192))
    twice = s.q("select space, page_number, count(*) n from information_schema.innodb_buffer_page "
                "where page_state='FILE_PAGE' group by 1, 2 having n > 1")
    used = m.status(s, "Innodb_buffer_pool_pages_data") + m.status(s, "Innodb_buffer_pool_pages_free")
    add("rules.one-page-per-block",
        "`INNODB_BUFFER_PAGE` で、同じページ ID が 2 つ以上のブロックにあるかを調べる",
        "0 件", f"{len(twice)} 件 (ページが入ったブロックと空きの合計 {used})", not twice)
    add(["rules.block-state#rows.空", "rules.block-state#rows.ページが入っている", "relations.free-block", "relations.lru-block"],
        "`INNODB_BUFFER_PAGE.PAGE_STATE` の種類ごとの数を、フリーリストと LRU リストの長さと比べる",
        "NOT_USED の数 = フリーリストの長さ、FILE_PAGE の数 = LRU リストの長さ",
        "、".join(f"{a} {b}" for a, b in rows) + f"。フリーリスト {free}、LRU リスト {in_lru}。使う準備ができた状態のブロックは 0 件だった",
        dict(rows) == {"NOT_USED": free, "FILE_PAGE": in_lru})


def compare_page_counts(s):
    space = p.space_id(s, "big")
    s.q("select sum(length(v)) from cmp.big where id between 1000 and 4000")
    leaves = {x.page for x in p.leaves("big", 21000)}
    time.sleep(1)
    cached = s.one("select sum(c.n_cached_pages) from information_schema.innodb_cached_indexes c "
                   f"where c.space_id={space}")
    pages = {int(r[0]) for r in s.q("select page_number from information_schema.innodb_buffer_page "
                                    f"where space={space} and index_name='PRIMARY'")}
    add("elements.buffer.pageCount",
        "`INNODB_CACHED_INDEXES.N_CACHED_PAGES` を、`INNODB_BUFFER_PAGE` にあるそのインデックスのリーフページの数と比べる",
        f"{len(pages & leaves)}", f"{cached} (リーフでないページは、ほかに {len(pages - leaves)} ページある)",
        int(cached) == len(pages & leaves) < len(pages))
    locks = s.one("select count(*) from performance_schema.rwlock_instances where name='wait/synch/sxlock/innodb/hash_table_locks'")
    add("rules.page-table-locks", "`performance_schema.rwlock_instances` で `hash_table_locks` の数を数える", "16", locks, locks == "16")


def compare_optimizer():
    s = m.restart()
    s.q("analyze table cmp.small")
    s.close()
    s = m.restart()
    costs, counts = [], []
    scan = "explain format=json select sum(length(v)) from cmp.small"
    space = p.space_id(s, "small")
    s.q(scan)
    for _ in range(2):
        counts.append(int(s.q("select ifnull(sum(n_cached_pages), 0) from information_schema.innodb_cached_indexes "
                              f"where space_id={space}")[0][0]))
        costs.append(float(re.search(r'"query_cost": "([\d.]+)"', s.one(scan)).group(1)))
        s.q("select sum(length(v)) from cmp.small")
    s.close()
    add(["responsibilities.page-count", "relations.optimizer-count"],
        "`ANALYZE TABLE` のあとに起動し直し、`cmp.small` の全件走査の見積もりコスト (`EXPLAIN FORMAT=JSON` の `query_cost`) を、テーブルを読む前と、全ページを読んだあとで比べる",
        "ページが増えると、見積もりコストが下がる",
        f"`N_CACHED_PAGES` が {counts[0]} のとき {costs[0]}、{counts[1]} のとき {costs[1]}", counts[0] < counts[1] and costs[0] > costs[1])


def compare_requests(s):
    # 同じ親ページの別のリーフを先に読み、1 回目の読み込みを対象のリーフ 1 ページだけにする
    near, leaf = p.leaves("big", 21000)[5000:5020:10]
    p.read_ids(s, "big", [near.read_id])
    reads = []
    for _ in range(2):
        before = m.status(s, "Innodb_buffer_pool_reads")
        p.read_ids(s, "big", [leaf.read_id])
        reads.append(m.status(s, "Innodb_buffer_pool_reads") - before)
    add(["responsibilities.provide-page#cases.1", "responsibilities.provide-page#cases.2"],
        "バッファプールにないリーフページの行を 2 回続けて読み、`Innodb_buffer_pool_reads` の増分を読む", "1 回目は 1、2 回目は 0",
        f"1 回目は {reads[0]}、2 回目は {reads[1]}", reads == [1, 0])
    found = {r[0] for r in s.q("select variable_name from performance_schema.global_variables where variable_name like 'innodb%'")}
    for items, names in (
            ("rules.io-config", "flush_method use_fdatasync use_native_aio read_io_threads write_io_threads"),
            ("rules.lru-config",
             "old_blocks_pct old_blocks_time lru_scan_depth"),
            ("rules.dblwr-config#name",
             "doublewrite_pages doublewrite_files doublewrite_dir"),
            ("rules.dump-config",
             "buffer_pool_dump_pct buffer_pool_filename")):
        names = ["innodb_" + n for n in names.split()]
        add(items, "`performance_schema.global_variables` で、" + "、".join(f"`{n}`" for n in names) + " を探す",
            f"{len(names)} つともある", f"{sum(n in found for n in names)} つある", found.issuperset(names))
    debug = s.one("select version()"), "innodb_page_hash_locks" in found
    add("rules.page-table-locks",
        "デバッグ版ではない MySQL で `innodb_page_hash_locks` を探す (デバッグ版で変えられることは確かめていない)", "通常の版にはない",
        f"{debug[0]} では{'ある' if debug[1] else 'ない'}", not debug[1])


def dblwr_files():
    lines = m.shell(f"cd {m.DATADIR} && stat -c '%n %s' *.dblwr").split("\n")
    return {n: int(size) for n, size in (x.split() for x in lines if x)}


def compare_doublewrite_files(s):
    files = dblwr_files()
    shown = "、".join(f"`{n}` {size >> 20} MiB" for n, size in files.items())
    add("rules.dblwr-file-names",
        "データディレクトリの `*.dblwr` を並べる", "この 2 つだけ", "、".join(files),
        sorted(files) == ["#ib_16384_0.dblwr", "#ib_16384_1.dblwr"])
    add("rules.dblwr-file-size#rows.フラッシュリスト用", "`#ib_16384_0.dblwr` の大きさを読む", "4 MiB", shown,
        files["#ib_16384_0.dblwr"] == 4 << 20)
    add("rules.dblwr-file-size#rows.LRU 用", "`#ib_16384_1.dblwr` の大きさを読む", "12 MiB", shown,
        files["#ib_16384_1.dblwr"] == 12 << 20)
    s.close()
    s = m.restart(innodb_doublewrite_pages=32)
    small = dblwr_files()
    s.close()
    want = [32 * 2 * p.PAGE, (32 * 2 + 512) * p.PAGE]
    add("rules.dblwr-file-size",
        "`innodb_doublewrite_pages` を 32 にして起動し直し、2 つのファイルの大きさを読む",
        f"{want[0]}、LRU 用は {want[1]}", "、".join(map(str, small.values())), list(small.values()) == want)
    s = m.restart(innodb_buffer_pool_size="1G", innodb_buffer_pool_instances=4)
    many = list(dblwr_files().values())
    cleaners = s.one("select count(*) from performance_schema.threads where name like '%page_flush%'")
    s.close()
    want = [4 * 128 * p.PAGE, (4 * 128 + 512) * p.PAGE]
    add("rules.dblwr-segments",
        "バッファプールを 1 GiB、4 インスタンスにして起動し、2 つのファイルの大きさから区画の数を出す",
        f"区画は 8 (ファイルごとに 4) なので {want[0]}、{want[1]}", "、".join(map(str, many)), many == want)
    add("rules.cleaner-threads",
        "同じ 4 インスタンスの構成で、`performance_schema.threads` のページクリーナーのスレッドを数える", "4", cleaners, cleaners == "4")


def compare_files(s):
    links = dict(re.findall(r"(\d+) -> (\S+)", m.shell("ls -l /proc/1/fd")))
    flags = dict(re.findall(r"fdinfo/(\d+):flags:\s+(\d+)", m.shell("grep flags /proc/1/fdinfo/*")))
    direct = {path: bool(int(flags[fd], 8) & DIRECT) for fd, path in links.items() if path.startswith(m.DATADIR) and fd in flags}
    data = {k.rsplit("/", 1)[1]: v for k, v in direct.items() if k.endswith((".ibd", ".dblwr", "ibdata1"))}
    redo = [v for k, v in direct.items() if "#ib_redo" in k]
    add("rules.open-direct#statement",
        "mysqld が開いているファイルのフラグを `/proc/1/fdinfo` で読む", "どのファイルにも O_DIRECT が付く",
        "、".join(f"`{k}` {'あり' if v else 'なし'}" for k, v in sorted(data.items()))
        + f" (比較のため、redo ログのファイルは {'あり' if any(redo) else 'なし'})", all(data.values()) and len(data) >= 4)
    cpus = int(m.shell("nproc"))
    readers = int(s.one("select count(*) from performance_schema.threads where name='thread/innodb/io_read_thread'"))
    add("rules.io-threads#rows.読み込みのスレッド",
        "`performance_schema.threads` の `io_read_thread` を数える (使えるのはこのマシンの CPU の数だけなので、下限の 4 と上限の 64 は確かめていない)",
        f"CPU が {cpus} なので {min(max(cpus // 2, 4), 64)}", str(readers), readers == min(max(cpus // 2, 4), 64))
    asyncs = s.one("select @@innodb_use_native_aio")
    writers = s.one("select count(*) from performance_schema.threads where name='thread/innodb/io_write_thread'")
    add("rules.io-threads#rows.書き込みのスレッド", "`performance_schema.threads` の `io_write_thread` を数える", "4", writers, writers == "4")
    add("rules.async-io-by-os#rows.Linux", "`innodb_use_native_aio` と、カーネルの非同期 I/O の枠の使用数 (`/proc/sys/fs/aio-nr`) を読む",
        "1、使用数は 0 より大きい", f"{asyncs}、{m.shell('cat /proc/sys/fs/aio-nr').strip()}",
        asyncs == "1" and int(m.shell("cat /proc/sys/fs/aio-nr")) > 0)


def compare_runtime_changes():
    s = m.restart(innodb_io_capacity=700)
    half = s.one("select @@innodb_io_capacity_max")
    s.q("set global innodb_buffer_pool_size=256*1024*1024")
    m.wait_until(lambda: "Completed" in s.one("select variable_value from performance_schema.global_status "
                                              "where variable_name='Innodb_buffer_pool_resize_status'"), 30)
    size = int(s.one("select pool_size from information_schema.innodb_buffer_pool_stats"))
    add(["rules.size-from-config", "responsibilities.no-resize"],
        "`SET GLOBAL innodb_buffer_pool_size` で 128 MiB から 256 MiB に変え、`POOL_SIZE` を読む",
        "起動し直さずに、ブロックの数が約 2 倍になる", str(size), 16000 < size <= 16384)
    add("rules.cleaner-config#rows.I/O 容量の上限", "`innodb_io_capacity` だけを 700 にして起動し、`innodb_io_capacity_max` を読む", "1400", half, half == "1400")
    modes = [s.one("select @@innodb_doublewrite")]
    for mode in ("DETECT_ONLY", "DETECT_AND_RECOVER"):
        s.q(f"set global innodb_doublewrite='{mode}'")
        modes.append(s.one("select @@innodb_doublewrite"))
    s.close()
    s = m.restart(innodb_doublewrite="OFF")
    modes.append(s.one("select @@innodb_doublewrite"))
    s.close()
    add("rules.dblwr-always-on",
        "既定の値を読み、`innodb_doublewrite` に DETECT_ONLY、DETECT_AND_RECOVER を SET し、OFF は設定ファイルに書いて起動する",
        "4 つとも受け付ける", "、".join(modes), modes == ["ON", "DETECT_ONLY", "DETECT_AND_RECOVER", "OFF"])


def run():
    s = m.restart(innodb_buffer_pool_load_at_startup="-")
    compare_defaults(s)
    compare_blocks(s)
    compare_page_counts(s)
    compare_requests(s)
    compare_files(s)
    compare_doublewrite_files(s)
    compare_runtime_changes()
    compare_optimizer()
