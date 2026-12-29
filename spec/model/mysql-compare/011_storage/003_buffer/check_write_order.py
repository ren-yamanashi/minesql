"""redo ログ、二重書き込みファイル、データファイルへの書き込みの順序と中身を比べる。"""

import re
import struct
import time
from collections import Counter, namedtuple

import mysql_server as m
import pool as p
from check_page_cleaner import KEEP_DIRTY, be_active, free, scan_from_tail
from check_settings import DIRECT
from report import add

Event = namedtuple("Event", "thread op file bytes start end")
LIST_FILE, LRU_FILE = "#ib_16384_0.dblwr", "#ib_16384_1.dblwr"
# コミットでは redo ログを同期しない。同期が起きれば、ページを書く処理が求めたもの
LAZY_REDO = dict(innodb_flush_log_at_trx_commit=0, innodb_flush_log_at_timeout=2700)


def watch(s):
    s.q("update performance_schema.setup_instruments set enabled='YES', timed='YES' where name like 'wait/io/file/innodb/%'; "
        "update performance_schema.setup_consumers set enabled='YES' where name like 'events_waits%'")


def clear(s):
    s.q("truncate table performance_schema.events_waits_history_long")


def events(s):
    rows = s.q("select substring_index(t.name,'/',-1), w.operation, substring_index(w.object_name,'/',-1), "
               "ifnull(w.number_of_bytes,0), w.timer_start, w.timer_end from performance_schema.events_waits_history_long w "
               "join performance_schema.threads t using (thread_id) where w.event_name like 'wait/io/file/innodb/%' order by w.timer_start")
    return [Event(r[0], r[1], r[2], int(r[3]), int(r[4]), int(r[5])) for r in rows]


def update(s, leaves):
    letter = chr(97 + int(time.time()) % 26)
    for i in range(0, len(leaves), 200):
        s.q(";".join(f"update cmp.big set v=repeat('{letter}', {p.ROW_BYTES}) where id={x.read_id}" for x in leaves[i:i + 200]))


def lsn(s, key):
    return m.status(s, f"Innodb_redo_log_{key}_lsn")


def dblwr_pages(name):
    """二重書き込みファイルの枠ごとの (番号, スペース ID, ページ番号, ページ)。"""
    raw = m.docker("exec", m.CONTAINER, "cat", f"{m.DATADIR}/{name}", binary=True)
    pages = [raw[i:i + p.PAGE] for i in range(0, len(raw), p.PAGE)]
    return [(i, struct.unpack(">I", x[34:38])[0], struct.unpack(">I", x[4:8])[0], x) for i, x in enumerate(pages)]


def data_page(no):
    return m.docker("exec", m.CONTAINER, "bash", "-c",
                    f"tail -c +{no * p.PAGE + 1} {m.DATADIR}/cmp/big.ibd | head -c {p.PAGE}", binary=True)


def order(found, dblwr):
    """redo ログの同期、二重書き込み、データファイルの書き込みと同期の、それぞれ最初の時刻を返す。"""
    writes = [e for e in found if e.op == "write" and e.file == "big.ibd"]
    copy = next(e for e in found if e.op == "write" and e.file == dblwr)
    redo = next((e for e in found if e.op == "sync" and e.file.startswith("#ib_redo")), None)
    synced = next((e for e in found if e.op == "sync" and e.file == "big.ibd" and e.start > writes[0].end), None)
    return redo, copy, writes, synced


def copies_first(found, dblwr):
    """データファイルに書いたどのページについても、先に書き終えた写しの数が足りているかを調べる。"""
    copies = [e for e in found if e.op == "write" and e.file == dblwr]
    pages = [e for e in found if e.op == "write" and e.file.endswith(".ibd") or e.op == "write" and e.file.startswith("undo_")]
    return all(sum(c.bytes for c in copies if c.end <= e.start) // p.PAGE > i for i, e in enumerate(pages)), len(pages)


def ms(e, base):
    return f"{(e.start - base) / 1e9:.2f}〜{(e.end - base) / 1e9:.2f} ミリ秒" if e else "なし"


def check_flush_list(space, leaves):
    s = m.restart(**LAZY_REDO, innodb_io_capacity=300, innodb_io_capacity_max=300, innodb_idle_flush_pct=0, innodb_max_dirty_pages_pct_lwm=0)
    time.sleep(5)
    watch(s)
    clear(s)
    # 周の途中で redo ログが同期されるとその周の前後を比べられないので、1 つの文で変えて直後に読む
    part = leaves[3000:3300]
    s.q(f"update cmp.big set v=repeat('{chr(97 + int(time.time()) % 26)}', {p.ROW_BYTES}) where id between {part[0].first_id} and {part[-1].read_id}")
    newest = max(b.newest for b in p.lru(s) if b.space == space and b.oldest)
    synced_before = lsn(s, "flushed_to_disk")
    time.sleep(3)
    s.q("set global innodb_idle_flush_pct=100")
    time.sleep(3)
    s.q("set global innodb_idle_flush_pct=0")
    found = events(s)
    redo, copy, writes, synced = order(found, LIST_FILE)
    base, copied = redo.start if redo else copy.start, copies_first(found, LIST_FILE)
    add(["rules.wal-before-page", "relations.cleaner-redo", "flows.write-page#steps.sync-redo", "responsibilities.flush#notes.1"],
        "コミットで redo ログを同期しない設定 (`innodb_flush_log_at_trx_commit` = 0) で 300 ページを UPDATE し、ページクリーナーに書き出させて、"
        "`events_waits_history_long` でファイルの読み書きの時刻を、`Innodb_redo_log_flushed_to_disk_lsn` で同期した位置を読む",
        "UPDATE の直後は同期した位置 < ページの最新の変更の LSN。redo ログの同期が、最初のページの書き込みより先に終わる",
        f"UPDATE の直後は {synced_before} < {newest}、書き出しのあとは {lsn(s, 'flushed_to_disk')}。redo ログの同期 {ms(redo, base)}、二重書き込みファイル {ms(copy, base)}、"
        f"データファイル {ms(writes[0], base)}",
        redo is not None and synced_before < newest <= lsn(s, "flushed_to_disk") and redo.end <= copy.start and redo.end <= writes[0].start)
    add(["flows.write-page#steps.write-copy", "flows.write-page#steps.write-data", "relations.doublewrite-tablespace", "rules.all-through-doublewrite"],
        "同じ記録で、データファイルと undo のファイルへの書き込みごとに、それより前に終わった二重書き込みファイルへの書き込みのページ数を数える",
        "どの書き込みの前にも、そのページまでの数の写しが書き終わっている",
        f"{copied[1]} ページの書き込みのすべてで{'成り立つ' if copied[0] else 'は成り立たない'}。最初の書き込みは二重書き込みファイル {ms(copy, base)}、"
        f"データファイル {ms(writes[0], base)}", copied[0])
    sizes = [e.bytes // p.PAGE for e in found if e.op == "write" and e.file == LIST_FILE]
    add(["flows.batch-write#steps.write-copies", "flows.batch-write#steps.is-direct"],
        "同じ記録で、二重書き込みファイルへの 1 回の書き込みのページ数と、そのファイルの同期の回数を読む "
        "(既定の `innodb_flush_method` = O_DIRECT)",
        "満杯の 128 ページか、区切りまでの残りのページ数で書く。O_DIRECT が使えるので同期しない",
        f"書き込みは {sizes} ページ、同期は {sum(e.op == 'sync' and e.file == LIST_FILE for e in found)} 回",
        max(sizes) == 128 and not any(e.op == "sync" and e.file == LIST_FILE for e in found))
    add("rules.sync-after-write", "同じ記録で、データファイルの書き込みのあとの同期を読む", "同期がある",
        f"データファイルへの {len(writes)} ページの書き込みのあと、同期 {ms(synced, base)}", synced is not None)
    add("rules.async-io",
        "同じ記録で、データファイルへ書き込みを出したスレッドと、書き込みが終わったあとの同期をしたスレッドの名前を読む",
        "書き込みを出すのはページクリーナー、完了後の処理は書き込み用の I/O スレッド",
        f"出したのは {Counter(e.thread for e in writes).most_common(1)[0][0]}、同期は {synced.thread if synced else 'なし'}",
        writes[0].thread == "page_flush_coordinator_thread" and synced is not None and synced.thread == "io_write_thread")
    changed = {b.page for b in p.lru(s) if b.space == space}
    slots = [x for x in dblwr_pages(LIST_FILE) if x[1] == space and x[2] in changed]
    same = sum(data_page(no) == raw for _, _, no, raw in slots[:20])
    add("responsibilities.doublewrite",
        f"書き出しのあとに `{LIST_FILE}` を読み、入っているページのうち 20 ページをデータファイルの同じページとバイト単位で比べる",
        "20 ページとも同じ", f"{same} ページが同じ", same == 20)
    used = {e.file for e in found if e.op == "write" and e.file.endswith(".dblwr")}
    s.close()
    return used


def check_single_and_lru(space, leaves):
    s = m.restart(**KEEP_DIRTY, **LAZY_REDO)
    watch(s)
    s.q(f"update cmp.big set v=repeat('{chr(97 + int(time.time()) % 26)}', {p.ROW_BYTES}) where id < 27000")
    time.sleep(12)
    at = 10000
    while (n := free(s)) > 0:
        p.read_ids(s, "big", [x.read_id for x in leaves[at:at + n]])
        at += n
    single = []
    for i in range(3000):
        if i % 300 == 0:
            scan_from_tail(s, leaves[at])
            at += 1
        clear(s)
        p.read_ids(s, "big", [leaves[at].read_id])
        at += 1
        single = [e for e in events(s) if e.thread == "one_connection" and e.file in (LRU_FILE, "big.ibd", "undo_001", "undo_002")]
        if any(e.file == LRU_FILE for e in single):
            break
    time.sleep(1)
    slots = [x for x in dblwr_pages(LRU_FILE) if x[1] == space]
    names = [(e.op, e.file) for e in single]
    copy = next(i for i, e in enumerate(single) if e.file == LRU_FILE)
    write = next((i for i, e in enumerate(single) if e.op == "write" and e.file != LRU_FILE), -1)
    shown = " → ".join(f"{op} `{name}`" for op, name in names)
    add(["flows.single-page-flush#steps.write-copy", "flows.single-page-flush#steps.write-page"],
        "LRU リストの末尾の 100 ブロックがダーティーなときに 1 ページを読み、読んだ接続のスレッドが行ったファイルの読み書きを順に読む",
        f"同じスレッドが `{LRU_FILE}` に書いてから、データファイルに書く", shown, 0 <= copy < write)
    add("flows.single-page-flush#steps.is-direct",
        "同じ記録で、二重書き込みファイルの同期を探す", f"O_DIRECT が使えるので、`{LRU_FILE}` の同期はない",
        f"{shown}。`{LRU_FILE}` の同期は {sum(x == ('sync', LRU_FILE) for x in names)} 回", ("write", LRU_FILE) in names and ("sync", LRU_FILE) not in names)
    region = sorted(i for i, *_ in slots if i >= 256)
    add("rules.dblwr-single-slots",
        f"単一ページフラッシュのあとに `{LRU_FILE}` を読み、`cmp.big` のページが入った枠の番号 (0 から数える) を調べる",
        "まとめ書きの 256 枠 (0〜255) の後ろ (256〜767) にもページがある",
        f"256 以降の枠に {len(region)} ページ" + (f" (枠 {region[0]}〜{region[-1]})" if region else ""), bool(region) and region[-1] < 768)
    batch, names = set(), ("buffer_LRU_batch_flush_total_pages", "buffer_flush_adaptive_total_pages",
                           "buffer_flush_background_total_pages", "buffer_flush_sync_total_pages")
    while not batch and at < len(leaves):
        be_active(s)
        scan_from_tail(s, leaves[at])
        at += 1
        before = m.metrics(s, *names)
        clear(s)
        p.read_ids(s, "big", [x.read_id for x in leaves[at:at + 100]])
        at += 100
        time.sleep(0.2)
        found, after = events(s), m.metrics(s, *names)
        lru, *others = [after[n] - before[n] for n in names]
        if lru and not any(others):
            batch = {e.file for e in found if e.op == "write" and e.file.endswith(".dblwr") and e.thread != "one_connection"}
    s.close()
    return batch


def check_fsync_method(leaves):
    s = m.restart(innodb_flush_method="fsync", innodb_io_capacity=300, innodb_io_capacity_max=300)
    watch(s)
    clear(s)
    update(s, leaves[3000:3100])
    time.sleep(3)
    found = [e for e in events(s) if e.file == LIST_FILE]
    links = dict(re.findall(r"(\d+) -> (\S+)", m.shell("ls -l /proc/1/fd")))
    flags = dict(re.findall(r"fdinfo/(\d+):flags:\s+(\d+)", m.shell("grep flags /proc/1/fdinfo/*")))
    direct = [path for fd, path in links.items() if path.endswith((".ibd", ".dblwr")) and int(flags.get(fd, "0"), 8) & DIRECT]
    add(["rules.open-direct#exceptions.1", "flows.batch-write#steps.sync-copies"],
        "O_DIRECT を使わない設定 (`innodb_flush_method` = fsync) で起動し、開いたファイルのフラグと、二重書き込みファイルの書き込みと同期を読む "
        "(O_DIRECT で開けないファイルシステムでの動きは確かめていない)",
        "O_DIRECT の付いたファイルがなく、書き込みのあとに同期がある",
        f"O_DIRECT の付いたファイル {len(direct)}、`{LIST_FILE}` は書き込み {sum(e.op == 'write' for e in found)} 回、同期 {sum(e.op == 'sync' for e in found)} 回",
        not direct and any(e.op == "sync" for e in found))
    s.close()


def run():
    s = m.restart()
    space, leaves = p.space_id(s, "big"), p.leaves("big", 21000)
    use = s.one("select @@innodb_use_fdatasync")
    add("rules.sync-method", "`innodb_use_fdatasync` の既定値を読む", "1", use, use == "1")
    s.close()
    by_list = check_flush_list(space, leaves)
    by_lru = check_single_and_lru(space, leaves)
    add(["rules.dblwr-files", "elements.buffer.doublewrite.file"],
        "フラッシュリストからの書き出しだけが起きる間と、LRU リストの末尾からの書き出しだけが起きる間に、書き込まれた二重書き込みファイルの名前を読む",
        f"フラッシュリストからは `{LIST_FILE}`、LRU リストの末尾からは `{LRU_FILE}`",
        f"フラッシュリストからは {sorted(by_list)}、LRU リストの末尾からは {sorted(by_lru)}", by_list == {LIST_FILE} and by_lru == {LRU_FILE})
    check_fsync_method(leaves)
