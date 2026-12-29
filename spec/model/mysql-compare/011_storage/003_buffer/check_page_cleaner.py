"""LRU リストの末尾がダーティーなときの、空きブロックの取り方とページクリーナーの動きを比べる。"""

import struct
import time

import mysql_server as m
import pool as p
from report import add

NAMES = {"search": "buffer_LRU_get_free_search", "loops": "buffer_LRU_get_free_loops", "waits": "buffer_LRU_get_free_waits",
         "scans": "buffer_LRU_search_num_scan", "scanned": "buffer_LRU_search_scanned", "single": "dblwr_sync_requests",
         "batches": "buffer_LRU_batch_num_scan", "flushed": "buffer_LRU_batch_flush_total_pages",
         "evicted": "buffer_LRU_batch_evict_total_pages"}
# フラッシュリストからの書き出しを抑え、LRU リストの末尾にダーティーページを残す
KEEP_DIRTY = dict(innodb_redo_log_capacity="2G", innodb_io_capacity=100, innodb_io_capacity_max=100, innodb_idle_flush_pct=0,
                  innodb_max_dirty_pages_pct_lwm=0, innodb_adaptive_flushing="OFF", innodb_lru_scan_depth=100,
                  innodb_read_ahead_threshold=0)


def measure(s, action):
    a = m.metrics(s, *NAMES.values())
    action()
    b = m.metrics(s, *NAMES.values())
    return {k: b[v] - a[v] for k, v in NAMES.items()}


def shown(d):
    return "、".join(f"`{NAMES[k]}` {v}" for k, v in d.items() if v)


def free(s):
    return m.status(s, "Innodb_buffer_pool_pages_free")


def scan_from_tail(s, leaf):
    """前の走査が New Sublist で終わると次の走査はそこから続くので、Old Sublist を広げて 1 ページを読み、末尾からに戻す。"""
    s.q("set global innodb_old_blocks_pct=95")
    p.read_ids(s, "big", [leaf.read_id])
    s.q("set global innodb_old_blocks_pct=37")


def be_active(s):
    """1 行を変える。読み取りだけのサーバーでは、ページクリーナーが LRU リストを処理しない。"""
    s.q(f"update cmp.small set v=repeat(if(left(v, 1)='y', 'z', 'y'), {p.ROW_BYTES}) where id=1")


def disk_lsn(page):
    raw = m.docker("exec", m.CONTAINER, "bash", "-c", f"tail -c +{page * p.PAGE + 1} {m.DATADIR}/cmp/big.ibd | head -c 24", binary=True)
    return struct.unpack(">Q", raw[16:24])[0]


def check_free_first(s, leaves):
    p.read_ids(s, "big", [leaves[0].read_id])
    d = measure(s, lambda: p.read_ids(s, "big", [leaves[1].read_id]))
    add("rules.free-block-order#sequence",
        f"フリーリストに {free(s) + 1} ブロックある状態で、バッファプールにないページを 1 つ読み、空きブロックを取る処理の計測値の増分を読む。"
        "空のときの 2 段目と 3 段目は `check_first_try` で比べる",
        "空きブロックの要求が 1 回、LRU リストの走査と単一ページフラッシュは 0 回", shown(d) or "増分なし",
        d["search"] == 1 and d["loops"] == d["scans"] == d["single"] == 0)


def check_first_try(s, space, leaves):
    at = 2
    while (n := free(s)) > 0:
        p.read_ids(s, "big", [x.read_id for x in leaves[at:at + n]])
        at += n
    evicted_clean, evicted_dirty, passed = 0, 0, 0
    for i in range(6000):
        if i % 300 == 0:
            scan_from_tail(s, leaves[at])
            at += 1
        lists = []

        def read_one():
            if evicted_clean < 5:
                lists.append(p.lru(s))
            p.read_ids(s, "big", [leaves[at].read_id])
            if evicted_clean < 5:
                lists.append(p.lru(s))
        d = measure(s, read_one)
        at += 1
        if d["scanned"] >= 100:
            break
        # ページクリーナーのまとめ書きが重なった回は、書き出してから空けたページが混ざるので数えない
        if lists and not d["batches"]:
            before, after = lists[0], {(b.space, b.page) for b in lists[1]}
            gone = [(i, b) for i, b in enumerate(reversed(before)) if (b.space, b.page) not in after]
            evicted_clean += sum(b.oldest == 0 for _, b in gone)
            evicted_dirty += sum(b.oldest > 0 for _, b in gone)
            passed = max([passed] + [sum(b.oldest > 0 for b in before[len(before) - i:]) for i, _ in gone if i])
    add("rules.evictable#rows.3",
        "LRU リストの末尾にダーティーページとクリーンなページが混ざる状態で 1 ページずつ読み、なくなったページの `OLDEST_MODIFICATION` を読む",
        "なくなったのはクリーンなページだけで、それより末尾側のダーティーページは残る",
        f"なくなったクリーンなページ {evicted_clean}、ダーティーなページ {evicted_dirty}。それより末尾側に残ったダーティーページは最大 {passed}",
        evicted_clean > 0 and evicted_dirty == 0 and passed > 0)
    add("rules.free-block-attempts#rows.1 回目",
        "末尾の 100 ブロックがすべてダーティーになるまで読み進め、そのときの 1 ページの読み込みの増分を読む",
        "走査 1 回で 100 ブロック", shown(d), d["scans"] == 1 and d["scanned"] == 100)
    add(["rules.free-block-attempts#notes.1", "flows.request-page#steps.flush-one"],
        "同じ読み込みの増分で、1 ページだけの同期の書き出し (`dblwr_sync_requests`) の回数を読む", "1 回", f"{d['single']} 回", d["single"] == 1)
    return at


def check_batch(s, space, leaves, at):
    """末尾がダーティーなまま読み続け、ページクリーナーが末尾を書き出して空ける様子を見る。"""
    def read_from_tail(count, active=True):
        nonlocal at
        for _ in range(count // 20):
            if active:
                be_active(s)
            scan_from_tail(s, leaves[at])
            p.read_ids(s, "big", [x.read_id for x in leaves[at + 1:at + 20]])
            at += 20
    before = p.lru(s)
    d = {"flushed": 0}
    while not d["flushed"]:
        d = measure(s, lambda: read_from_tail(20))
    time.sleep(1)
    after = {(b.space, b.page) for b in p.lru(s)}
    gone = [b for b in before if b.space == space and b.oldest and (b.space, b.page) not in after]
    sample = gone[:: max(1, len(gone) // 5)][:5]
    same = sum(disk_lsn(b.page) == b.newest for b in sample)
    add(["rules.lru-scan-action#rows.ダーティーなブロック", "relations.cleaner-lru", "flows.cleaner-round#steps.handle-lru"],
        "1 行の UPDATE を挟みながら空きブロックを取り続けてページクリーナーに末尾を書き出させ、なくなったダーティーページのうち 5 つをデータファイルから読む",
        "ダーティーページがバッファプールからなくなり、データファイルのページの LSN が `NEWEST_MODIFICATION` と同じ",
        f"まとめ書きで {d['flushed']} ページを書き出し (単一ページフラッシュは {d['single']} 回)、控えたうちのダーティーな {len(gone)} ページがなくなった。"
        f"データファイルの LSN が同じだったのは {len(sample)} ページのうち {same} ページ", len(gone) > 0 and same == len(sample) > 0)
    started = time.time()
    d = measure(s, lambda: read_from_tail(2000))
    spent = time.time() - started
    add("rules.cleaner-wake",
        f"末尾がダーティーな状態で、20 ページごとに 1 行の UPDATE を挟んで 2000 ページを {spent:.1f} 秒で読み、LRU リストのまとめ書きの回数 (`buffer_LRU_batch_num_scan`) を読む",
        f"1 秒ごとの周だけなら {int(spent) + 1} 回以下なので、それより多い", f"{d['batches']} 回", d["batches"] > int(spent) + 1)
    # 処理があると見なされる間 (最後の更新から 2 周まで) を過ぎてから読む
    time.sleep(5)
    started = time.time()

    def read_only():
        while time.time() - started < 6:
            read_from_tail(200, active=False)
    d = measure(s, read_only)
    spent = time.time() - started
    add("flows.cleaner-round#steps.is-active",
        f"UPDATE をやめて 5 秒待ち、同じ読み取りだけを {spent:.1f} 秒続けて、LRU リストのまとめ書きの回数と、空きブロックがなかった回数 "
        "(`buffer_LRU_get_free_loops`) を読む", "サーバーに処理がない周では LRU リストを処理しないので 0 回。空きブロックがなかった回数は 0 より大きい",
        f"{d['batches']} 回 (空きブロックがなかった回数は {d['loops']}、単一ページフラッシュは {d['single']} 回)", d["batches"] == 0 < d["loops"])


def check_later_tries(leaves):
    s = m.restart(**{**KEEP_DIRTY, "innodb_buffer_pool_size": "5M", "innodb_read_ahead_threshold": 0})
    sessions = [m.Session() for _ in range(140)]
    for x in sessions:
        x.q("select 1 from cmp.big where id=1")

    def update_all():
        for i, x in enumerate(sessions):
            x.send("; ".join(f"update cmp.big set v=repeat('{chr(97 + i % 26)}', {p.ROW_BYTES}) where id={y.read_id}"
                             for y in leaves[4000 + i * 60:4060 + i * 60]))
        for x in sessions:
            x.receive()
    d, rounds = measure(s, update_all), 1
    while not d["waits"] and rounds < 5:
        d, rounds = measure(s, update_all), rounds + 1
    longest = int(s.one("select max_count from information_schema.innodb_metrics where name='buffer_LRU_search_scanned_per_call'"))
    size = int(s.one("select pool_size from information_schema.innodb_buffer_pool_stats"))
    how = f"バッファプールを 5 MiB ({size} ブロック) にし、140 の接続が同時に別々のページを UPDATE して、空きブロックの取り合いを起こす。"
    add("rules.free-block-attempts#rows.2 回目", how + "1 回の走査で見たブロックの数の最大 (`buffer_LRU_search_scanned_per_call` の MAX_COUNT) を読む",
        "1 回目の上限の 100 を超え、LRU リストの長さまで見る走査がある", f"最大 {longest}", 256 <= longest <= size)
    add("rules.free-block-attempts#rows.1 回目",
        how + "フリーリストが空だった試みの回数と、LRU リストを走査した回数を読む。戻す側は、まとめ書きのあとにも走査の回数が増えることで見る",
        "走査の回数が試みの回数より少なく、まとめ書きが 2 回以上あったあとも 0 ではない",
        f"試み {d['loops']} 回、走査 {d['scans']} 回、まとめ書き {d['batches']} 回", 0 < d["scans"] < d["loops"] and d["batches"] >= 2)
    for x in sessions:
        x.close()
    s.close()


def run():
    s = m.restart(**KEEP_DIRTY)
    space, leaves = p.space_id(s, "big"), p.leaves("big", 21000)
    s.q(f"update cmp.big set v=repeat('{chr(97 + int(time.time()) % 26)}', {p.ROW_BYTES}) where id < 27000")
    time.sleep(12)
    # 使い切ったら先頭から読み直す。11000 ページはバッファプールより多いので、先頭のページはもう追い出されている
    unread = leaves[10000:] * 9
    check_free_first(s, unread)
    at = check_first_try(s, space, unread)
    check_batch(s, space, unread, at)
    s.close()
    check_later_tries(leaves)
