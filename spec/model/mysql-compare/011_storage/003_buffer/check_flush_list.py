"""ページの変更の LSN、フラッシュリストの並び、処理がないときの書き出しを比べる。"""

import time

import mysql_server as m
import pool as p
from report import add

LAG = 2 << 20


def lsn(s, key="LSN"):
    return int(s.one(f"select storage_engines->>'$.InnoDB.{key}' from performance_schema.log_status"))


def dirty(s, space):
    return {b.page: b.oldest for b in p.lru(s) if b.space == space and b.oldest}


def update(s, leaf, value):
    s.q(f"update cmp.big set v=repeat('{value}', {p.ROW_BYTES}) where id={leaf.read_id}")


def check_lsn(s, space, leaf):
    p.read_ids(s, "big", [leaf.read_id])
    clean = p.find(p.lru(s), space, leaf.page)
    lsn0 = lsn(s)
    update(s, leaf, "b")
    lsn1, one = lsn(s), p.find(p.lru(s), space, leaf.page)
    update(s, leaf, "c")
    lsn2, two = lsn(s), p.find(p.lru(s), space, leaf.page)
    add(["rules.record-lsn", "elements.buffer.block#attributes.最新の変更の LSN"],
        "1 行の UPDATE の前後で `performance_schema.log_status` の LSN を読み、`NEWEST_MODIFICATION` と比べる (2 回)",
        "1 回目と 2 回目の UPDATE の前後の LSN の間に、それぞれの値が入る",
        f"{lsn0} < {one.newest} ≤ {lsn1}、{lsn1} < {two.newest} ≤ {lsn2}",
        lsn0 < one.newest <= lsn1 < two.newest <= lsn2)
    add(["rules.first-modification-lsn", "elements.buffer.block#attributes.最初の変更の LSN"],
        "同じ UPDATE の `OLDEST_MODIFICATION` を読む。開始 LSN そのものは外から読めないので、範囲だけを比べる",
        "変更前は 0。1 回目の UPDATE の前の LSN 以上で、最新の変更の LSN より小さい",
        f"変更前は {clean.oldest}。{lsn0} ≤ {one.oldest} < {one.newest}",
        clean.oldest == 0 and lsn0 <= one.oldest < one.newest)
    add(["rules.first-modification", "flows.modify-page#steps.is-first"],
        "ダーティーになったページをもう 1 度 UPDATE し、`OLDEST_MODIFICATION` を読む", "2 回目の UPDATE では変わらない",
        f"{one.oldest} → {two.oldest}", one.oldest == two.oldest > 0)


def check_checkpoint(s):
    time.sleep(3)
    oldest = min(b.oldest for b in p.lru(s) if b.oldest)
    checkpoint = lsn(s, "LSN_checkpoint")
    add(["rules.checkpoint-from-tail", "relations.redo-flush"],
        "ダーティーページを残したまま 3 秒待ち、`performance_schema.log_status` の LSN_checkpoint を `OLDEST_MODIFICATION` の最小の値と比べる",
        "最小の値以下で、差は前後を許す幅 (2 MiB = 2097152) 以内",
        f"最小の値 {oldest}、チェックポイント {checkpoint} (差 {oldest - checkpoint})", 0 <= oldest - checkpoint <= LAG)


def check_idle_flush(s, space, leaves):
    for x in leaves[:3000]:
        s.send(f"update cmp.big set v=repeat('d', {p.ROW_BYTES}) where id={x.read_id}")
        s.receive()
    before = dirty(s, space)
    check_checkpoint(s)
    names = ("buffer_flush_background", "buffer_flush_background_total_pages", "buffer_flush_adaptive")
    seen = {}
    for pct in (100, 50):
        s.q(f"set global innodb_idle_flush_pct={pct}")
        time.sleep(2)
        a, t = m.metrics(s, *names), time.time()
        time.sleep(8)
        b, spent = m.metrics(s, *names), time.time() - t
        seen[pct] = (b[names[0]] - a[names[0]], b[names[1]] - a[names[1]], spent, b[names[2]] - a[names[2]])
    s.q("set global innodb_idle_flush_pct=0")
    after = dirty(s, space)
    flushed = [v for k, v in before.items() if k not in after]
    left = [v for k, v in before.items() if k in after]
    add(["relations.cleaner-flush", "flows.cleaner-round#steps.idle-flush"],
        f"3000 ページを 1 ページずつ順に UPDATE し、一部だけを書き出させて、書き出された {len(flushed)} ページと残った {len(left)} ページの `OLDEST_MODIFICATION` を比べる",
        "書き出されたページの最大 ≤ 残ったページの最小 + 2 MiB", f"最大 {max(flushed)}、最小 {min(left)} (差 {max(flushed) - min(left)})",
        len(flushed) > 500 and len(left) > 500 and max(flushed) <= min(left) + LAG)
    rounds, pages, spent, _ = seen[100]
    add("rules.cleaner-interval",
        f"処理がない間の書き出しの回数 (`buffer_flush_background`) を {spent:.1f} 秒数える", "1 秒に 1 回",
        f"{rounds} 回", abs(rounds - spent) <= 1.5)
    add(["rules.idle-flush", "flows.cleaner-round#steps.idle-flush"],
        "`innodb_io_capacity` を 100、`innodb_idle_flush_pct` を 100 と 50 にし、1 回あたりのページ数 (`buffer_flush_background_total_pages` / 回数) と、"
        "目標を計算した書き出しの回数 (`buffer_flush_adaptive`) を読む",
        "100 ページと 50 ページ、目標を計算した書き出しは 0 回",
        "、".join(f"{k}% なら {v[1] / max(v[0], 1):g} ページ" for k, v in seen.items()) + f"、目標を計算した書き出しは {seen[100][3] + seen[50][3]} 回",
        [v[1] / max(v[0], 1) for v in seen.values()] == [100, 50] and seen[100][3] + seen[50][3] == 0)


def check_clean(s, space):
    s.q("set global innodb_io_capacity_max=20000; set global innodb_io_capacity=10000; set global innodb_idle_flush_pct=100")
    pages = set(dirty(s, space))
    p.wait_clean(s)
    blocks = p.lru(s)
    kept = [b for b in blocks if b.space == space and b.page in pages]
    add(["rules.clean-after-write", "flows.write-page#steps.clean"],
        "残りをすべて書き出させ、書き出す前にダーティーだったページの `OLDEST_MODIFICATION` を読む",
        "どのページも LRU リストに残ったまま 0",
        f"{len(pages)} ページのうち {len(kept)} ページが残り、0 でないものは {sum(b.oldest > 0 for b in kept)}",
        len(kept) == len(pages) and not any(b.oldest for b in kept))


def run():
    s = m.restart()
    p.wait_clean(s)
    s.q("set global innodb_io_capacity=100; set global innodb_io_capacity_max=100; set global innodb_idle_flush_pct=0")
    space, leaves = p.space_id(s, "big"), p.leaves("big", 21000)
    check_lsn(s, space, leaves[5000])
    check_idle_flush(s, space, leaves)
    check_clean(s, space)
    s.close()
