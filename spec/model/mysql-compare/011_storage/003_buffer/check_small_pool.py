"""フリーリストの長さと、LRU リストが短いときの境目を比べる。"""

import time

import mysql_server as m
import pool as p
from report import add


def lengths(s):
    return [int(x) for x in s.q("select free_buffers, database_pages, old_database_pages, pool_size "
                                "from information_schema.innodb_buffer_pool_stats")[0]]


def check_free_list(leaves):
    s = m.restart(innodb_read_ahead_threshold=0)
    # 起動の処理による変更が続く間は、ページクリーナーが空きを足すので、変更が終わるのを待つ
    p.wait_clean(s)
    time.sleep(5)
    at = 3000
    while (left := lengths(s)[0]) > 0:
        p.read_ids(s, "big", [x.read_id for x in leaves[at:at + left]])
        at += left
    p.read_ids(s, "big", [x.read_id for x in leaves[at:at + 200]])
    time.sleep(3)
    by_read = lengths(s)[0]
    depth = int(s.one("select @@innodb_lru_scan_depth"))
    evicted = m.metrics(s, "buffer_LRU_batch_evict_total_pages")["buffer_LRU_batch_evict_total_pages"]
    s.q("update cmp.small set v=repeat('u', 4900) where id=1")
    time.sleep(3)
    by_write = lengths(s)[0]
    evicted = m.metrics(s, "buffer_LRU_batch_evict_total_pages")["buffer_LRU_batch_evict_total_pages"] - evicted
    add("rules.lru-scan-depth",
        "`innodb_lru_scan_depth` の既定値と、上の UPDATE のあとの 1 回のまとめ書きで追い出したページの数を読む "
        "(LRU リストが深さより短い場合は、`check_floor` で確かめる)",
        "既定値 1024、追い出したページは 1024", f"既定値 {depth}、追い出したページは {evicted}", depth == 1024 and evicted == 1024)
    add("rules.lru-scan-action#rows.クリーンなブロック",
        "上の UPDATE の前後の `buffer_LRU_batch_evict_total_pages` と `FREE_BUFFERS` の増分を比べる",
        "追い出したページの数と、フリーリストの増分が同じ (前後の差は、UPDATE が読んだページの数まで)",
        f"追い出したページ {evicted}、フリーリストの増分 {by_write - by_read}", 0 <= evicted - (by_write - by_read) <= 5)
    s.close()


def check_floor(s, leaves):
    """深さ 1024 はブロック数より大きいので、フリーリストの長さでは止まらない。"""
    # 書き出し中のページは数え終えたあとに LRU リストから外れるので、ダーティーページをなくしてから始める
    p.wait_clean(s)
    time.sleep(5)
    p.read_ids(s, "big", [x.read_id for x in leaves[3000:3800]])
    before = lengths(s)[1]
    s.q("update cmp.small set v=repeat('w', 4900) where id=1")
    m.wait_until(lambda: lengths(s)[1] <= 257, 30, what="LRU list stays long")
    time.sleep(3)
    free, used, _, size = lengths(s)
    add("rules.lru-scan-stop",
        f"バッファプールを 16 MiB ({size} ブロック) にし、1 行を UPDATE して、LRU リストの長さが動かなくなるまで待つ。"
        "フリーリストの長さが深さに達して止まる側は、`check_free_list` の 1024 で確かめる",
        "LRU リストは 256、フリーリストは深さ 1024 に届かない", f"LRU リスト {before} → {used}、フリーリスト {free}", used == 256 < before and free < 1024)


def check_midpoint(s, leaves):
    seen, places, space, at = {}, [], p.space_id(s, "big"), 5000
    while (now := lengths(s))[1] < 530:
        seen[now[1]] = now[2]
        if now[1] in (300, 400, 500):
            p.read_ids(s, "big", [leaves[at].read_id])
            blocks = p.lru(s)
            places.append((now[1] + 1, blocks.index(p.find(blocks, space, leaves[at].page)) + 1))
        else:
            p.read_ids(s, "big", [leaves[at].read_id])
        at += 1
    first = min(n for n, old in seen.items() if old > 0)
    add("rules.no-midpoint-while-short",
        "16 MiB のバッファプールで、LRU リストが 256 ブロックの状態から 1 ページずつ読み、長さと `OLD_DATABASE_PAGES` と、読んだページの位置を読む",
        "長さ 511 までは Old Sublist が 0 で、読んだページは先頭。512 で Old Sublist ができる",
        f"Old Sublist が 0 でなくなった長さは {first} (長さ 511 では {seen.get(511)}、512 では {seen.get(512)})。"
        + "、".join(f"長さ {n} で読んだページは {place} 番目" for n, place in places),
        first == 512 and all(place == 1 for _, place in places))
    s.q("set global innodb_old_blocks_pct=95")
    new = []
    while (now := lengths(s))[1] < 700:
        new.append((now[1] - now[2], now[1]))
        p.read_ids(s, "big", [leaves[at].read_id])
        at += 1
    add("rules.new-sublist-least",
        "続けて `innodb_old_blocks_pct` を上限の 95 にし、長さ 530〜700 で New Sublist の長さ (`DATABASE_PAGES − OLD_DATABASE_PAGES`) を読む",
        "どの長さでも 5 以上", f"最小は {min(new)[0]} (長さ {min(new)[1]} のとき)。境目を置く長さ 512 以上では、割合の上限 95% の目標でも 5 より多く残る",
        min(new)[0] >= 5)


def run():
    leaves = p.leaves("big", 21000)
    check_free_list(leaves)
    s = m.restart(innodb_buffer_pool_size="16M", innodb_read_ahead_threshold=0)
    check_floor(s, leaves)
    check_midpoint(s, leaves)
    s.close()
