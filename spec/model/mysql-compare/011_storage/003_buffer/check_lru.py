"""LRU リストの並び、昇格、追い出しを 128 MiB のバッファプールで比べる。"""

import time
from collections import Counter

import mysql_server as m
import pool as p
from report import add

RATIO = 37 * 1024 // 100


def head_index(blocks, block):
    return blocks.index(block)


def evictions(s):
    """追い出しの回数。空きがないとき、読むスレッドは 1 回の試行ごとに 1 ページを追い出す。"""
    return sum(m.metrics(s, "buffer_LRU_get_free_loops", "buffer_LRU_batch_evict_total_pages").values())


def use_up_free_list(s, leaves, used):
    """フリーリストが空になるまで読む。空なら、このあと 1 ページを読むごとに 1 ページが追い出される。"""
    while (free := m.status(s, "Innodb_buffer_pool_pages_free")) > 0:
        p.read_ids(s, "big", [x.read_id for x in leaves[used:used + free]])
        used += free
    return used


def check_before_eviction(s, space, leaves):
    ids = [x.read_id for x in leaves]
    p.read_ids(s, "big", ids[:3000])
    places = Counter()
    for x in leaves[3500:3540]:
        p.read_ids(s, "big", [x.read_id])
        blocks = p.lru(s)
        first_old = next(i for i, b in enumerate(blocks) if b.old)
        places[head_index(blocks, p.find(blocks, space, x.page)) - first_old + 1] += 1
    add(["rules.lru-insert-position#rows.ディスクから読み込むページ", "flows.request-page#steps.insert-midpoint"],
        "バッファプールにないページを主キーで 1 行ずつ 40 ページ読み、1 ページごとに `INNODB_BUFFER_PAGE_LRU` の並びと `IS_OLD` を読む",
        "Old Sublist の 2 番目。足したことで境目が動けば、先頭のブロックが New Sublist に移るので 1 番目",
        "、".join(f"{k} 番目が {v} ページ" for k, v in sorted(places.items())), 2 in places and set(places) <= {1, 2})

    five = p.lru(s)
    in_old = {b.page for b in five if b.old and b.space == space}
    target = next(x for x in leaves[2000:3000] if x.page in in_old)
    old = p.find(five, space, target.page)
    time.sleep(1.3)
    young = int(s.one("select pages_made_young from information_schema.innodb_buffer_pool_stats"))
    p.read_ids(s, "big", [target.read_id])
    again = p.find(p.lru(s), space, target.page)
    delta = int(s.one("select pages_made_young from information_schema.innodb_buffer_pool_stats")) - young
    add(["rules.promote-old#rows.1", "flows.request-page#steps.is-evicted"],
        f"起動してから追い出しが起きる前に、Old Sublist のページ ({space},{target.page}) を最初のアクセスから 1.3 秒以上あとに読む"
        f" (追い出しの試行 `buffer_LRU_get_free_loops` = {evictions(s)})",
        "IS_OLD は YES のまま、昇格の数 (PAGES_MADE_YOUNG) は増えない",
        f"IS_OLD は {'YES' if old.old else 'NO'} → {'YES' if again.old else 'NO'}、昇格の数の増分 {delta}",
        old.old and again.old and delta == 0)
    add("elements.buffer.block#attributes.最初にアクセスした時刻",
        "同じページを 2 回読み、1 回目と 2 回目のあとに `ACCESS_TIME` を読む", "2 回目のアクセスのあとも値が変わらない",
        f"{old.access} → {again.access}", old.access == again.access and old.access > 0)

    p.create_table(s, "grow", 60)
    grow = p.space_id(s, "grow")
    known = {b.page for b in p.lru(s) if b.space == grow}
    p.insert(s, "grow", 61, 120)
    blocks = p.lru(s)
    created = [i for i, b in enumerate(blocks) if b.space == grow and b.type == "INDEX" and b.page not in known]
    first_old = next(i for i, b in enumerate(blocks) if b.old)
    add("rules.lru-insert-position#rows.ファイルにまだない、新しく作るページ",
        "テーブルの末尾に 60 行を入れて新しいリーフページを作り、直後に LRU リストの並びを読む",
        "作ったページが New Sublist の先頭に並ぶ",
        f"作った {len(created)} ページは先頭から {min(created) + 1}〜{max(created) + 1} 番目 (Old Sublist は {first_old + 1} 番目から)",
        len(created) >= 19 and max(created) < 60)


def check_ratio(s):
    pairs = []
    for pct in (37, 50, 37, 5, 95, 37):
        s.q(f"set global innodb_old_blocks_pct={pct}")
        blocks = p.lru(s)
        pairs.append((pct, len(blocks), len(blocks) * (pct * 1024 // 100) // 1024, p.old_count(blocks)))
    shown = "、".join(f"{pct}% → 長さ {size}、目標 {want}、実際 {got} (差 {got - want:+d})" for pct, size, want, got in pairs)
    add(["rules.move-midpoint", "rules.old-length-target"],
        "`innodb_old_blocks_pct` を 37 → 50 → 37 → 5 → 95 → 37 と変え、そのたびに `IS_OLD = YES` のブロックを数える",
        "目標 = 長さ × (割合 × 1024 / 100) / 1024。割合を上げた直後の差は −20、下げた直後の差は +20", shown,
        [got - want for _, _, want, got in pairs[1:]] == [-20, 20, 20, -20, 20])
    pct, size, want, got = pairs[-1]
    without_floor = size * 37 // 100
    add("rules.old-length-target#expression",
        "上の 37% の値から目標を逆算する (下げた直後の実際の数 − 20)",
        f"長さ {size} × 378 / 1024 = {want} (37% をそのまま掛けると {without_floor})", str(got - 20), got - 20 == want)


def move_by_evictions(s, space, leaves, target, clock, used, goals):
    """追い出しを goals の回数まで進めるごとに target を読んで動いたかを調べる。途中で別の追い出しが起きたら None。"""
    start, seen = evictions(s), {}
    for goal in goals:
        while evictions(s) - start < goal:
            n = max(1, goal - (evictions(s) - start) - 3)
            p.read_ids(s, "big", [x.read_id for x in leaves[used:used + n]])
            used += n
        p.read_ids(s, "big", [target.read_id])
        if evictions(s) - start != goal:
            return None, used
        blocks = p.lru(s)
        now = p.find(blocks, space, target.page)
        seen[goal] = (now.clock - clock, head_index(blocks, now) + 1)
    return seen, used


def check_promotion(s, space, leaves):
    ids = [x.read_id for x in leaves]
    used = use_up_free_list(s, leaves, 4000)
    fresh = leaves[used]
    p.read_ids(s, "big", [fresh.read_id])
    time.sleep(0.3)
    p.read_ids(s, "big", [fresh.read_id])
    early = p.find(p.lru(s), space, fresh.page)
    time.sleep(1.2)
    p.read_ids(s, "big", [fresh.read_id])
    blocks = p.lru(s)
    late = p.find(blocks, space, fresh.page)
    add(["rules.promote-old#rows.2", "rules.promote-old#rows.3", "flows.request-page#steps.promote"],
        "追い出しが起きている状態でページを読み、0.3 秒後と 1.5 秒後に同じ行を読んで、`IS_OLD` と並びを読む",
        "0.3 秒後は IS_OLD = YES、1.5 秒後は IS_OLD = NO で先頭",
        f"0.3 秒後は {'YES' if early.old else 'NO'}、1.5 秒後は {'YES' if late.old else 'NO'} で先頭から {head_index(blocks, late) + 1} 番目",
        early.old and not late.old and head_index(blocks, late) == 0)

    actual = int(s.one("select pool_size from information_schema.innodb_buffer_pool_stats"))
    limit = actual * (1024 - RATIO) // (1024 * 4)
    # 内部の処理が間に追い出しを起こすと回数がずれるので、ずれたら昇格からやり直す
    seen, used = move_by_evictions(s, space, leaves, fresh, late.clock, used + 1, (limit - 1, limit))
    while seen is None:
        used = use_up_free_list(s, leaves, used)
        fresh, used = leaves[used], used + 1
        p.read_ids(s, "big", [fresh.read_id])
        time.sleep(1.2)
        p.read_ids(s, "big", [fresh.read_id])
        late = p.find(p.lru(s), space, fresh.page)
        seen, used = move_by_evictions(s, space, leaves, fresh, late.clock, used, (limit - 1, limit))
    shown = "、".join(f"追い出し {n} 回のあとは先頭から {place} 番目 (FREE_PAGE_CLOCK の増分 {d})" for n, (d, place) in seen.items())
    add(["rules.move-new", "rules.evictions-since-move"],
        "昇格したページを放置し、別のページを読んで追い出しの回数を進めてから同じ行を読む。動いたかは並びと `FREE_PAGE_CLOCK` で見る",
        f"ブロック数に MySQL の実際の値 (`POOL_SIZE` = {actual}) を入れると {limit}。{limit - 1} 回では動かず、{limit} 回で先頭へ動く",
        shown, list(seen) == [limit - 1, limit] and seen[limit - 1][0] == 0 and seen[limit] == (limit, 1))
    return used


def check_eviction_order(s, space, leaves, used):
    used = use_up_free_list(s, leaves, used)
    before = p.lru(s)
    p.read_ids(s, "big", [x.read_id for x in leaves[used:used + 200]])
    after = {(b.space, b.page) for b in p.lru(s)}
    gone = [i for i, b in enumerate(reversed(before)) if (b.space, b.page) not in after]
    add(["rules.evict-from-tail", "responsibilities.evict"],
        "LRU リストの並びを控えてから、バッファプールにないページを 200 回読み、なくなったページの元の位置を調べる",
        "なくなったページは、控えた並びの末尾から途切れずに続く",
        f"なくなった {len(gone)} ページは末尾から {min(gone) + 1}〜{max(gone) + 1} 番目",
        len(gone) > 100 and gone == list(range(len(gone))))


def check_scans(s, space, leaves):
    young = "select pages_made_young from information_schema.innodb_buffer_pool_stats"
    unread = leaves[-3500:]
    blocks = p.lru(s)
    cached = {b.page for b in blocks if b.space == space}
    before, base = {(b.space, b.page) for b in blocks if not b.old}, int(s.one(young))
    reread = sum(x.page in cached for x in unread)
    s.q(f"select sum(length(v)) from cmp.big where id >= {unread[0].first_id}")
    kept = len(before & {(b.space, b.page) for b in p.lru(s)})
    add(["rationales.midpoint-insert", "rationales.promote-delay", "rules.promote-old#reasons.2"],
        f"New Sublist のページを控え、まだ読んでいない {len(unread) - reread} ページ (Old Sublist の {p.old_count(blocks)} ページより多い) を "
        "`SUM(LENGTH(v))` で走査して、控えたページが残るかを調べる",
        f"控えた {len(before)} ページがすべて残る", f"{kept} ページが残った (昇格の数の増分 {int(s.one(young)) - base})",
        kept == len(before) and len(unread) - reread > p.old_count(blocks))

    check_index_build(s)


def check_index_build(s):
    # 昇格の数はサーバー全体の値で、データディクショナリのページの昇格も入るので、リーフページの IS_OLD で見る
    space, leaves = p.space_id(s, "small"), {x.page for x in p.leaves("small")}

    def old_leaves():
        return {b.page for b in p.lru(s) if b.space == space and b.page in leaves and b.old}

    s.q("select sum(length(v)) from cmp.small")
    time.sleep(1.3)
    before = old_leaves()
    s.q("alter table cmp.small add index built (v(10))")
    by_build = len(before - old_leaves())
    s.q("select sum(length(v)) from cmp.small")
    by_read = len(before - old_leaves())
    s.q("alter table cmp.small drop index built")
    add(["rules.large-scan", "rules.large-scan-reads#rows.1"],
        f"1.3 秒以上前に読んだ Old Sublist のリーフページ {len(before)} ページを、インデックスの構築 (`ALTER TABLE … ADD INDEX`) で読み、`IS_OLD` を読む",
        "どのページも YES のまま。同じページを `SUM(LENGTH(v))` で読むと NO になる",
        f"NO になったのは、インデックスの構築では {by_build} ページ、`SUM(LENGTH(v))` では {by_read} ページ", by_build == 0 < by_read)


def run():
    s = m.restart(innodb_read_ahead_threshold=0)
    space = p.space_id(s, "big")
    leaves = p.leaves("big", 21000)
    check_before_eviction(s, space, leaves)
    check_ratio(s)
    # テーブルへの書き込みが残っているとページクリーナーが追い出しに加わるので、起動し直す
    s.close()
    s = m.restart(innodb_read_ahead_threshold=0)
    used = check_promotion(s, space, leaves)
    check_eviction_order(s, space, leaves, used)
    check_scans(s, space, leaves)
    s.close()
