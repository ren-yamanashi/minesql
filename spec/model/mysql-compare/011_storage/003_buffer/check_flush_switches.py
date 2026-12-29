"""フラッシュの設定を切り替えたときと、redo ログの容量が尽きそうなときの目標のページ数を比べる。"""

import time

import mysql_server as m
import pool as p
from check_flush_target import target
from flush_metrics import IO, IO_MAX, Load, age, collect, limits, pct_lsn, raise_age, sample
from report import add


def check_switches(s, first):
    seen = {}
    for name, sql in (("off", "set global innodb_adaptive_flushing=OFF"),
                      ("lwm0", "set global innodb_adaptive_flushing=ON; set global innodb_max_dirty_pages_pct_lwm=0"),
                      ("over", "set global innodb_max_dirty_pages_pct=5")):
        s.q(sql)
        raise_age(s)
        load = Load(first, 40, 0.1)
        time.sleep(1.5)
        rounds = collect(s, 2.5)
        load.finish()
        seen[name] = rounds[-1][1]
        first += 120
    s.q("set global innodb_max_dirty_pages_pct=90; set global innodb_max_dirty_pages_pct_lwm=10")
    s.q("set global innodb_io_capacity_max=199")
    raise_age(s)
    load = Load(first, 40, 0.1)
    time.sleep(1.5)
    a, b = collect(s, 2.5)[-1]
    load.finish()
    s.q(f"set global innodb_io_capacity_max={IO_MAX}")
    by_one, by_two = ([pct_lsn(age(x), x, io_max) for x in (a, b)] for io_max in (199, 200))
    add("rules.redo-ratio#expression",
        f"I/O 容量 {IO} のまま上限を 199 にし、`pct_for_lsn` を、比を 199 / 100 = 1 とした値と 2 とした値のどちらと同じかで比べる",
        f"比を 1 とした値 {min(by_one)}〜{max(by_one)} (±1)", f"{b['pct_lsn']} (比を 2 とした値は {min(by_two)}〜{max(by_two)})",
        min(by_one) - 1 <= b["pct_lsn"] <= max(by_one) + 1 < min(by_two) - 1)
    row = seen["off"]
    c, margin = limits(row)
    add("rules.redo-ratio-zero#rows.2",
        "年齢が下限を超えた状態で `innodb_adaptive_flushing` を OFF にし、`pct_for_lsn` を読む",
        "0", f"年齢 {age(row)} (下限 {(c - margin) // 10}、C × 7 / 8 − M は {c * 7 // 8 - margin}) で {row['pct_lsn']}",
        (c - margin) // 10 < age(row) < c * 7 // 8 - margin and row["pct_lsn"] == 0)
    real = {k: len(v["oldest"]) * 100 / (v["pages"] + 1) for k, v in seen.items()}
    add(["rules.dirty-ratio#cases.2", "rules.dirty-ratio#cases.3"],
        "`innodb_max_dirty_pages_pct_lwm` を 0 にし、上限が 90 のときと 5 のときの `pct_for_dirty` を読む", "上限 90 なら 0、上限 5 なら 100",
        f"ダーティーページ率 {real['lwm0']:.1f}% で {seen['lwm0']['pct_dirty']}、{real['over']:.1f}% で {seen['over']['pct_dirty']}",
        (seen["lwm0"]["pct_dirty"], seen["over"]["pct_dirty"]) == (0, 100) and 5 <= real["over"] and real["lwm0"] < 90)


def check_sync(s):
    """redo ログの容量が尽きるまで大きな UPDATE を続ける。"""
    seen = {}
    for mode in ("ON", "OFF"):
        s.q(f"set global innodb_flush_sync={mode}")
        writer = m.Session()
        a = sample(s)
        writer.send(f"update cmp.big set v=repeat('{mode[-1]}', {p.ROW_BYTES}) where id < 24000")
        rounds = collect(s, 6)
        s.q("set global innodb_io_capacity_max=20000; set global innodb_io_capacity=10000")
        writer.receive()
        writer.close()
        s.q(f"set global innodb_io_capacity={IO}; set global innodb_io_capacity_max={IO_MAX}")
        b = rounds[-1][1]
        busy = [y for x, y in rounds if y["sync"] > x["sync"]]
        seen[mode] = (b["sync"] - a["sync"], b["sync_pages"] - a["sync_pages"], busy)
    count, pages, busy = seen["ON"]
    add("rules.sync-flush",
        f"I/O 容量の上限を {IO_MAX} にし、redo ログの容量 (100 MiB) を超える UPDATE を実行して、同期フラッシュの回数とページ数 "
        "(`buffer_flush_sync`、`buffer_flush_sync_total_pages`) を 6 秒数える。`innodb_flush_sync` を OFF にした場合と比べる",
        f"ON では 1 秒あたり {IO_MAX} ページを超えて書き出す。OFF では同期フラッシュが 0 回",
        f"ON では {count} 回で {pages} ページ、OFF では {seen['OFF'][0]} 回", pages > 6 * IO_MAX and seen["OFF"][0] == 0)
    synced = [r for r in busy if r["requested"] == max(min(r["by_age"], IO_MAX * 2), IO)]
    # 回数が増えたあとに読むので、同期フラッシュの直後にある通常の周が書き換えた値のこともある
    steady = [r for r in busy if r not in synced and r["requested"] == target(r)]
    other = [r for r in busy if r not in synced and r not in steady]
    shown = (other or synced)[-1:]
    add(["rules.sync-flush-target#then", "rules.sync-flush-target#notes.2"],
        "同期フラッシュの回数が増えている間の `n_to_flush_requested` と `n_to_flush_by_age` を読む。直後の通常の周の値は、通常の周の目標 (`rules.flush-target`) の計算で見分ける",
        f"目標 = max(min(見積もり, 上限 × 2 = {IO_MAX * 2}), I/O 容量 {IO})",
        f"{len(busy)} 回読んだうち {len(synced)} 回で一致、{len(steady)} 回は通常の周の値、{len(other)} 回はどちらとも違う"
        + "".join(f"。例: 見積もり {r['by_age']}、目標 {r['requested']}" for r in shown),
        not other and len(synced) > len(steady))


def check_page_target(s):
    name, seen = "buffer_flush_n_to_flush_by_dirty_page", {}
    dirty = {}
    for mode in ("ENABLE", "DISABLE"):
        s.q(f"alter instance {mode} innodb redo_log", allow_error=True)
        # ダーティーページ率が下限 (10%) 未満だと、redo ログを止めても 0 になる
        s.q(f"update cmp.big set v=repeat(if(left(v, 1)='y', 'z', 'y'), {p.ROW_BYTES}) where id < 9000")
        dirty[mode] = m.status(s, "Innodb_buffer_pool_pages_dirty")
        load, values = Load(42001, 80, 0.05), []
        for _ in range(40):
            values.append(m.metrics(s, name)[name])
            time.sleep(0.1)
        load.finish()
        seen[mode] = max(values)
    s.q("alter instance enable innodb redo_log")
    add("rules.no-page-count-target",
        f"3000 ページを変えてから、UPDATE を続ける間に `{name}` を読む。`ALTER INSTANCE DISABLE INNODB REDO_LOG` の前と後で比べる", "redo ログが有効なら 0、止めると 0 より大きい",
        f"有効なら最大 {seen['ENABLE']} (ダーティーページ {dirty['ENABLE']})、止めると最大 {seen['DISABLE']} (同 {dirty['DISABLE']})", seen["ENABLE"] == 0 < seen["DISABLE"])


def run():
    s = m.restart(innodb_io_capacity=IO, innodb_io_capacity_max=IO_MAX)
    check_switches(s, 36001)
    s.close()
    s = m.restart(innodb_io_capacity=IO, innodb_io_capacity_max=IO_MAX)
    check_sync(s)
    check_page_target(s)
    s.close()
