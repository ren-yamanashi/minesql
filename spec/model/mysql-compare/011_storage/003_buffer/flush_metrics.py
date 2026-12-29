"""ページクリーナーの計測値の読み取りと、割合の計算、負荷をかける操作。"""

import math
import time

import mysql_server as m
import pool as p

IO, IO_MAX = 100, 200
METRICS = {
    "requested": "buffer_flush_n_to_flush_requested", "by_age": "buffer_flush_n_to_flush_by_age",
    "page_rate": "buffer_flush_avg_page_rate", "lsn_rate": "buffer_flush_lsn_avg_rate",
    "pct_dirty": "buffer_flush_pct_for_dirty", "pct_lsn": "buffer_flush_pct_for_lsn",
    "flushed": "buffer_flush_adaptive_total_pages", "sync_pages": "buffer_flush_sync_total_pages",
    "sync": "buffer_flush_sync", "async_age": "log_max_modified_age_async", "margin": "log_concurrency_margin"}


class Load:
    """別の接続で UPDATE を送り続け、サーバーに処理がある状態を保つ。"""

    def __init__(self, first, count, wait):
        self.s = m.Session()
        self.s.send(";".join(f"update cmp.big set v=repeat('{chr(101 + i % 20)}', {p.ROW_BYTES}) where id={first + i * 3}; do sleep({wait})"
                             for i in range(count)))

    def finish(self):
        self.s.receive()
        self.s.close()


def sample(s):
    """計測値、LSN、ダーティーページの最初の変更の LSN を続けて読む。"""
    raw = m.metrics(s, *METRICS.values())
    row = {k: raw[v] for k, v in METRICS.items()}
    row["lsn"] = int(s.one("select storage_engines->>'$.InnoDB.LSN' from performance_schema.log_status"))
    row["oldest"] = sorted(int(r[0]) for r in s.q(
        "select oldest_modification from information_schema.innodb_buffer_page_lru where oldest_modification > 0"))
    row["pages"] = m.status(s, "Innodb_buffer_pool_pages_data") + m.status(s, "Innodb_buffer_pool_pages_free")
    row["time"] = time.time()
    return row


def collect(s, seconds):
    """1 周ごとに (直前の状態、直後の状態) の組を集める。"""
    rounds, last, until = [], sample(s), time.time() + seconds
    keys = ("requested", "by_age", "page_rate", "lsn_rate", "pct_dirty", "pct_lsn", "flushed", "sync")
    while time.time() < until:
        now = sample(s)
        if any(now[k] != last[k] for k in keys):
            now = {**sample(s), **{k: v for k, v in now.items() if k not in keys}}
            rounds.append((last, now))
        last = now
    return rounds


def limits(row):
    """C と M は redo ログの仕様の計算から決まる。M の換算はブロックの見出しと末尾の 16 バイトを足す。"""
    c = round(row["async_age"] * 8 / 7)
    margin = row["margin"] * 512 // 496
    return c, margin


def age(row):
    return row["lsn"] - row["oldest"][0] if row["oldest"] else 0


def raise_age(s, goal=55_000_000):
    """同期フラッシュが始まる年齢 (約 76 MB) を超えない範囲で、ダーティーページと redo ログの年齢を増やす。"""
    for first in range(1, 24000, 500):
        s.q(f"update cmp.big set v=repeat(if(left(v, 1)='y', 'z', 'y'), {p.ROW_BYTES}) where id >= {first} and id < {first + 500}")
        if age(sample(s)) >= goal:
            return
    raise RuntimeError(f"age stays at {age(sample(s))}")


def pct_lsn(age, row, io_max=IO_MAX):
    c, margin = limits(row)
    if age < (c - margin) * 10 // 100:
        return 0
    f = age * 100 / (c * 7 / 8 - margin)
    return int(io_max // IO * f * math.sqrt(f) / 7.5)
