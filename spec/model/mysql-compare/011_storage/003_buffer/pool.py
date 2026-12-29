"""バッファプールの中身の読み取りと、読むページを指定するためのテーブル。"""

import struct
from collections import namedtuple

import mysql_server as m

PAGE = 16384
ROW_BYTES = 4900  # 1 ページに 3 行だけ入る大きさ

Block = namedtuple("Block", "pos space page old clock access oldest newest type fix io")
# read_id は 3 行のうち 2 番目の行の ID。先頭か末尾の行を主キーで読むと、隣のページにもアクセスする
Leaf = namedtuple("Leaf", "page prev next first_id read_id")


def lru(s):
    """LRU リストを先頭から順に返す (LRU_POSITION は末尾が 0)。"""
    rows = s.q("select lru_position, space, page_number, is_old, free_page_clock, access_time, "
               "oldest_modification, newest_modification, page_type, fix_count, io_fix "
               "from information_schema.innodb_buffer_page_lru")
    blocks = [Block(int(r[0]), int(r[1]), int(r[2]), r[3] == "YES", int(r[4]), int(r[5]),
                    int(r[6]), int(r[7]), r[8], int(r[9]), r[10]) for r in rows]
    return sorted(blocks, key=lambda b: -b.pos)


def find(blocks, space, page):
    return next((b for b in blocks if b.space == space and b.page == page), None)


def old_count(blocks):
    return sum(b.old for b in blocks)


def prepare():
    """比べるテーブルを作る。big はバッファプールの 2 倍を超える大きさにする。"""
    s = m.restart()
    create_table(s, "big", 60000)
    create_table(s, "small", 900)
    wait_clean(s)
    s.close()


def wait_clean(s):
    """ダーティーページがない状態が続くまで待つ (パージがあとからページを変えることがある)。"""
    seen = []

    def clean():
        seen.append(m.status(s, "Innodb_buffer_pool_pages_dirty"))
        return len(seen) >= 4 and not any(seen[-4:])
    m.wait_until(clean, 120, 0.5, "dirty pages remain")


def create_table(s, name, rows, step=1, row_bytes=ROW_BYTES):
    s.q(f"create database if not exists cmp; drop table if exists cmp.{name}")
    s.q(f"create table cmp.{name} (id int primary key, v varbinary(8000)) stats_persistent=1 stats_auto_recalc=0")
    if rows:
        insert(s, name, 1, rows, step, row_bytes)


def insert(s, name, first, last, step=1, row_bytes=ROW_BYTES):
    s.q(f"insert into cmp.{name} with recursive n as (select {first} i union all select i + 1 from n where i < {last}) "
        f"select i * {step}, repeat('a', {row_bytes}) from n")


def space_id(s, name):
    return int(s.one(f"select space from information_schema.innodb_tables where name='cmp/{name}'"))


def leaves(name, limit=5000):
    """データファイルを読み、リーフページを ID 順に返す。"""
    raw = m.docker("exec", m.CONTAINER, "head", "-c", str(limit * PAGE), f"{m.DATADIR}/cmp/{name}.ibd", binary=True)
    found = []
    for no in range(len(raw) // PAGE):
        p = raw[no * PAGE:(no + 1) * PAGE]
        page_type, level, n_recs = struct.unpack(">H", p[24:26])[0], struct.unpack(">H", p[64:66])[0], struct.unpack(">H", p[54:56])[0]
        if page_type != 17855 or level != 0 or n_recs == 0:
            continue
        prev, nxt = struct.unpack(">II", p[8:16])
        first, second = record_ids(p, n_recs)
        found.append(Leaf(no, prev, nxt, first, second))
    return sorted(found, key=lambda x: x.first_id)


def record_ids(p, n_recs):
    """ページの 1 番目と 2 番目のレコードの ID (1 件だけなら同じ値)。"""
    ids, at = [], 99
    for _ in range(min(n_recs, 2)):
        at += struct.unpack(">h", p[at - 2:at])[0]
        ids.append(struct.unpack(">I", p[at:at + 4])[0] ^ 0x80000000)
    return ids[0], ids[-1]


def read_ids(s, name, ids):
    """主キーで 1 行ずつ読み、指定した順にページへアクセスする。"""
    ids = list(ids)
    for i in range(0, len(ids), 500):
        s.q(";".join(f"select length(v) into @x from cmp.{name} where id={n}" for n in ids[i:i + 500]))
