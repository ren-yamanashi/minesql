"""線形先読みの条件を、読むページの順序を変えて比べる。"""

import time

import mysql_server as m
import pool as p
from report import add

UNIT = 64


class Reader:
    """テーブルのリーフページを、ページ番号の指定で 1 ページずつ読む。"""

    def __init__(self, s, name):
        self.s, self.name = s, name
        self.space = p.space_id(s, name)
        self.leaves = {x.page: x for x in p.leaves(name, 21000)}

    def straight_units(self, unit=UNIT):
        """ID の順とページ番号の順が、前後の単位まで一致している単位の先頭のページ番号。"""
        def linked(no):
            return no in self.leaves and self.leaves[no].next == no + 1
        return [a for a in sorted(self.leaves) if a % unit == 0 and all(linked(n) for n in range(a - unit, a + 2 * unit))]

    def read(self, pages):
        """読んで、先読みしたページ数の増分と、その間に新しく入ったリーフページの番号を返す。"""
        base = m.status(self.s, "Innodb_buffer_pool_read_ahead")
        before = self.cached()
        p.read_ids(self.s, self.name, [self.leaves[n].read_id for n in pages])
        time.sleep(0.3)
        return m.status(self.s, "Innodb_buffer_pool_read_ahead") - base, self.cached() - before - set(pages)

    def cached(self):
        return {int(r[0]) for r in self.s.q(
            f"select page_number from information_schema.innodb_buffer_page_lru where space={self.space}")} & set(self.leaves)


def skipping(start, count):
    """単位の中ほどの連続しない count ページを飛ばした昇順。"""
    missing = {start + 4 + 5 * i for i in range(count)}
    return [n for n in range(start, start + UNIT) if n not in missing]


def swapping(start, count):
    """隣り合う 2 ページの順序を count 組だけ逆にした昇順。"""
    order = list(range(start, start + UNIT))
    for i in range(count):
        a = 4 + 5 * i
        order[a], order[a + 1] = order[a + 1], order[a]
    return order


def ranges(pages):
    return f"{min(pages)}〜{max(pages)} ({len(pages)} ページ)" if pages else "なし"


def check_default(s):
    r = Reader(s, "big")
    # 先読みされた単位が次の比較に混ざらないように、5 単位ずつ離す
    units = iter(r.straight_units()[5::5])

    a = next(units)
    part, _ = r.read(range(a, a + UNIT - 1))
    rest, got = r.read([a + UNIT - 1])
    add(["rules.read-ahead-trigger", "responsibilities.read-ahead"],
        f"ページ {a}〜{a + UNIT - 2} を昇順に読み、続けて単位の末尾の {a + UNIT - 1} を読んで、`Innodb_buffer_pool_read_ahead` の増分を分けて読む",
        "末尾のページを読むまでは 0、読むと 64", f"{part}、{rest}", (part, rest) == (0, UNIT))
    add(["rules.read-ahead-range#rows.1", "flows.read-ahead#steps.read-unit"],
        "上の操作で新しくバッファプールに入ったページを `INNODB_BUFFER_PAGE_LRU` で調べる",
        f"{a + UNIT}〜{a + 2 * UNIT - 1} ({UNIT} ページ)", ranges(got), got == set(range(a + UNIT, a + 2 * UNIT)))

    a = next(units)
    count, got = r.read(range(a + UNIT - 1, a - 1, -1))
    add("rules.read-ahead-range#rows.2",
        f"ページ {a + UNIT - 1}〜{a} を降順に読む", f"{a - UNIT}〜{a - 1} ({UNIT} ページ)", ranges(got),
        count == UNIT and got == set(range(a - UNIT, a)))

    a = next(units)
    r.read([a + UNIT - 1])
    count, got = r.read(range(a, a + UNIT))
    add("flows.read-ahead#steps.first-access",
        f"単位の末尾のページ {a + UNIT - 1} を先に 1 度読んでから、{a}〜{a + UNIT - 1} を昇順に読む",
        "末尾のページへの 2 回目のアクセスでは判定しないので、増分 0", f"増分 {count}", count == 0)

    skipped = {n: r.read(skipping(next(units), n))[0] for n in (8, 9)}
    add("rules.read-ahead-misses#rows.1",
        "64 ページのうち 8 ページ、9 ページを飛ばして昇順に読む", "8 ページなら増分 64、9 ページなら増分 0",
        f"8 ページなら {skipped[8]}、9 ページなら {skipped[9]}", skipped == {8: UNIT, 9: 0})
    swapped = {n: r.read(swapping(next(units), n))[0] for n in (8, 9)}
    add("rules.read-ahead-misses#rows.3",
        "隣り合う 2 ページの順序を 8 組、9 組だけ逆にして昇順に読む", "8 組なら増分 64、9 組なら増分 0",
        f"8 組なら {swapped[8]}、9 組なら {swapped[9]}", swapped == {8: UNIT, 9: 0})

    s.q("set global innodb_read_ahead_threshold=60")
    strict = {n: r.read(skipping(next(units), n))[0] for n in (4, 5)}
    s.q("set global innodb_read_ahead_threshold=56")
    add("rules.read-ahead-threshold",
        "既定の 56 では上の 2 行のとおり。`innodb_read_ahead_threshold` を 60 に変え、4 ページ、5 ページを飛ばして読む",
        "56 では 8 まで許す。60 では 4 ページなら増分 64、5 ページなら増分 0",
        f"56 では 8 まで許した。60 では 4 ページなら {strict[4]}、5 ページなら {strict[5]}",
        strict == {4: UNIT, 5: 0} and skipped == {8: UNIT, 9: 0})


def check_split():
    """単位の末尾のページを分割し、次のページ番号が単位の端でない状態を作る。"""
    s = m.restart()
    p.create_table(s, "split", 1800, step=10)
    p.wait_clean(s)
    r = Reader(s, "split")
    a = r.straight_units()[1]
    # 初めの数回の分割は新しい範囲の先頭のページを使うので、離れたページを先に分割する
    for no in (*range(a + 2 * UNIT + 8, a + 3 * UNIT, 8), a + UNIT - 1):
        s.q(f"insert into cmp.split values ({r.leaves[no].first_id + 5}, repeat('b', {p.ROW_BYTES}))")
    p.wait_clean(s)
    s.close()
    s = m.restart()
    r = Reader(s, "split")
    last = r.leaves[a + UNIT - 1]
    count, _ = r.read(range(a, a + UNIT))
    control = r.read(range(a + 3 * UNIT, a + 4 * UNIT))[0]
    border = last.next % UNIT in (0, UNIT - 1)
    add(["rules.read-ahead-skip#rows.1", "flows.read-ahead#steps.is-next-border"],
        f"単位の末尾のページ {last.page} に行を入れて分割し、データファイルで次のページ番号が {last.next} "
        f"(単位の中の {last.next % UNIT} 番目) になったことを確かめる。起動し直して {a}〜{last.page} を昇順に読む",
        "増分 0", f"増分 {count} (同じテーブルの分割していない単位では {control})", (count, control) == (0, UNIT) and not border and last.prev == last.page - 1)
    s.close()


def read_unit(r, unit):
    start = r.straight_units(unit)[10]
    return [r.read(range(start + i * unit // 2, start + (i + 1) * unit // 2))[0] for i in range(2)]


def check_unit_size():
    seen, good = [], True
    for size, unit in (("5M", 16), ("16M", 32), ("32M", 64)):
        s = m.restart(innodb_buffer_pool_size=size)
        blocks = int(s.one("select pool_size from information_schema.innodb_buffer_pool_stats"))
        half, full = read_unit(Reader(s, "big"), unit)
        seen.append(f"{size} ({blocks} ブロック) は前半で {half}、後半で {full}")
        good = good and (half, full) == (0, unit)
        s.close()
    add("rules.read-ahead-unit",
        "バッファプールを 5 MiB、16 MiB、32 MiB にして起動し、決まる単位の大きさの範囲を前半と後半に分けて昇順に読む",
        "単位は順に 16、32、64 (端数は切り上げ)。前半で増分 0、後半で単位と同じ増分", "、".join(seen), good)


def check_file_end():
    """小さいファイルは 1 ページずつ伸びるので、単位の途中で終わるファイルを作れる。"""
    s = m.restart(innodb_buffer_pool_size="5M")
    seen = {}
    for name, rows in (("short", 90), ("longer", 300)):
        p.create_table(s, name, rows)
        p.wait_clean(s)
        pages = int(m.shell(f"stat -c %s {m.DATADIR}/cmp/{name}.ibd")) // p.PAGE
        seen[name] = [pages]
    s.close()
    s = m.restart(innodb_buffer_pool_size="5M")
    for name in seen:
        r = Reader(s, name)
        count, got = r.read(range(16, 32))
        seen[name] += [r.leaves[31].next, count]
    s.close()
    (short, next_short, ra_short), (longer, next_longer, ra_longer) = seen["short"], seen["longer"]
    add(["rules.read-ahead-skip#rows.2", "flows.read-ahead#steps.is-outside"],
        f"バッファプールを 5 MiB (先読みの単位 16 ページ) にし、{short} ページと {longer} ページのファイルで、ページ 16〜31 を昇順に読む。"
        f"どちらも 31 の次のページ番号は {next_short}、{next_longer}",
        f"{short} ページのファイルは単位 32〜47 がはみ出すので増分 0、{longer} ページのファイルは増分 16",
        f"{short} ページのファイルは {ra_short}、{longer} ページのファイルは {ra_longer}",
        short < 48 <= longer and next_short == next_longer == 32 and (ra_short, ra_longer) == (0, 16))


def run():
    s = m.restart()
    check_default(s)
    s.close()
    check_split()
    check_unit_size()
    check_file_end()
