"""読み書きが続く間に、ブロックの I/O の状態に現れる値を比べる。"""

import time

import mysql_server as m
import pool as p
from report import add, twice


def states_while_busy(s, leaves):
    busy = [m.Session() for _ in range(16)]
    for i, x in enumerate(busy):
        part = leaves[1000 + i * 500:1500 + i * 500]
        x.send("; ".join(f"update cmp.big set v=repeat('{chr(97 + i)}', {p.ROW_BYTES}) where id={y.read_id}" for y in part))
    states = set()
    # 書き出しは UPDATE が始まってから少し後に始まるので、回数ではなく時間で区切る
    limit = time.time() + 1
    while time.time() < limit:
        states |= {r[0] for r in s.q("select distinct io_fix from information_schema.innodb_buffer_page where page_state='FILE_PAGE'")}
    for x in busy:
        x.receive()
        x.close()
    return states


def check_states(s, leaves):
    states = states_while_busy(s, leaves)
    add("elements.buffer.block#attributes.I/O の状態",
        "16 の接続で UPDATE を続ける間に、`INNODB_BUFFER_PAGE.IO_FIX` に現れる値を 1 秒の間、繰り返し読む",
        "IO_NONE、IO_READ、IO_WRITE (固定の IO_PIN は、現れなくても一致とする)", "、".join(sorted(states)),
        {"IO_NONE", "IO_READ", "IO_WRITE"} <= states <= {"IO_NONE", "IO_READ", "IO_WRITE", "IO_PIN"})


def run():
    s = m.restart(innodb_buffer_pool_size="16M")
    leaves = p.leaves("big", 21000)
    twice(lambda: check_states(s, leaves))
    s.close()
