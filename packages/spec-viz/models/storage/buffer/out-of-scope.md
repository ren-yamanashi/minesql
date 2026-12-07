---
from:
  - 011_storage/003_buffer/buffer_pool.md#担わないこと
  - 011_storage/003_buffer/buffer_pool.md#MineSQL の設計の要点
drawing: tree
tags:
  instances:
    - 1 インスタンス
  adjacent:
    - InnoDB の既定で無効
---

```mermaid
flowchart TD
    instances["複数のバッファプールインスタンスへの分割"]
    resize["動かしながらの大きさの変更"]
    ahi["適応型ハッシュインデックス"]
    ibuf["変更バッファ"]
    random["ランダム先読み"]
    zip["圧縮ページ"]
    adjacent["隣接ページの同時フラッシュ"]
```
