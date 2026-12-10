---
from:
  - 011_storage/001_boundary/storage_boundary.md#構成要素
  - 011_storage/001_boundary/storage_boundary.md#サーバーとストレージエンジンの境界
at: サーバーから見えるのは次の構成要素だけで
outside:
  S: external
---

```mermaid
flowchart LR
    S["サーバー"] --> T["テーブル 1 つ分の操作: 開く、走査、検索、行の読み書き、ロック"]
    S --> W["ストレージエンジン全体の操作: トランザクション、DDL、起動とリカバリ"]
```
