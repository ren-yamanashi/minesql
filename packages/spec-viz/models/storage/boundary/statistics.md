---
from:
  - 011_storage/001_boundary/storage_boundary.md#統計
  - 011_storage/001_boundary/storage_boundary.md#担うこと
  - 011_storage/001_boundary/storage_boundary.md#統計と範囲の見積もりの分担
outside:
  AN: external
  IX: storage/btree
  BP: storage/buffer
  O: optimizer
---

```mermaid
flowchart LR
    AN["ANALYZE TABLE / 行の 10% の変更"]
    subgraph se ["ストレージエンジン"]
        PS["永続統計 (行数、インデックスごとのキー値の種類数)"]
        IX["インデックスの B+Tree"]
        BP["バッファプール"]
    end
    O["オプティマイザ"]
    AN -->|"計算し直して保存する"| PS
    PS -->|"行数、キー値の種類数 (キー値 1 つあたりの平均行数の元)"| O
    IX -->|"範囲の行数の見積もり (要求のたびに上から下へ辿り、リーフページの数から見積もる)"| O
    BP -->|"インデックスごとの、バッファプール上のページの割合"| O
```
