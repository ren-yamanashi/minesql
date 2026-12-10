---
from:
  - 011_storage/001_boundary/storage_boundary.md#定義と行の受け渡し
  - 011_storage/001_boundary/storage_boundary.md#サーバーとストレージエンジンの境界
outside:
  DD: dictionary
  SW: external
  SR: external
---

```mermaid
flowchart LR
    DD["データディクショナリの<br/>定義"]
    SW["サーバー<br/>(挿入・更新)"]
    SR["サーバー<br/>(走査と検索)"]
    subgraph se ["ストレージエンジン"]
        IF["定義から<br/>内部形式を組み立てる"]
        W["サーバーの行形式から<br/>内部形式に変換する"]
        TB["テーブル本体"]
        R["内部形式の行を<br/>サーバーの行形式に<br/>変換する"]
    end
    DD -->|"テーブルを開くときにサーバーが渡す"| IF
    SW -->|"サーバーの行形式の行"| W
    W -->|"書く"| TB
    TB -->|"読む"| R
    R -->|"サーバーの行形式の行"| SR
```
