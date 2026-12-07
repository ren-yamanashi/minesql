---
from:
  - 011_storage/001_boundary/storage_boundary.md#定義と行の受け渡し
  - 011_storage/001_boundary/storage_boundary.md#サーバーとストレージエンジンの境界
---

```mermaid
flowchart LR
    DD["データディクショナリの定義"]
    SW["サーバー (挿入・更新)"]
    SR["サーバー (走査と検索)"]
    subgraph se ["ストレージエンジン"]
        IF["定義から内部形式を組み立てる"]
        W["サーバーの行形式から内部形式に変換する"]
        TB["テーブル本体"]
        R["内部形式の行をサーバーの行形式に変換する"]
    end
    DD -->|"テーブルを開くときにサーバーが渡す"| IF
    SW -->|"サーバーの行形式の行"| W
    W -->|"書く"| TB
    TB -->|"読む"| R
    R -->|"サーバーの行形式の行"| SR
```
