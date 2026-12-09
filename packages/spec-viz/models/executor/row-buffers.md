---
from:
  - 010_executor/executor.md#行バッファ
  - 010_executor/executor.md#構成要素
---

```mermaid
classDiagram
    direction LR
    class 開いたテーブル
    class 行バッファ {
        <<開いたテーブルと同じ寿命>>
        カラムの値を並べたバイト列
    }
    開いたテーブル "1" *-- "2" 行バッファ : 読んだ行 / UPDATE の変更前の行
```
