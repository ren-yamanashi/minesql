---
from:
  - 010_executor/executor.md#実行計画とイテレータ
  - 010_executor/executor.md#構成要素
---

```mermaid
classDiagram
    direction LR
    class 実行計画 {
        <<ステートメントを実行する間だけ存在する>>
    }
    class イテレータ {
        走査の現在位置
        結合の進み具合
        読んだ行数
        初期化する()
        読む()
    }
    実行計画 "1" *-- "1" イテレータ : ルート
    イテレータ "1" *-- "0..*" イテレータ : 子
```
