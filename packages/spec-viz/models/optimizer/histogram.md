---
from:
  - 009_optimizer/optimizer.md#ヒストグラム
---

```mermaid
classDiagram
    class ヒストグラム {
        種類: singleton / equi-height
        NULL の行の割合
        サンプリングの割合
        指定したバケットの数: 1〜1024、既定 100
        値を比べる照合順序
        作った日時
        ANALYZE TABLE で自動で作り直すかの印
    }
    class バケット {
        累積の割合
    }
    class SB["singleton のバケット"] {
        値
    }
    class EB["equi-height のバケット"] {
        下限: その値を含む
        上限: その値を含む
        値の種類数の見積もり
    }
    ヒストグラム *-- バケット : 値の順に並べて持つ
    バケット <|-- SB
    バケット <|-- EB
```
