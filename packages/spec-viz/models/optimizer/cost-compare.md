---
from:
  - 009_optimizer/optimizer.md#コストモデル
at: オプティマイザは、合計の小さい方を選ぶ
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 200}}}%%
    COV["カバリングインデックスで<br/>読むコスト"] --> RANGE["範囲走査のコスト"]
    FETCH["行を引く読み取りのコスト"] --> RANGE
    FIL["条件のフィルタ率"] --> SCAN
    RANGE --> SCAN["走査のコスト (結合の段)"]
    FULL["全件走査のコスト"] --> SCAN
    SCAN --> CMP["走査と等値検索の比較"]
    REF["等値検索の読み取りのコスト"] --> CMP
    EQ["一意キーの等値検索の<br/>読み取りのコスト"] --> CMP
    CMP -->|"選んだ方の読み取りのコスト"| ACC["部分計画のコストと<br/>行数の累積"]
    FIL --> ACC
```
