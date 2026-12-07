---
from:
  - 009_optimizer/optimizer.md#コストモデル
  - 009_optimizer/optimizer.md#MySQL の設計の要点
at: 以下の式は MySQL と MineSQL で同じ
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 200}}}%%
    P["ページ読み取りのコスト"] --> U
    subgraph U["ページ読み取りのコストを使う式"]
        FULL["全件走査のコスト"]
        COV["カバリングインデックスで<br/>読むコスト"]
        FETCH["行を引く読み取りのコスト"]
        CAP["等値検索のコストの上限"]
        REF["等値検索の読み取りのコスト"]
        EQ["一意キーの等値検索の<br/>読み取りのコスト"]
        FULL --> CAP
        COV --> REF
        FETCH --> REF
        CAP --> REF
    end
```
