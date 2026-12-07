---
from:
  - 009_optimizer/reference/optimizer_spec.md#行数の見積もりの初期値
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 240}}}%%
    A{"定数テーブルか"} -- "はい" --> C["行数 1、<br/>読み取りのコスト P(1)"]
    A -- "いいえ" --> T["行数はテーブルの行数、<br/>読み取りのコストは<br/>全件走査のコスト"]
    T --> R{"範囲オプティマイザが<br/>より安い候補を返したか"}
    R -- "はい" --> Q["その候補の行数とコストで<br/>置き換える"]
    R -- "いいえ" --> K["置き換えない"]
```
