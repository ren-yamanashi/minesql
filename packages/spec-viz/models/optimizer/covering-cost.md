---
from:
  - 009_optimizer/optimizer.md#コストモデル
at: "`1 ページのキーの数 = floor"
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 320}}}%%
    K["1 ページのキーの数 =<br/>floor(16384 / 2 / (キーの長さ + 主キーの長さ)) + 1"] --> N["読むページ数 =<br/>(行数 + 1 ページのキーの数 − 1)<br/>/ 1 ページのキーの数"]
    N --> C["カバリングインデックスで読むコスト =<br/>読むページ数 × Pi(1)"]
```
