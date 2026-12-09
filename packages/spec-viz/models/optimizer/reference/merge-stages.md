---
from:
  - 009_optimizer/reference/optimizer_spec.md#行の位置の集合のコスト
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 240}}}%%
    N["n 個の行の位置を、<br/>要素の数の上限が M の木に入れる<br/>(満杯の木の数 k = floor(n / M)、<br/>最後の木の要素の数 l = n mod M)"] --> A{"l = 0 か"}
    A -- "はい" --> A1["満杯の木を 1 つ<br/>最後の木とみなす<br/>(k を 1 減らし、l = M)"]
    A -- "いいえ" --> L{"k + 1 > 15 か"}
    A1 --> L
    L -- "はい" --> S1["j = ceil(max(k + 1 − 10, 0) / 7)<br/>回、7 個の木を 1 つにまとめる<br/>(まとめる要素の数 E = 7M、<br/>木の数 B = 7)"]
    S1 --> S2["残りの満杯の木 k − 7j 個と<br/>最後の木を 1 つにまとめる<br/>(まとめる要素の数<br/>E = (k − 7j) × M + l、<br/>木の数 B = k − 7j + 1)"]
    S2 --> S3["l = l + (k − 7j) × M、<br/>M = 7M、k = j とする"]
    S3 --> L
    L -- "いいえ" --> F["k + 1 個の木を<br/>1 つにまとめる<br/>(まとめる要素の数<br/>E = k × M + l、木の数 B = k + 1)"]
```
