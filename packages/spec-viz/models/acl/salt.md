---
from:
  - 007_acl/acl.md#認証文字列
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    R["乱数で 1 バイトを作る"] --> M["最上位のビットを 0 にする<br/>(& 0x7F)"]
    M --> Q{"結果が 0x00 か<br/>$ (0x24) か"}
    Q -- "はい" --> A["1 を足す"]
    Q -- "いいえ" --> K["salt の 1 バイトにする"]
    A --> K
```
