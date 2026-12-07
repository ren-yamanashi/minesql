---
from:
  - 007_acl/acl.md#認証文字列
---

```mermaid
flowchart TD
    %%{init: {"flowchart": {"wrappingWidth": 260}}}%%
    B["1. B = H(P + S + P)"] --> A["2. A = H(P + S + rep(B, p) + X)"]
    A --> DP["3. DP = H(P を p 回並べたもの)、<br/>Pseq = rep(DP, p)"]
    DP --> DS["4. DS = H(S を 16 + A[0] 回<br/>並べたもの)、<br/>Sseq = rep(DS, 20)"]
    DS --> C0["5. C = A、i = 0 とする"]
    C0 --> CH["i から x を作り、C = H(x) とする"]
    CH --> I["i に 1 を足す"]
    I --> Q{"i が R になったか"}
    Q -- "いいえ" --> CH
    Q -- "はい" --> O["6. 最後の C (32 バイト) を<br/>43 文字にする"]
```
