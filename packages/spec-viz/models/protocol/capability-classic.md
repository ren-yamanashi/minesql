---
from:
  - 001_protocol/x_protocol.md#capability の表現
drawing: tree
---

```mermaid
flowchart TD
    bits["使える機能を表す 32 個のオン / オフのビット"] -- "ビットが立っているときだけ付く" --> extra["追加の項目<br/>(圧縮レベルのような値)"]
```
