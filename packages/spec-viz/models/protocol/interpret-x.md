---
from:
  - 001_protocol/x_protocol.md#メッセージの解釈
---

```mermaid
flowchart LR
    type["メッセージの先頭の種別"]
    gen["種別で読み分ける<br/>(.proto から生成したコードに定義されている)"]
    how["メッセージの読み方"]
    type --> gen
    gen --> how
```
