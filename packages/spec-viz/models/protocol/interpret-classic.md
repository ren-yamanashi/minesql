---
from:
  - 001_protocol/x_protocol.md#メッセージの解釈
---

```mermaid
flowchart LR
    bytes["レスポンスのバイト列"]
    hand["直前に送ったコマンドで読み分ける<br/>(クライアントが手で実装する)"]
    meaning["バイト列の意味"]
    bytes --> hand
    hand --> meaning
```
