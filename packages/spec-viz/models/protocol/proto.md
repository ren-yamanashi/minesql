---
from:
  - 001_protocol/x_protocol.md#概要
  - 001_protocol/x_protocol.md#Protocol Buffers (protobuf)
---

```mermaid
flowchart LR
    proto[".proto ファイル<br/>(メッセージの構造を型安全に定義する)"]
    code["各言語向けのコネクタ"]
    msg["メッセージ"]
    bin["バイナリ形式のバイト列"]
    proto -- "protoc コンパイラで各言語向けにコンパイルする" --> code
    proto -- "構造を定義する" --> msg
    msg -- "Protocol Buffers でシリアライズする" --> bin
```
