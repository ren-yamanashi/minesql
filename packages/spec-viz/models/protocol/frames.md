---
from:
  - 001_protocol/x_protocol.md#補足
  - 001_protocol/x_protocol.md#メッセージ構造 (フレーム)
---

```yaml
ranges:
  axis: 受信側に届くバイトの並び
  length: 20
  rows:
    - name: フレーム
      spans:
        - { from: 0, to: 8, name: フレーム 1, text: protobuf メッセージ 1 個 }
        - { from: 8, to: 14, name: フレーム 2, text: protobuf メッセージ 1 個 }
        - { from: 14, to: 20, name: フレーム 3, text: protobuf メッセージ 1 個 }
    - name: TCP のパケット
      spans:
        - { from: 0, to: 5, name: パケット 1 }
        - { from: 5, to: 20, name: パケット 2 }
  brackets:
    - over: フレーム 1
      label: 1 つのフレームが複数のパケットに分かれて届く
    - over: パケット 2
      label: 複数のフレームが 1 つのパケットで届く
```
