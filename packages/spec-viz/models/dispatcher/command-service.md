---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#内部セッションでの実行
---

```mermaid
sequenceDiagram
    participant D as ディスパッチャ
    participant S as command service
    participant I as 内部セッション
    participant P as COM_* 層
    participant G as デリゲート
    D->>S: ステートメントを実行し、結果をコールバックで返すことを依頼する
    S->>S: 内部セッションが有効かを確かめる
    S->>I: 実行を渡す
    I->>I: 自分をスレッドに結び付ける
    I->>I: コールバック集を proxy の Protocol として設定する
    I->>P: classic protocol と同じ dispatch_command を呼ぶ
    P-->>G: コールバック (メタデータ、データ、ステータス)
```
