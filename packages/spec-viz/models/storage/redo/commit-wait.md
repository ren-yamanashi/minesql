---
from:
  - 011_storage/005_redo/redo_log.md#トランザクションのコミット
  - 011_storage/005_redo/redo_log.md#MySQL の設計の要点
at: コミットするスレッドは、同期が済んだ LSN が自分の終了 LSN に届くまで
---

```mermaid
sequenceDiagram
    participant T as コミットするスレッド
    participant W as 書き込みのスレッド
    participant F as 同期のスレッド
    participant N as 同期の通知のスレッド
    T->>W: 起こす
    T->>F: 起こす
    T->>T: スピンの上限回数を決める
    loop 上限回数まで (スピン)
        T->>T: 同期が済んだ LSN を確かめる (CPU を手放さない)
    end
    loop 同期が済んだ LSN が終了 LSN に届くまで
        T->>T: 待ちのイベントで眠る
        opt 同期が済んだ LSN が、待っている LSN に届いた
            N->>T: 同期が済んだ LSN までのイベントを起こす
        end
        T->>T: 時間がたつか起こされると、同期が済んだ LSN を確かめ直す
    end
```
