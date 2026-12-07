---
from:
  - 011_storage/003_buffer/buffer_pool.md#ページクリーナーの 1 周
  - 011_storage/003_buffer/buffer_pool.md#二重書き込みバッファ
  - 011_storage/003_buffer/buffer_pool.md#二重書き込み
at: 1 ページの書き出しでは
---

```mermaid
sequenceDiagram
    participant W as 書き出すスレッド
    participant B as ブロック
    participant R as redo ログ
    participant Q as 二重書き込みのバッチ
    participant D as 二重書き込みファイル
    participant T as データファイル
    W->>B: SX ラッチを取り、I/O の状態を書き出し中に変える
    W->>R: 最新の変更の LSN まで redo ログをディスクに書く
    alt まとめ書き (ページクリーナー)
        W->>Q: ページをバッチに積む
        Note over Q: バッチが満杯になるか、書き出しの区切りが来るまで積む
        W->>D: バッチを書いて同期する
        W->>T: バッチの各ページを書く
    else 単一ページフラッシュ (空きブロックを要求したスレッド)
        W->>D: ページを書いて同期する
        W->>T: ページを書く
    end
    W->>B: クリーン化し、フラッシュリストから除外する
    opt LRU の末尾からの書き出し
        W->>B: フリーリストへ戻す
    end
```
