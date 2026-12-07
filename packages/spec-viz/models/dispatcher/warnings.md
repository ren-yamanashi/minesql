---
from:
  - 003_dispatcher/reference/command_dispatcher_spec.md#警告の送出
---

```mermaid
sequenceDiagram
    participant D as ディスパッチャ
    participant H as リクエストハンドラ
    participant G as デリゲート
    participant I as 内部セッション
    participant C as 接続
    H->>I: ステートメントを実行させる
    alt 実行が警告を出して成功した
        I-->>G: 完了 (コールバック。警告の数を伝える)
        G->>C: FetchDone (リザルトセットを送っていれば)
        G->>G: 実行ステータスの Notice と StmtExecuteOk の送出を、実行の完了後まで遅らせる
        I-->>H: 実行が終わる
        G->>I: SHOW WARNINGS を実行する
        G->>C: 警告の Notice (Warning) を警告の数だけ送る
        G->>C: 実行ステータスの Notice
        G->>C: StmtExecuteOk
    else 実行がエラーで終わった
        I-->>G: エラー (コールバック)
        I-->>H: 実行が終わる
        H->>I: SHOW WARNINGS を実行する
        H->>C: 警告の Notice (Warning) を警告の数だけ送る (エラーそのものと重複する 1 件は除く)
        H-->>D: エラーを返す
        D->>C: Error
    end
```
