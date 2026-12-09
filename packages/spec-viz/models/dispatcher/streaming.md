---
from:
  - 003_dispatcher/command_dispatcher.md#実行モデル
  - 003_dispatcher/command_dispatcher.md#構成要素
  - 003_dispatcher/command_dispatcher.md#ディスパッチャが保証する規則
at: 結果は溜め込まずに流す
---

```mermaid
sequenceDiagram
    participant H as リクエストハンドラ
    participant I as 内部セッション
    participant G as デリゲート
    participant C as 接続
    H->>G: ステートメントの実行ごとに作る
    H->>I: ステートメントを渡して実行させる
    Note over H,G: 警告 (e.g. 文字列を数値に変換できず 0 として扱った、値を切り詰めた) は、実行の間、診断領域 (diagnostics_area) に溜まり、実行が終わった後にしか取り出せない
    alt リザルトセットを返すステートメント
        loop カラムごと
            I-->>G: カラム定義 (コールバック)
        end
        G->>C: 全カラムが揃った時点で、カラム定義をまとめて送る
        loop 1 行できるたびに
            I-->>G: 行 (コールバック)
            G->>C: 行を送る
            G->>G: 接続がまだ使えるかを確認する (切断、kill、シャットダウン)
        end
        I-->>G: 完了 (コールバック。警告の数を伝える)
        G->>C: 取得完了メッセージ (FetchDone)
    else リザルトセットを返さないステートメント
        I-->>G: 完了 (コールバック。警告の数を伝える)
    end
    Note over G,C: 実行ステータス (Affected Rows、Last Insert ID、サーバーからのメッセージ、警告) を Notice として送る
    alt 警告がある
        G->>I: 診断領域から警告を取り出す
        G->>C: 警告の Notice
    else 警告がない
    end
    G->>C: 実行ステータスの Notice
    G->>C: 終端メッセージ (StmtExecuteOk)
```
