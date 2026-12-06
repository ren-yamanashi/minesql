# コネクションハンドラー

- X Plugin のうち、接続の受付からセッションの確立・切断までを担う部分の仕様
- クライアントと直接やり取りする部分で、接続の受付、認証の進行、メッセージの読み書きなどを担う

## 責務

- listen ソケットを準備し、クライアントからの接続を受け付ける
- 同時接続数を数え、上限に達していれば接続を拒否する
- 受け付けた接続にワーカースレッドを割り当てる (接続受付時にワーカースレッドプールから取り出し、切断後にプールに戻す)
- 接続の状態 (受付 → 認証 → 稼働 → 終了) を管理する
- 認証前は、capability の取得と設定、認証、接続を閉じる要求だけを受け付け、他のメッセージはエラーにして接続を閉じる
- capability `tls` を `true` に設定されたら、同じ接続を TLS に切り替える
- 接続を受け付けたときにセッションを作り、セッションが閉じられたら認証待ちの新しいセッションを作る
- 認証を進める (認証メカニズムに沿ったやり取りの進行、アカウント情報との照合など)
- 接続確立、アイドル、読み取り、書き込みのタイムアウトを監視し、超過した接続を閉じる
- kill とシャットダウンのときに接続を強制的に閉じる
- 接続、セッション、スレッドに関する状態変数を更新する

## 構成要素

コネクションハンドラーの振る舞いの主体となる構成要素は 3 つ

- サーバー: クライアントからの接続要求を受け入れるかどうかを決め、受け入れた接続の一覧を持つ
- 接続: フレームを読み書きし、接続の状態を管理する
- セッション: 認証を進め、認証後は認証したアカウントを実行ユーザーとしてコマンドをディスパッチャに渡す

```mermaid
flowchart TD
    subgraph S["サーバー"]
        subgraph C["接続"]
            N["セッション"]
        end
    end
    N -->|"セッションの開始時に開き、終了時に閉じる"| I["内部セッション"]
    N -->|"認証後のコマンドを渡す"| D["コマンドディスパッチャ"]
```

### サーバー (Server)

- 接続を受け入れるかどうかを決め、受け入れた接続の一覧を管理する
  - この接続一覧は、接続数の上限の判定、kill、シャットダウン時の一斉通知に使う
- 起動から終了までの稼働状態を持ち、終了中は新しい接続を受け入れない

### 接続 (Client)

- サーバーが受け付けた接続 1 本につき 1 つ生まれ、X Plugin はこれを Client と呼ぶ
- バイト列をフレームとして読み書きし、接続の状態 (受付済み → 認証中 → 稼働中 → 終了) を管理する
- 認証前のメッセージは自分で処理し、認証後はセッションに渡す
- セッションを持ち、セッションが閉じられたら認証待ちの新しいセッションを作る
  - セッションを閉じても接続は残り、認証待ちの新しいセッションを伴って再認証を待つ

### セッション (Session)

- 接続の受付時に作られ、最初は認証中 (`authenticating`) の状態で、認証のメッセージだけを受け付ける
- 認証のやり取りを進め、成功すると認証したアカウントを内部セッションの実行ユーザーにして、コマンド受付中 (`ready`) の状態になる (メカニズムごとの処理は認証ハンドラに委ねる)
- 認証後は、受け取ったコマンドをコマンドディスパッチャに渡す
- どの種類の Notice を送るかの設定を持つ (管理コマンド `enable_notices` / `disable_notices` で変わり、コマンドディスパッチャがレスポンスを組み立てるときに参照する)
- 内部セッションを持ち、セッションの開始時に開き、終了時に閉じる
  - セッションは、クライアントとの認証のやり取りと、認証後のコマンドの受け渡しを担うプロトコル側の部分で、SQL は実行しない
  - 内部セッションは、ステートメントをパーサーで解析し、プリペアしてから実行するサーバー本体側の部分

## スレッドモデル

構成要素の処理を実行するスレッドは 2 種類ある

- acceptor スレッド
  - `network` という名前のスケジューラ (スレッドの集まり) が動かすタスクの 1 つで、listen ソケットのイベントループを回し、accept とタイマー (接続タイムアウトの監視、終了したワーカーの回収) を処理する
  - 同じスケジューラは、Notice を配る broker のタスクも別のスレッドで動かす
- ワーカースレッド (スケジューラ名 `work`)
  - 接続 1 本の処理全体 (受付後の初期化から切断まで) を 1 つのタスクとして実行する
    - タスクは接続が閉じるまで終わらないため、接続 1 本がワーカースレッド 1 本を接続中ずっと占有する (thread-per-connection)
    - スレッドは同時接続数に応じて増減するプールから割り当て、切断後のアイドルスレッドを次の接続に再利用する (classic protocol の thread cache と同じ役割)
    - したがって同時接続数の上限を決めるのは `mysqlx_max_connections` で、`mysqlx_min_worker_threads` はスレッド数の上限ではない

```mermaid
sequenceDiagram
    box クライアント側
        participant C as クライアントプログラム
    end
    box サーバー側 › X Plugin (コネクションハンドラー)
        participant A as acceptor スレッド
        participant W as ワーカースレッド
    end
    box サーバー側 › X Plugin の外
        participant S as srv_session API
    end
    Note over A,S: 同一の mysqld プロセス
    C->>A: TCP 接続
    A->>A: 接続を受け付け (accept)、接続数上限の確認、接続一覧に登録
    A->>W: 接続の処理をタスクとして投入
    W->>S: 内部セッションを開く (THD の確保)
    W-->>C: Notice: ServerHello
    loop 接続が閉じるまで
        C->>W: リクエスト
        W->>S: 実行
        W-->>C: レスポンス
    end
    W->>W: 接続一覧から除去
    W->>S: 内部セッションを閉じる (接続オブジェクトの破棄時)
```

## 処理の流れ

起動から終了までの全体像

```mermaid
flowchart TD
    subgraph startup ["起動"]
        S1["待ち受けの準備 (socket / bind / listen)"] --> S2["ワーカースレッドプールの起動"]
    end
    subgraph acceptor ["acceptor スレッド"]
        A1["接続の待ち受け"] --> A2["接続を受け付ける (accept)"]
        A2 --> A3{"受け入れ判定"}
        A3 -- "終了中 / 接続数が上限" --> A4["ソケットを閉じる (close)"]
        A3 -- "受理" --> A5["接続を作って一覧に登録し、ワーカーにタスクを投入"]
        A4 --> A1
        A5 --> A1
        A1 -- "シャットダウン" --> A6["待ち受けを終了し、listen ソケットを閉じる (close)"]
    end
    subgraph worker ["ワーカースレッド"]
        W1["内部セッションを用意し、ServerHello (Notice) を送る"] --> W2["認証 (capability の交換を含む)"]
        W2 -- "成功" --> W3["コマンド処理: リクエストを読み (recv)、セッションに渡し、レスポンスを返す (send)"]
        W3 -- "次のリクエスト" --> W3
        W3 -- "セッションを閉じる <br /> / リセット (keep_open なし)" --> W2
        W2 -- "認証失敗が上限に達した / 不正なメッセージ" --> W4["終了: ソケットを閉じ (close)、後始末して一覧から除去"]
        W3 -- "接続を閉じる / 致命的エラー" --> W4
    end
    S2 --> A1
    A5 -. "タスク" .-> W1
    X["タイムアウト / kill / シャットダウン"] -.-> W4
```

## 接続とセッションの状態遷移

- 接続 (Client) の状態
  - 生成直後 (`invalid`): acceptor スレッドが接続オブジェクトを作ってから、ワーカースレッドで受付処理が始まるまで
  - 受付済み (`accepted`): 受付処理が済み、capability の交換、認証の開始、接続を閉じるリクエストを受け付ける (セッションのリセットリクエストは無視する)
  - 初回認証中 (`authenticating_first`): 認証のやり取りをセッションに転送している
  - 稼働中 (`running`): 認証済みで、コマンドをセッションに渡す
  - セッション再生成後 (`accepted_with_session`): 一度セッションを閉じ、新しいセッションを用意した後の状態
    - 接続属性の設定と認証を受け付け、再認証が成功した後はコマンドも受け付ける
    - 再認証が成功しても接続の状態はこのままで、認証待ちか稼働中かはセッションの状態で判定される
    - 稼働中を前提にした処理 (アイドル中の kill の検知、kill / シャットダウン時の警告の Notice) は働かず、未認証の接続向けの接続タイムアウトの対象にもならない
  - 終了中 (`closing`) → 終了 (`closed`): ソケットを閉じ、後始末をして接続一覧から消える
- セッションの状態
  - 認証中 (`authenticating`): 認証メッセージだけを受け付ける
  - コマンド受付中 (`ready`)
  - 終了中 (`closing`)
- 状態を動かす出来事
  - クライアントからのメッセージ: 認証の開始と成功、セッションを閉じる / リセットする、接続を閉じる
  - サーバー側の判断: タイムアウト、kill、シャットダウン、致命的エラー
  - どの経路も最終的には終了中 (`closing`) の状態に至り、後始末は 1 箇所で行われる

```mermaid
stateDiagram-v2
    [*] --> invalid: 接続を受け付け (accept)
    invalid --> accepted: 受付処理
    invalid --> closing: 接続タイムアウト
    accepted --> authenticating_first: AuthenticateStart
    accepted --> closing: Connection.Close / 不正なメッセージ / 接続タイムアウト
    authenticating_first --> running: 認証成功
    authenticating_first --> closing: 認証失敗が上限に達した / 未知のメカニズム / 接続タイムアウト
    running --> accepted_with_session: Session.Close / Session.Reset (keep_open なし)
    running --> closing: Connection.Close / タイムアウト / 致命的エラー
    accepted_with_session --> accepted_with_session: 再認証成功 → コマンド処理 → Session.Close / Session.Reset (keep_open なし)
    accepted_with_session --> closing: 認証前の不正なメッセージ / 認証失敗が上限に達した / Connection.Close / タイムアウト / 致命的エラー
    closing --> closed: 後始末
    closed --> [*]
    note left of closing
        kill とシャットダウンは、受付済み以降の
        どの状態からも closing へ遷移する
    end note
```

## TLS への切り替え

- MySQL での仕様
  - capability `tls` は、次の 2 つを満たす接続でだけ `CapabilitiesGet` の一覧に出る
    - サーバーが TLS を使える (起動時に証明書と秘密鍵を読み込めた)
    - 接続が TCP、TLS、Unix ソケットのどれか
  - `tls` の値は、接続が TLS なら `true`、そうでなければ `false`
  - クライアントが `CapabilitiesSet` で `tls` を `true` にすると、次の順に進む
    1. サーバーは `Ok` を送る
    2. サーバーは、同じソケットの上で TLS のハンドシェイクを始める
    3. ハンドシェイクが成功したら、接続の種類を TLS にする
  - クライアントは、`Ok` を受け取ってからハンドシェイクを始める
  - ハンドシェイクの待ち時間の上限は、接続確立の上限と読み取りの上限の小さい方
  - ハンドシェイクが失敗したら、サーバーは接続を閉じる
  - TLS になった接続は安全な接続で、`authentication.mechanisms` に `PLAIN` が加わる
  - 次の設定は、エラー `ER_X_CAPABILITIES_PREPARE_FAILED` ([エラーの一覧](../errors/errors.md#接続と-capability)) を返し、接続はそのまま残る

| 接続の状態 | `CapabilitiesSet` の `tls` の値 | 結果 |
| --- | --- | --- |
| TLS でない、サーバーが TLS を使える | `true` | `Ok` の後に TLS に切り替える |
| TLS でない、サーバーが TLS を使える | `false` | エラー |
| TLS | `true` または `false` | エラー |
| サーバーが TLS を使えない | `true` または `false` | エラー (`tls` は一覧に出ない) |

- MySQL での仕様 (証明書と秘密鍵)
  - X Plugin のシステム変数 `mysqlx_ssl_cert` と `mysqlx_ssl_key` で、PEM 形式のファイルを与える
  - X Plugin の TLS の変数が 1 つも設定されていなければ、サーバー本体の TLS の設定を使う
  - TLS のバージョンは、サーバー本体のシステム変数 `tls_version` の値を使う
- MineSQL 特有の仕様
  - 証明書と秘密鍵は、設定ファイルの `mysqlx_ssl_cert` と `mysqlx_ssl_key` で与える
    - MySQL はこれらがなければサーバー本体の設定を使うが、MineSQL はサーバー本体の TLS の設定を持たない
    - 設定ファイルに証明書と秘密鍵がなければ、MineSQL は TLS を使えないサーバーとして動く
  - TLS のバージョンは、設定ファイルの `tls_version` で与える (MySQL はサーバー本体のシステム変数 `tls_version` の値を使う)
  - 証明書の自動生成と、クライアント証明書の検証は持たない

## タイムアウトと上限の種類

コネクションハンドラーは以下を守る

- 接続確立の上限: 接続してから認証を終えるまでの時間に上限を設け、未認証の接続がスレッドを占有し続けるのを防ぐ
- アイドルの上限: 次のリクエストを待つ時間に上限を設け、放置された接続を回収する (対話的な接続には別の上限を使う)
- 読み書きの上限: 1 つのメッセージの読み取りと書き込みにかかる時間にそれぞれ上限を設け、途中で止まった接続を切る
- メッセージ長の上限: 過大なフレームを受け付けない
- 接続数の上限: 同時接続数が上限に達したら受け付けない

強制的に接続を閉じる経路は kill (管理コマンドまたは `KILL` ステートメントによる他の接続の切断、または自分自身の切断) とサーバーのシャットダウンの 2 つで、いずれの場合も状態を終了中 (`closing`) へ遷移する

## 参考資料

- [WL#8338: X Plugin](https://dev.mysql.com/worklog/task/?id=8338)
- [MySQL Connection Handling and Scaling](https://dev.mysql.com/blog-archive/mysql-connection-handling-and-scaling/)
- [MySQL 8.4 Reference Manual: Connection Interfaces](https://dev.mysql.com/doc/refman/8.4/en/connection-interfaces.html)
- [MySQL 8.4 Reference Manual: X Plugin](https://dev.mysql.com/doc/refman/8.4/en/x-plugin.html)
