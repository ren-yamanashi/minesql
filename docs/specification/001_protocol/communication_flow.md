# X Protocol の通信の流れ

## 全体像

1 つの接続は「接続確立 → capability ネゴシエーション → 認証 → コマンド実行 → 終了」という流れになる

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: 接続
    Note over C,S: 1. 接続確立 (サーバーが accept)
    S-->>C: Notice: ServerHello (リクエストへのレスポンスではない)
    Note over C,S: 2. capability ネゴシエーション (任意)
    C->>S: capability 一覧のリクエスト (CapabilitiesGet)
    S-->>C: capability 一覧 (Capabilities)
    C->>S: capability の変更 (CapabilitiesSet)
    S-->>C: 成功レスポンス (Ok)
    Note over C,S: 3. 認証 (セッション確立)
    C->>S: 認証開始 (AuthenticateStart)
    opt メカニズムに応じた追加データ交換
        S-->>C: 追加の認証データ (AuthenticateContinue)
        C->>S: 追加の認証データ (AuthenticateContinue)
    end
    S-->>C: 認証成功 (AuthenticateOk)
    Note over C,S: 4. コマンドフェーズ (SQL 実行など)
    Note over C,S: 5. 終了
    C->>S: 接続終了 (Connection.Close)
    S-->>C: 成功レスポンス (Ok "bye!")
    Note over C,S: サーバーが TCP 接続を切断
```

### 1. 接続確立

- クライアントがサーバーの X Protocol 用ポート (デフォルトで 33060) に TCP または Unix ソケットで接続する
- サーバーは接続を受け付けると、クライアントのメッセージを待たずに `ServerHello` の Notice を送る

### 2. capability ネゴシエーション (任意)

- capability とは「この接続で何ができるか」を表す名前付きの設定値
  - 例: TLS を使うか、どの認証メカニズムが使えるか、クライアントが対話型か
- クライアントは capability の一覧を取得し、必要なら変更を要求する (例: TLS 接続への切り替え)
- この手続きは認証より前にだけ行える
  - 認証後に送ると、ディスパッチャが扱えないメッセージとして `Error` (`ER_UNKNOWN_COM_ERROR`) が返る
- MineSQL が capability の一覧で返す capability は次のとおり

| 名前                        | 値の型           | 変更 | 意味                                                                 |
| --------------------------- | ---------------- | ---- | -------------------------------------------------------------------- |
| `tls`                       | bool             | 可   | `true` を設定すると接続を TLS に切り替える                           |
| `authentication.mechanisms` | 文字列の `Array` | 不可 | この接続で使える認証メカニズムの一覧 (安全な接続かどうかで変わる)    |
| `doc.formats`               | 文字列           | 不可 | 固定値 `"text"`                                                      |
| `client.interactive`        | bool             | 可   | クライアントが対話型かどうかをサーバーに伝える                       |
| `node_type`                 | 文字列           | 不可 | 固定値 `"mysql"`                                                     |
| `client.pwd_expire_ok`      | bool             | 可   | 期限切れパスワードのアカウントでの接続をクライアントが扱えるかどうか |

- MineSQL は圧縮を持たないので、MySQL が返す `compression` は返さない

### 3. 認証 (セッション確立)

- クライアントが使いたい認証メカニズムを指定して認証を開始する
- メカニズムによっては追加の認証データの往復がある
  - 例: チャレンジレスポンス方式では、サーバーが送るチャレンジに対して、クライアントがパスワードから計算した値を返す (パスワードそのものは送らない)
- 認証が成功するとセッションが確立し、コマンドを送れるようになる

### 4. コマンドフェーズ

- クライアントが SQL 実行などのリクエストを送り、サーバーのレスポンスを受け取ることを繰り返す (詳細は後述)

### 5. 終了

- クライアントが接続の終了を送ると、サーバーはそれに対応するレスポンスを返した後 TCP 接続を切る
- 接続を維持したままセッションだけを閉じ、再認証して同じ接続を使い回すこともできる
  - セッションを閉じた後の接続は認証待ちの状態に戻り、認証以外のリクエストは基本的に受け付けない

## SQL 実行の流れ

- 1 つの SQL 実行リクエストに対して「カラム定義 → 行データ → 取得完了メッセージ → 実行ステータスの Notice → 実行完了」という一連のレスポンスが返る
- 警告や Affected Rows などの実行ステータスは、リザルトセット (カラム定義、行データ、取得完了メッセージ) とは別の Notice で届く
- リザルトセットを返さないステートメント (`INSERT` など) では `ColumnMetaData` / `Row` / `FetchDone` は送られず、Notice と `StmtExecuteOk` だけが返る
- Notice の内訳と順序
  - `ROWS_AFFECTED` はステートメントの種類によらず常に送られる
  - `GENERATED_INSERT_ID` は値が 0 より大きいときだけ、`PRODUCED_MESSAGE` はサーバーからのメッセージがあるときだけ送られる
  - 警告がある場合は、これらの前に警告の Notice がまとめて送られる

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: SQL 実行リクエスト (StmtExecute: stmt = "SELECT ...")
    loop カラム数分
        S-->>C: カラム定義 (ColumnMetaData)
    end
    loop 行数分
        S-->>C: 行データ (Row)
    end
    S-->>C: 取得完了メッセージ (FetchDone)
    S-->>C: Affected Rows の Notice (ROWS_AFFECTED)
    S-->>C: 実行完了 (StmtExecuteOk)
```

### カラム定義の値

- サーバーは、リザルトセットのカラムごとに `ColumnMetaData` を 1 つ送る
- `ColumnMetaData` の各フィールドに入れる値は、カラムの値の型で決まる
- MineSQL の値の型は、`INT`、`VARCHAR`、`VARBINARY`、浮動小数点数の 4 つ
  - 浮動小数点数は式の結果にだけ現れ、カラムの型にはない

| 値の型                  | `type`       | `length`                        | `collation`                    | `fractional_digits`                        |
| ----------------------- | ------------ | ------------------------------- | ------------------------------ | ------------------------------------------ |
| `INT` のカラム          | `SINT` (1)   | 11                              | 入れない                       | 入れない                                   |
| `VARCHAR(n)` のカラム   | `BYTES` (7)  | 4 × n                           | 255                            | 入れない                                   |
| `VARBINARY(n)` のカラム | `BYTES` (7)  | n                               | 63                             | 入れない                                   |
| 整数の式                | `SINT` (1)   | 式の表示の最大の長さ            | 入れない                       | 入れない                                   |
| 文字列の式              | `BYTES` (7)  | 式の表示の最大の長さ (バイト数) | 式の照合順序の番号 (255 か 63) | 入れない                                   |
| 浮動小数点数の式        | `DOUBLE` (5) | 式の表示の最大の長さ            | 入れない                       | 式の小数部の桁数 (桁数が決まらない式は 31) |

- `length` はカラムの値を文字列で表すときの最大のバイト数
  - `INT` の 11 は、`-2147483648` の 11 文字に当たる
  - `VARCHAR(n)` は n 文字までを持ち、utf8mb4 の 1 文字は最大 4 バイトなので 4 × n になる
  - `VARBINARY(n)` は n バイトまでを持つので n になる
  - 式の表示の最大の長さは、プリペアが式の型と一緒に決める
- `collation` は文字列の照合順序の番号を入れる
  - MineSQL は utf8mb4_0900_ai_ci の 255 と binary の 63 だけを使う
  - binary の 63 は、`VARBINARY` のカラムと、照合順序が binary になる式に入れる (e.g. `SELECT 0x41`、`SELECT _binary'a'`)
  - MySQL は文字の文字列にはセッションの文字セットの設定から番号を決め、binary の値には常に 63 を入れる
- `VARCHAR` と `VARBINARY` の値を行データで送るときの詰め方は、[行データの値](#行データの値) に置く
- `content_type` は入れない (MySQL も `VARBINARY` には入れず、JSON、GEOMETRY、日付と日時の値にだけ入れる)
- `catalog` には `"def"` を入れる
- `schema`、`table`、`original_table`、`name`、`original_name` には、次の値を入れる
  - `name`: 別名があれば別名、なければカラム名または式の文字列
  - `original_name`: 別名を付ける前のカラム名 (式なら空)
  - `table` / `original_table`: テーブルの別名と元の名前 (式なら空)
  - `schema`: テーブルのスキーマ名 (式なら空)
- `compact_metadata` が `true` なら、`type` だけを入れる

#### flags

- `flags` は、カラムの定義から次のビットを立てる

| ビット | 名前             | 立てる条件                                                                    |
| ------ | ---------------- | ----------------------------------------------------------------------------- |
| 0x0010 | `NOT_NULL`       | カラムが NULL を持てない (MineSQL のカラムは全て当たる)                       |
| 0x0020 | `PRIMARY_KEY`    | カラムが主キーに含まれる                                                      |
| 0x0040 | `UNIQUE_KEY`     | カラムが、主キー以外のユニークインデックスの唯一のカラム                      |
| 0x0080 | `MULTIPLE_KEY`   | カラムが、主キー以外のインデックスの先頭のカラムで、`UNIQUE_KEY` に当たらない |
| 0x0100 | `AUTO_INCREMENT` | カラムが `AUTO_INCREMENT` を持つ                                              |

- 式には `NOT_NULL` だけを立てる
  - 式が NULL を返しえないときに立て、返しうるかはプリペアが決める
- 立てるビットが 1 つもなければ、`flags` を入れない
- 型ごとのビット (0x0001) は、MineSQL の値の型では立たない
  - `UINT` の zerofill、`DOUBLE` の unsigned など、MineSQL にない属性のビットのため

#### 例

- 仮定
  - スキーマ `db1` に `CREATE TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(10), INDEX (name))` がある
  - `StmtExecute` で `SELECT id, name FROM t` を送る
- 1 つ目の `ColumnMetaData` (`id`)
  - `type` = `SINT`、`length` = 11
  - `name` = `original_name` = `"id"`、`table` = `original_table` = `"t"`、`schema` = `"db1"`、`catalog` = `"def"`
  - `flags` = 0x0130 (`NOT_NULL` 0x0010 + `PRIMARY_KEY` 0x0020 + `AUTO_INCREMENT` 0x0100)
- 2 つ目の `ColumnMetaData` (`name`)
  - `type` = `BYTES`、`length` = 40 (4 × 10)、`collation` = 255
  - `name` = `original_name` = `"name"`、`table` = `original_table` = `"t"`、`schema` = `"db1"`、`catalog` = `"def"`
  - `flags` = 0x0090 (`NOT_NULL` 0x0010 + `MULTIPLE_KEY` 0x0080)

### 行データの値

- `Row` は、カラムごとのバイト列の並び
- 各値の詰め方は、そのカラムの `ColumnMetaData` の `type` で決まる
- SQL の NULL は、長さ 0 のバイト列で送る

| `type`       | MySQL の型                                            | MineSQL の値の型                             | 値の詰め方                                    |
| ------------ | ----------------------------------------------------- | -------------------------------------------- | --------------------------------------------- |
| `SINT` (1)   | TINYINT 〜 BIGINT                                     | `INT` のカラム、整数の式                     | 可変長エンコードした符号付き 64 ビット整数    |
| `DOUBLE` (5) | DOUBLE                                                | 浮動小数点数の式                             | protobuf の `double`                          |
| `BYTES` (7)  | CHAR / VARCHAR / TEXT / BLOB / BINARY / GEOMETRY など | `VARCHAR` / `VARBINARY` のカラム、文字列の式 | バイト列の末尾に `0x00` を 1 バイト足したもの |

- `BYTES` の末尾の `0x00` は、NULL (長さ 0 のバイト列) と空文字列 (長さ 1 のバイト列) を区別するためのもの
- 例: `SELECT 1 AS id, 'Alice' AS name` の `Row` のペイロードは `0a 01 02 0a 06 41 6c 69 63 65 00` の 11 バイト
  - `0a 01 02`: 1 つ目のカラムの値 (長さ 1) で、`SINT` なので zigzag デコードして `0x02` = 1
  - `0a 06 41 6c 69 63 65 00`: 2 つ目のカラムの値 (長さ 6) で、"Alice" の 5 バイト + 終端の `0x00`

### 実行ステータスの Notice の値

- 実行ステータスは `SessionStateChanged` の Notice で送る
  - どの Notice も、スコープは `LOCAL` (スコープの意味は [メッセージのやり取りの規則](#メッセージのやり取りの規則))

| `param`                   | 送る条件                           | 値                        |
| ------------------------- | ---------------------------------- | ------------------------- |
| `ROWS_AFFECTED` (4)       | 常に                               | Affected Rows (`V_UINT`)  |
| `GENERATED_INSERT_ID` (3) | 値が 0 より大きいとき              | Last Insert ID (`V_UINT`) |
| `PRODUCED_MESSAGE` (10)   | サーバーからのメッセージがあるとき | メッセージ (`V_STRING`)   |

- Last Insert ID は、`AUTO_INCREMENT` のカラムがあるテーブルへの `INSERT` で決まる
  - ステートメントが値を採番したなら、最初に採番した値
  - 採番せずに行を挿入したなら (全ての行が値を指定した)、最後に挿入した行の `AUTO_INCREMENT` のカラムの値
  - `AUTO_INCREMENT` のカラムがないテーブルや、行を挿入しなかった `INSERT` では 0
  - `INSERT` 以外のステートメントでは 0
- 次のステートメントは、`PRODUCED_MESSAGE` でメッセージを送る
  - 値の並び (`VALUES` の括弧) が 2 つ以上の `INSERT`: `Records: %ld  Duplicates: %ld  Warnings: %ld`
  - `UPDATE`: `Rows matched: %ld  Changed: %ld  Warnings: %ld`
  - どちらも、項目の間の空白は 2 つ
- 例
  - 仮定: 上の例のテーブル `t` が空で、`AUTO_INCREMENT` の次の値が 1
  - `INSERT INTO t (name) VALUES ('a'), ('b')` は、`id` に 1 と 2 を採番する
  - Notice は `ROWS_AFFECTED` = 2、`GENERATED_INSERT_ID` = 1、`PRODUCED_MESSAGE` = `Records: 2  Duplicates: 0  Warnings: 0` の順に届く

## メッセージのやり取りの規則

- やり取りは「シーケンス」という単位で進む
  - シーケンスとは、クライアントの 1 つのリクエストと、それに対するサーバーの一連のレスポンス
    - 一連のレスポンスの最後に来る終端メッセージは、リクエストの種類ごとに決まっている\
      (`StmtExecute` なら `StmtExecuteOk`、`AuthenticateStart` なら `AuthenticateOk`、失敗したときは `Error` など)
  - フレームやパケットの分割とは関係なく、どのリクエストにどのメッセージが属するかの区切り
  - 例
    - `StmtExecute` (SELECT) を 1 つ送ると、`ColumnMetaData` × カラム数 → `Row` × 行数 → `FetchDone` → Notice → `StmtExecuteOk` が返る (このリクエスト 1 つとレスポンス全部で 1 つのシーケンス)
    - `CapabilitiesGet` → `Capabilities` の 1 往復で 1 つのシーケンス
    - `AuthenticateStart` から `AuthenticateOk` (または `Error`) までが 1 つのシーケンス
- シーケンスは必ずクライアントのリクエスト (認証の開始、SQL の実行など) で始まる
- シーケンスの終わり方は以下の 2 通り
  - 一連のレスポンスが末尾まで届いて正常終了する
  - サーバーがエラーを返して中断する
- エラーの深刻度は以下の 2 段階
  - 継続可能なエラー: 実行中のシーケンスは中断されるが、セッションは継続する
  - 致命的なエラー: サーバーは以降のリクエストを処理しないので、クライアントは接続を閉じる
- クライアントは前のレスポンスを待たずに次のリクエストを送ってよい
- サーバーはリクエストへのレスポンスとは別に、Notice を送ることがある
- Notice は外枠の `Frame` で送られ、`Frame` は `type` / `scope` / `payload` を持つ
  - `payload` には、`type` に応じたメッセージが入る
- Notice は、`scope` の値で次の 2 つに分かれる
  - `LOCAL`: 実行中のシーケンスに関する Notice (SQL 実行で発生した警告や Affected Rows など) で、シーケンスの途中に挟まれて送られるもの
    - 実行中のシーケンスがないときに届いた `LOCAL` の Notice は、クライアントが無視する
  - `GLOBAL`: シーケンスとは無関係な Notice (接続直後の `ServerHello` など) で、いつでも送られうるもの
- 2 つのリクエストを続けて送ったときのやり取りは次のとおり

```mermaid
sequenceDiagram
    participant C as クライアント
    participant S as サーバー
    C->>S: 1 つ目のリクエスト (StmtExecute)
    C->>S: 2 つ目のリクエスト (StmtExecute、1 つ目のレスポンスを待たない)
    Note over C,S: 1 つ目のシーケンス
    S-->>C: 結果 (ColumnMetaData、Row、FetchDone)
    S-->>C: Notice: LOCAL (警告や Affected Rows など)
    S-->>C: 終端メッセージ (StmtExecuteOk)
    S-->>C: Notice: GLOBAL (シーケンスと無関係で、いつでも届きうる)
    Note over C,S: 2 つ目のシーケンス
    S-->>C: 結果 (ColumnMetaData、Row、FetchDone)
    S-->>C: Notice: LOCAL (警告や Affected Rows など)
    S-->>C: 終端メッセージ (StmtExecuteOk)
```

- `payload` に入るメッセージの例
  - `Warning`: 警告と注意で、`level` / `code` / `msg` を持つ
  - `SessionStateChanged`: セッションの内部状態の変化で、`param` と `Scalar` の値のリストを持つ
  - `ServerHello`: 接続を受け付けたことを伝える

```mermaid
classDiagram
    direction LR
    class NoticeFrame["Notice.Frame"]
    class Scope["scope"] {
        <<enumeration>>
        LOCAL : 実行中のシーケンスに関する
        GLOBAL : シーケンスと無関係
    }
    class Payload["payload"] {
        <<abstract>>
    }
    class Warning {
        level : 警告か注意か
        code : エラー番号
        msg : 可読メッセージ
    }
    class SessionStateChanged {
        param : 何が変わったか、ROWS_AFFECTED など
    }
    class ServerHello
    class Scalar["Mysqlx.Datatypes.Scalar"]
    NoticeFrame --> Scope
    NoticeFrame *-- Payload
    Payload <|-- Warning
    Payload <|-- SessionStateChanged
    Payload <|-- ServerHello
    SessionStateChanged *-- "*" Scalar : 値
```

## 参考資料

- [mysqlx_connection.proto の CapabilitiesSet の前提条件](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/protobuf/mysqlx_connection.proto)
- [mysqlx.proto の `@section messages_Message_Sequence`](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/protobuf/mysqlx.proto)
- [mysqlx-protocol-lifecycle.dox の Stages of Session Setup](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/doc/mysqlx-protocol-lifecycle.dox)
