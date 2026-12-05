# ACL

- アカウント (名前と認証文字列) とグローバル権限を `minesql.user` テーブルに保存する部分の仕様
- アカウント管理ステートメントと `GRANT` / `REVOKE` の実行の中身と、権限の検査の規則もここで定める
- 名前は MySQL のソースの呼び名 (ACL: Access Control List) から取った
  - MySQL は、アカウントと権限を持つテーブル群を ACL テーブルと呼ぶ
  - ACL テーブルをメモリに読み込んだものを ACL キャッシュと呼ぶ

## 責務

### 担うこと

- アカウントのテーブル: `minesql.user` テーブルを定義し、初回の起動で初期アカウントを作る
- アカウントの作成・変更・削除: `CREATE USER` / `ALTER USER` / `DROP USER` を実行し、`minesql.user` の行を追加・更新・削除する (認証文字列の生成を含む)
- グローバル権限の付与と取り消し: `GRANT` / `REVOKE` を実行し、`minesql.user` の行の権限のフラグを更新する
- 権限の検査の規則: どのステートメントにどのグローバル権限が要るかと、検査の仕方を定める
- 資格情報の変更の通知: `ALTER USER` と `DROP USER` を実行したときに、そのアカウントの SHA256 パスワードキャッシュのエントリを消す

### 担わないこと

- スキーマ単位・テーブル単位・カラム単位の権限、ロール、動的権限、プロキシユーザー
- アカウントごとの設定
  - パスワードの期限とポリシー、アカウントのロック
  - 接続に TLS や証明書を必須にする指定 (`REQUIRE SSL` など)
    - TLS 接続そのものは持ち、アカウントごとに必須にする設定だけを持たない
  - 資源制限 (1 時間あたりのクエリ数・更新数・接続数と、同時接続数の上限)
- ACL キャッシュ (アカウントと権限をメモリに読み込んだもの): 持たず、認証のたびに `minesql.user` を検索する

## 構成要素

- アカウント: `minesql.user` の 1 行で、ホストと名前で識別し、認証文字列とグローバル権限を持つ
  - 認証文字列: パスワードから作るハッシュで、認証のときにクライアントが送った値との照合に使う
  - グローバル権限: アカウントが持つ権限の集まりで、権限の種類 (11 個) ごとの Y / N のカラムとして持つ
- 権限の検査の規則: ステートメントの種別と必要なグローバル権限の対応表

構成要素を使う側は、認証、セッション、プリペア、アカウント管理ステートメントと `GRANT` / `REVOKE` の SQL コマンドの実行

```mermaid
flowchart LR
    subgraph acl ["ACL"]
        U["アカウント (minesql.user の行)"]
        R["権限の検査の規則"]
    end
    A["認証 (アカウント照合ハンドラ)"] -->|"行を読み、認証文字列と照合する"| U
    S["セッション"] -->|"認証の成功時に、行のグローバル権限を実行ユーザーへ写す"| U
    P["プリペア"] -->|"種別に必要な権限を調べ、実行ユーザーのグローバル権限に含まれるかを検査する"| R
    X["アカウント管理ステートメントと GRANT / REVOKE の SQL コマンドの実行"] -->|"行を追加 / 更新 / 削除する"| U
    X -->|"ALTER USER / DROP USER のとき、エントリを消す"| C["SHA256 パスワードキャッシュ (認証の構成要素)"]
```

### アカウント

- MySQL での仕様
  - `mysql.user` は、ホストと名前の組でアカウントを識別する
  - 行には、認証プラグイン名と認証文字列、権限ごとの Y / N のカラム (31 個) がある
  - アカウントごとの設定 (パスワードの期限、ロック、TLS や証明書の必須の指定、資源制限) のカラムもある
  - 権限テーブル (`mysql.user` のほか、スキーマ単位・テーブル単位・カラム単位のテーブル) はユーザーが作成したテーブルと同じ扱いで、権限があれば直接読み書きできる
- MineSQL 特有の仕様
  - 1 行が持つのは、ホスト、名前、認証文字列、グローバル権限のフラグ (11 個) だけ
    - 認証プラグイン名は持たない (認証の方式が `caching_sha2_password` の 1 つだけのため)
    - アカウントごとの設定のカラムは持たない (対象外のため)
  - ホストの値は `%` だけを認める (MySQL はホストにパターンを書いて接続元を限定できる)
  - 権限テーブルは `minesql.user` の 1 つだけ (MySQL はスキーマ単位以下の権限のテーブルも持つ)

### 認証文字列

- MySQL での仕様
  - `caching_sha2_password` の認証文字列は、次の 4 つを並べたもの
    - プラグインの印
    - ダイジェストの反復回数
    - 20 バイトの salt
    - salt とパスワードから反復して計算したダイジェスト
  - ダイジェストの反復回数は既定で 5000 回で、システム変数で 4095000 回まで増やせる
  - アカウントの作成とパスワードの変更のときに生成し、認証のときは保存された salt を使って同じ計算をし、結果を比べる
- MineSQL 特有の仕様
  - 反復回数は 5000 回に固定し、変えられない (システム変数を持たないため)

### グローバル権限

- MySQL での仕様
  - グローバル権限は `mysql.user` の行の権限カラムに、スキーマ単位以下の権限は別のテーブルに持つ
  - 認証の成功時にアカウントの権限を実行ユーザーに写し、以後の検査はその写しを見る
    - そのため、グローバル権限の変更は次の接続から反映される
  - `GRANT` は、与える権限を自分が持っていることと `GRANT OPTION` を持つことを要求する
- MineSQL 特有の仕様
  - 権限は `SELECT` / `INSERT` / `UPDATE` / `DELETE` / `CREATE` / `DROP` / `ALTER` / `INDEX` / `REFERENCES` / `CREATE USER` / `GRANT OPTION` の 11 個
  - `ALL [PRIVILEGES]` は `GRANT OPTION` を除く 10 個の略記
  - 認証の成功時に、照合で読んだ `minesql.user` の行の権限をセッションが実行ユーザーに写す (MySQL は ACL キャッシュから写す)
  - `GRANT` / `REVOKE` の効果は次の接続からで、接続中のセッションの実行ユーザーは変わらない

### 権限の検査の規則

- MySQL での仕様
  - 名前解決の前に、ステートメントの種別ごとに粗く検査する (グローバル権限で足りるか、足りなければスキーマ単位、テーブル単位へ)
  - 名前解決の後に、テーブルとカラムの単位で再び検査する
- MineSQL 特有の仕様
  - 検査はプリペアの入口で 1 回だけ行う
    - 実行ユーザーのグローバル権限に必要な権限が含まれていなければ、権限不足のエラーにする
  - 種別ごとに必要な権限は次の表のとおり

| ステートメント | 必要なグローバル権限 |
| --- | --- |
| `SELECT` / `INSERT` / `UPDATE` / `DELETE` | 同名の権限 |
| `CREATE TABLE` / `CREATE SCHEMA` | `CREATE` |
| `ALTER TABLE` | `ALTER`、`CREATE`、`INSERT` |
| 外部キーを定義する `CREATE TABLE` / `ALTER TABLE` | 上に加えて `REFERENCES` |
| `CREATE INDEX` / `DROP INDEX` | `INDEX` |
| `RENAME TABLE` | 元のテーブルに `ALTER` と `DROP`、新しい名前に `CREATE` と `INSERT` |
| `DROP TABLE` / `DROP SCHEMA` | `DROP` |
| `USE` | `SELECT` / `INSERT` / `UPDATE` / `DELETE` / `CREATE` / `DROP` / `ALTER` のいずれか |
| `CREATE USER` / `ALTER USER` / `DROP USER` | `CREATE USER` (実行ユーザー自身のパスワード変更は不要) |
| `GRANT` / `REVOKE` | 与える (取り消す) 権限をすべて持ち、かつ `GRANT OPTION` を持つこと |
| `ANALYZE TABLE` | `SELECT` と `INSERT` |
| トランザクション制御、`KILL` | 不要 (`KILL` の対象は同じアカウントの接続に限る) |

## 処理の流れ

### アカウント管理ステートメントと GRANT / REVOKE の実行

プリペアの入口で権限の検査を通ったあと、SQL コマンドの実行は次の順に進む。前後の暗黙のコミットは内部セッションが行う

```mermaid
flowchart TD
    S["SQL コマンドの実行の開始"] --> H{"ホストは % か (省略は %)"}
    H -- "いいえ" --> E["エラー"]
    H -- "はい" --> T{"種別"}
    T -- "CREATE USER" --> X1{"同じアカウントの行が既にあるか"}
    X1 -- "はい" --> E
    X1 -- "いいえ" --> G["認証文字列を作る"]
    T -- "ALTER USER / DROP USER / GRANT / REVOKE" --> X2{"対象のアカウントの行はあるか"}
    X2 -- "いいえ" --> E
    X2 -- "はい (ALTER USER)" --> G
    G --> W["行を追加 / 更新する"]
    X2 -- "はい (DROP USER)" --> D["行を削除する"]
    X2 -- "はい (GRANT / REVOKE)" --> V["権限のフラグを更新する"]
    W --> N{"ALTER USER か"}
    D --> C["SHA256 パスワードキャッシュのエントリを消す"]
    N -- "はい" --> C
    N -- "いいえ" --> F["完了"]
    V --> F
    C --> F
```

- `GRANT` / `REVOKE` の検査 (与える権限を持つこと、`GRANT OPTION` を持つこと) はプリペアの入口で済ませ、実行では行を更新するだけにする
- どの種別も `minesql.user` の行を変えるだけなので、変更はステートメントのトランザクションの中で行う
  - 内部セッションの暗黙のコミットで確定する

### 資格情報の変更の通知

- MySQL での仕様
  - サーバー本体は、アカウント管理ステートメントを実行すると、アカウントの変更を登録済みのプラグインに知らせる (監査イベント)
  - X Plugin はこの通知を受けて、SHA256 パスワードキャッシュの該当のエントリを消す
- MineSQL 特有の仕様
  - 監査の枠組みは持たず、`ALTER USER` と `DROP USER` の実行がキャッシュのエントリを直接消す
    - ACL と認証が同じプログラムの中にあるため
  - `minesql.user` を直接 UPDATE / DELETE した場合はこの呼び出しを通らないので、エントリは残る

### 権限の検査 (プリペアの入口)

- プリペアは SQL コマンドの種別から必要なグローバル権限を決め、必要な権限が実行ユーザーの写しに全てあれば続行する
- 1 つでも欠けていれば権限不足のエラーにする
- `ALTER USER` は、対象が実行ユーザー自身なら権限を要求しない

### 初期アカウント

- 初回の起動で、起動時の初期化 (ディクショナリテーブルと minesql スキーマの作成) の後に作る
  - 名前は `root`、ホストは `%` に固定する (設定では変えられない)
  - パスワードはサーバーが乱数で生成し、ログに出力する
  - `CREATE USER 'root'@'%' IDENTIFIED BY '生成したパスワード'` と `GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION` を通常の SQL ステートメントとして実行する
  - パスワードの期限を持たないので、最初のログインで変更を強制しない (変えるときは `ALTER USER` を使う)
  - 2 回目以降の起動では作らない

## MySQL の設計の要点

### 権限テーブルと ACL キャッシュ

- アカウントと権限は権限テーブル (`mysql.user` と、スキーマ単位以下のテーブル) に持ち、起動時にメモリ上の ACL キャッシュへ読み込む
- アカウント管理ステートメントと `GRANT` / `REVOKE` はテーブルとキャッシュの両方を更新する
  - テーブルを直接変更したときは `FLUSH PRIVILEGES` で読み直す
- MineSQL は ACL キャッシュを持たないので、テーブルだけを更新する

### アカウント管理ステートメントの経路

- 次の順に進む
  - 権限テーブルを開く
  - ACL キャッシュを排他する
  - 属性を検証し、認証文字列を生成する
  - `mysql.user` の行を置き換える
  - キャッシュを更新する
  - ストレージエンジンと監査に通知する
  - コミットする
- `CREATE USER` から `DROP USER` まで同じ経路で、初期アカウントも初期化時に同じ `CREATE USER` で作る

### 検査の 2 段階

- 名前解決の前に、種別ごとに粗く検査する (グローバル権限で足りるか → スキーマ単位 → テーブル単位)
- 名前解決の後に、テーブルとカラムの単位で足りているかを検査する
- グローバル権限しか持たない MineSQL では、1 段目だけで判定が確定する

### caching_sha2_password の認証文字列

- 既定で 5000 回のダイジェストの反復と 20 バイトの salt を使い、反復回数を文字列の中に持つ (回数を変えても既存の認証文字列を照合できる)

## 参考資料

- [MySQL 8.4 Reference Manual: 8.2 Access Control and Account Management](https://dev.mysql.com/doc/refman/8.4/en/access-control.html)
- [MySQL 8.4 Reference Manual: 8.2.2 Privileges Provided by MySQL](https://dev.mysql.com/doc/refman/8.4/en/privileges-provided.html)
- [MySQL 8.4 Reference Manual: 8.2.3 Grant Tables](https://dev.mysql.com/doc/refman/8.4/en/grant-tables.html)
- [MySQL 8.4 Reference Manual: 8.4.1.2 Caching SHA-2 Pluggable Authentication](https://dev.mysql.com/doc/refman/8.4/en/caching-sha2-pluggable-authentication.html)
- [WL#9591: Caching sha2 authentication plugin](https://dev.mysql.com/worklog/task/?id=9591)
