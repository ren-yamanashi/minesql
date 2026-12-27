# 認証 (X Plugin)

- コネクションハンドラーのうち、接続をセッションとして使える状態にする「認証」の部分の仕様

## 責務

- 認証メカニズムの選択と、メカニズムごとのやり取りの進行 (チャレンジの生成、応答の受け取り)
- 資格情報 (デフォルトスキーマ、ユーザー名、パスワードまたはその計算値) の取り出しと、アカウント情報との照合
- 成功時の内部セッションの実行ユーザーの確定 (どのアカウントとして SQL を実行するか)
- 失敗回数の管理と、上限に達したときの打ち切り

## 構成要素

認証に関わる構成要素は 4 つで、[セッション](./connection_handler.md#セッション-session) がこれらを使って認証を進める

- 認証ハンドラ: 認証メカニズム 1 つ分のやり取り (チャレンジの生成、応答の受け取り) を進める
- アカウント照合ハンドラ: 資格情報をアカウント情報と比べ、結果を返す
- SHA256 パスワードキャッシュ: `SHA256_MEMORY` の照合に使う値をアカウントごとに保持する (全ての接続で共有)
- 内部セッションの実行ユーザー: 誰として SQL を実行するかを表し、照合の間はシステムユーザー、成功後は認証したアカウントになる

```mermaid
flowchart TD
    S["セッション"] -->|"メカニズム名と接続の種類に応じて作る"| A["認証ハンドラ"]
    S -->|"照合の前にシステムユーザーへ、成功したら認証したアカウントへ切り替える"| I["内部セッション<br/>(実行ユーザーを持つ)"]
    A -->|"資格情報"| V["アカウント照合ハンドラ"]
    V -->|"システムユーザーとして minesql.user を検索"| I
    V -->|"SHA256_MEMORY の照合 / PLAIN の成功時の登録"| C["SHA256 パスワードキャッシュ"]
```

### 認証ハンドラ (Authentication)

- MySQL での仕様
  - `AuthenticateStart` で指定された認証メカニズムに対応するものが 1 つ作られ、成功または失敗で消える
  - 認証メカニズムの実装は 2 種類に分かれる
    - チャレンジレスポンス型 (`MYSQL41`、`SHA256_MEMORY`): サーバーが 20 バイトの salt を送り、クライアントはパスワードのハッシュと salt から計算した値を返す
    - 1 往復型 (`PLAIN`): クライアントが最初のメッセージに資格情報をそのまま入れる
  - パスワードそのものを送るのは `PLAIN` の場合だけで、`MYSQL41` と `SHA256_MEMORY` はサーバーが送った salt とパスワードから計算した値を送る (安全でない接続で平文のパスワードが流れない)
  - 作れる認証メカニズムは、接続が安全かどうかで決まる (TLS または Unix ソケットなら安全、TLS なしの TCP なら安全でない)
    - その接続で作れるメカニズムの一覧が、そのまま capability `authentication.mechanisms` の値になる (TLS に切り替えると `PLAIN` が加わる)
  - 一覧にないメカニズム名は FATAL の `Error` (`ER_NOT_SUPPORTED_AUTH_MODE`) になり、その後接続は閉じられる
- MineSQL 特有の仕様
  - 認証メカニズムは `MYSQL41` / `PLAIN` / `SHA256_MEMORY` の 3 つ
  - 安全でない接続 (TLS なしの TCP) で使えるのは `MYSQL41` と `SHA256_MEMORY`、安全な接続 (TLS または Unix ソケット) では `PLAIN` も使える

### アカウント照合ハンドラ (Account_verification_handler)

- MySQL での仕様
  - 資格情報を「デフォルトスキーマ \0 ユーザー名 \0 パスワード (または計算値)」に分解し、アカウント情報を取り出して照合する (`\0` は NUL 文字)
  - アカウント情報は `mysql.user` にあり、内部セッションで検索して取得する
  - 照合の計算はアカウントの認証プラグインの種類ごとの検証器が行う (`mysql_native_password` 用、`caching_sha2_password` 用、キャッシュ用など)
- MineSQL 特有の仕様
  - アカウントの認証プラグインは `caching_sha2_password` のみ
  - 照合に使う値は `minesql.user` の行の認証文字列
  - ホストは `%` のみ (仮) で、user@host のパターン照合は行わない
  - ACL キャッシュ (MySQL が起動時に `mysql.user` をメモリに読み込んだもの) は持たず、認証のたびにテーブルを検索する

※ `SHA256_MEMORY` で認証を始めたとき、キャッシュにそのアカウントのエントリがなければその認証は失敗する\
失敗した時にサーバーがメカニズムを `PLAIN` に切り替えるといったことはせず、安全な接続で `PLAIN` を試し直してキャッシュに入れるのはクライアント側の仕事

### SHA256 パスワードキャッシュ (SHA256_password_cache)

- MySQL での仕様
  - `SHA256_MEMORY` の照合に使う値 (パスワードを SHA256 でハッシュ化した値をもう一度 SHA256 でハッシュ化した値) をアカウントごとに保持し、全ての接続で共有する
  - キャッシュにそのアカウントのエントリが作られるのは、平文で照合できるメカニズム (`PLAIN`) で一度成功したとき
  - 永続化しないので、サーバーの再起動で空になる
  - `SHA256_MEMORY` は、平文の認証を一度通した後の 2 回目以降を速く安全にするメカニズムで、キャッシュが空なら失敗する
  - MySQL では、資格情報の変更、アカウントの改名や削除、`FLUSH PRIVILEGES` で該当のエントリが消える
    - サーバーがアカウントの変更をプラグインに知らせ (監査イベント)、X Plugin がそれを受けて消す
      - 以下、上記の補足
        - MySQL では、`ALTER USER` / `DROP USER` を実行したサーバー本体は自分の ACL キャッシュを更新できるが、SHA256 パスワードキャッシュのエントリは消せない
        - このキャッシュは X Plugin のもので、本体は X Plugin を知らないため
        - そこで本体は監査イベントで X Plugin に知らせ、それを受け取った X Plugin がエントリを消す
- MineSQL 特有の仕様
  - 資格情報の変更 (`ALTER USER ... IDENTIFIED BY`) とアカウントの削除 (`DROP USER`) で、そのアカウントのエントリが消える
  - 監査の枠組みは持たず、アカウント管理ステートメントの実行時に直接消す
    - MySQL では上述 (`以下、上記の補足` の bullet 以下の部分) の通り 監査イベントを通じて SHA256 パスワードキャッシュのエントリを更新するが、MineSQL では ACL も認証も同じプログラムの中にあるので、`ALTER USER` / `DROP USER` の実行操作が `minesql.user` の行を書き換えるのと同時に、SHA256 パスワードキャッシュのエントリも直接消せる

### 内部セッションの実行ユーザー (security context)

- MySQL での仕様
  - セッションは、照合の間は実行ユーザーをシステムユーザー (MySQL では `mysql.session`@`localhost`) にし、照合が成功したら認証したアカウントにする
    - 照合の間だけシステムユーザーにするのは、照合のために `minesql.user` を検索する SELECT を、まだ誰でもない状態で (どのアカウントか判明していない接続が) 実行できるようにするため
  - 資格情報にデフォルトスキーマの情報が含まれていれば、切り替えの後にそのスキーマをデフォルトスキーマにする (`USE` と同じ)
- MineSQL 特有の仕様
  - 実行ユーザーを認証したアカウントにするときに、そのアカウントの行にあるグローバル権限 (e.g. `SELECT` / `INSERT` / `CREATE` / `CREATE USER` の Y / N) を実行ユーザーに写す
    - 以後のステートメントの権限の検査は、`minesql.user` を読み直さずにこの写しを見るため
    - 写すのは認証のときだけなので、`GRANT` / `REVOKE` の効果は次の接続から現れる
    - MySQL は権限を ACL キャッシュから取るが、MineSQL は ACL キャッシュを持たないので、照合で読んだ `minesql.user` の行から取る

## 処理の流れ

```mermaid
sequenceDiagram
    participant C as クライアントプログラム
    participant S as セッション
    participant A as 認証ハンドラ
    participant V as アカウント照合ハンドラ
    participant I as 内部セッション
    C->>S: AuthenticateStart (メカニズム名、PLAIN なら資格情報も)
    S->>A: メカニズムに対応する認証ハンドラを作って開始
    opt チャレンジレスポンス型 (MYSQL41 / SHA256_MEMORY)
        A-->>C: AuthenticateContinue (20 バイトの salt)
        C->>S: AuthenticateContinue (デフォルトスキーマ \0 ユーザー名 \0 計算値)
        S->>A: 応答を渡す
    end
    S->>I: 実行ユーザーをシステムユーザーに切り替える
    A->>V: 資格情報を渡して照合を依頼
    V->>I: minesql.user を検索
    I-->>V: アカウント情報 (認証文字列、グローバル権限)
    V->>V: 検証器で照合
    V-->>A: 結果
    A-->>S: 成功 / 失敗
    alt 成功
        S->>I: 実行ユーザーを認証したアカウントに切り替え、グローバル権限を設定する
        S-->>C: Notice: SessionStateChanged (CLIENT_ID_ASSIGNED)
        S->>S: セッションの状態をコマンド受付中にする
        S-->>C: AuthenticateOk
    else 失敗 (1〜2 回目は ERROR、3 回目は FATAL)
        S-->>C: Error (ER_ACCESS_DENIED_ERROR)
        S->>S: 3 回目なら認証を打ち切り、接続を閉じる
    end
```

図の段階ごとの補足

- 「検証器で照合」: 検査するのはパスワードの一致だけで、照合に使う値と計算は認証メカニズムごとに違う
  - `MYSQL41`: `mysql_native_password` のアカウント向けのメカニズムで、MineSQL のアカウントは全て `caching_sha2_password` なので照合は成り立たない
    - メカニズムとしては受け付け、チャレンジを返したうえで access denied にする (一覧にないメカニズムだと FATAL で接続が閉じるため、クライアントが別のメカニズムを試せるようにしておく)
  - `SHA256_MEMORY`: 応答 `XOR(SHA256(password), SHA256(SHA256(SHA256(password)) + nonce))` を SHA256 パスワードキャッシュの値 (`SHA256(SHA256(password))`) と比べる
    - キャッシュにそのアカウントのエントリがなければ失敗する
  - `PLAIN`: 資格情報のパスワード (平文) を `minesql.user` の認証文字列と比べ、合えば SHA256 パスワードキャッシュに登録する
    - キャッシュに同じ値のエントリがあれば、認証文字列との照合を省いて成功にする
    - 照合は次の順に進む (MySQL と同じ)
      1. パスワードが 256 バイトを超えていれば、失敗にする
      2. SHA256 パスワードキャッシュに、同じアカウントと同じパスワードのエントリがあれば、成功にする
      3. パスワードと認証文字列がどちらも空なら、一致とする
      4. 認証文字列を分解する
         - 2 つ目の `$` の後の 3 文字を 16 進数で読み、1000 倍した値を反復回数にする
         - 3 つ目の `$` の後の 20 バイトを salt に、残りの 43 文字をダイジェストにする
         - `$` が見つからなければ失敗にする (パスワードが空でないのに、認証文字列が空のときもこれに当たる)
      5. パスワード、salt、反復回数からダイジェストを計算し、分解したダイジェストと比べる
         - 計算の手順は [acl.md の「認証文字列」](../007_acl/acl.md#認証文字列) のとおり
      6. 一致したら、そのアカウントのエントリをキャッシュに登録する (あれば値を置き換える)
    - 例: 認証文字列が `$A$005$` で始まれば、反復回数は 0x005 × 1000 = 5000 回
- 「成功」の分岐: `SessionStateChanged` (`CLIENT_ID_ASSIGNED`) の Notice を送り、セッションの状態をコマンド受付中にしてから `AuthenticateOk` を返す
  - 以後、接続は認証したアカウントとしてコマンドを実行する
- 「失敗」の分岐: 失敗は 1 セッションにつき 3 回まで
  - 3 回目の失敗の `Error` は FATAL になり、サーバーは認証を打ち切って接続を閉じる (途中で別のメカニズムに切り替えて試すことはできる)
  - セッションを閉じた / リセットした後は新しいセッションになるため、回数は 0 から数え直す
  - 返す `Error` の番号とメッセージは [エラーの一覧の「認証」](../errors/errors.md#認証) のとおり
    - 照合の失敗は、アカウントがない場合もパスワードが違う場合も 1045 (`ER_ACCESS_DENIED_ERROR`)

クライアントがどのメカニズムを使うかは接続の種類で決まる。TLS なしの TCP では `PLAIN` を使えないので、TLS か Unix ソケットの接続で一度 `PLAIN` を通し、その後は `SHA256_MEMORY` で認証する

## 要件

- `sha256_password` のアカウントに対する X Plugin の認証 ([WL#9271](https://dev.mysql.com/worklog/task/?id=9271))
  - 機能要件
    - ユーザーは、新しい接続時またはセッションのリセット時に、`sha256_password` で識別される MySQL Server のアカウントに対して `PLAIN` メソッドによる認証を開始できなければならない
  - 認証全般に関する要件
    - `sha256_password` で識別される MySQL アカウントに対する認証は、ハッシュアルゴリズムがそのユーザーに関連づけられたものと同じハッシュを生成しない場合、失敗しなければならない
    - `sha256_password` で識別される MySQL アカウントに対する認証は、ユーザーがロックされている場合、失敗しなければならない
    - `sha256_password` で識別される MySQL アカウントに対する認証は、ユーザーが `super` 権限を持たず、かつサーバーがオフラインモードで動作している場合、失敗しなければならない
    - `sha256_password` で識別される MySQL アカウントに対する認証は、パスワードが期限切れで、クライアントがそれに対応しておらず、かつサーバーのシステム変数 `disconnect_on_expired_password` が `true` の場合、失敗しなければならない
    - `sha256_password` で識別される MySQL アカウントに対する認証は、そのアカウントに設定された `ssl/tls` オプションが満たされない場合、失敗しなければならない
    - `sha256_password` で識別される MySQL アカウントに対する認証は、上記のいずれの失敗条件にも該当しない場合、成功しなければならない
    - 認証が成功した場合、パスワードが期限切れのアカウントを使っていることを、`Notice` でユーザーに知らせる必要がある

- メモリ上の SHA256 ストレージに対するチャレンジ / レスポンス認証 ([WL#10992](https://dev.mysql.com/worklog/task/?id=10992))
  - 認証資格情報のキャッシュ
    - キャッシュの無効化が機能しない場合、`SHA256_MEMORY` による認証は失敗しなければならない
    - 安全な接続上の `PLAIN` による認証は、ユーザーアカウントと SHA256(SHA256(password)) をメモリ上の sha256 キャッシュに保存しなければならない
    - 安全な接続上の `PLAIN` による認証は、そのユーザーアカウントが同じ SHA256(SHA256(password)) ですでにキャッシュに存在すれば成功する
    - `SHA256_MEMORY` による認証は、ユーザーアカウントと sha256(password) が sha256 キャッシュのエントリに一致すれば成功しなければならない
    - `SHA256_MEMORY` による認証は、安全でない接続と安全な接続の両方で動作しなければならない
    - `SHA256_MEMORY` による認証は、接続が安全でなく、かつアカウントに何らかの tls_option が設定されている場合、失敗しなければならない
  - プロトコル実装の要件
    - サーバーは、認証の失敗の後に接続を閉じてはならない
    - サーバーは、複数回の認証の失敗の後に接続を閉じなければならない
    - サーバーは、Connection::Reset 時に失敗した認証のリセットに対応しなければならない
  - エッジケース
    - SQL を通じてキャッシュの内容にアクセスする方法が存在してはならない
    - キャッシュの内容を永続化してはならない
  - キャッシュの無効化
    - `DROP USER` は、キャッシュされたエントリを無効化しなければならない
    - `SET PASSWORD` は、キャッシュ内のそのユーザーのエントリを無効化しなければならない
    - `ALTER USER` は、キャッシュ内のそのユーザーのエントリを無効化しなければならない
    - `RENAME USER` は、キャッシュ内の古いエントリと、存在しうる新しいエントリを無効化しなければならない
    - `IDENTIFIED` を伴う `GRANT` は、キャッシュ内のそのユーザーのエントリを無効化しなければならない
    - `FLUSH PRIVILEGES` は、キャッシュ内のすべてのエントリを無効化する
  - libmysqlxclient
    - libmysqlxclient は、`SHA256_MEMORY` 認証メソッドに対応しなければならない

- アカウントの認証プラグイン `caching_sha2_password` ([WL#9591](https://dev.mysql.com/worklog/task/?id=9591))
  - キャッシュの仕組みを使ってより高速に認証を行う、新しい認証プラグインを導入しなければならない
    - サーバー側の認証プラグイン `caching_sha2_password` を導入しなければならない
    - クライアント側の認証プラグイン `caching_sha2_password` を導入しなければならない
  - 新しいプラグインは、ハッシュ化したパスワードを `mysql.user` の `authentication_string` カラムに保存しなければならない
    - `sha256_password` プラグインと同様の手法を使うべきである
  - 新しいプラグインは、より高速な認証のために、ハッシュ化したパスワードを保持するメモリ上のキャッシュを維持すべきである
  - プラグインは、次の 2 つの方法による認証に対応しなければならない
    - 高速認証: 複数回の SHA256 ハッシュとセッション単位の salt を使ってスクランブルを生成する
    - 高コストな認証: 平文のパスワードをサーバーに渡す
  - 新しい監査クラス `MYSQL_AUDIT_AUTHENTICATION_CLASS` を導入しなければならない
    - 次のサブクラスのイベントを導入すべきである: `MYSQL_AUDIT_AUTHENTICATION_FLUSH`、`MYSQL_AUDIT_AUTHENTICATION_AUTHID_CREATE`、`MYSQL_AUDIT_AUTHENTICATION_CREDENTIAL_CHANGE`、`MYSQL_AUDIT_AUTHENTICATION_AUTHID_RENAME`、`MYSQL_AUDIT_AUTHENTICATION_AUTHID_DROP`
  - サーバーは、上記のイベントを次のように監査プラグインへ通知しなければならない
    - `MYSQL_AUDIT_AUTHENTICATION_FLUSH`: `FLUSH PRIVILEGES` の場合
    - `MYSQL_AUDIT_AUTHENTICATION_AUTHID_CREATE`: ユーザー / ロールの作成 (`CREATE [IF NOT EXISTS] USER` / `CREATE [IF NOT EXISTS] ROLE`) の場合
    - `MYSQL_AUDIT_AUTHENTICATION_CREDENTIAL_CHANGE`: `ALTER USER [IF EXISTS]` / `SET PASSWORD` / `GRANT` による資格情報の変更の場合
    - `MYSQL_AUDIT_AUTHENTICATION_AUTHID_RENAME`: `RENAME USER` の場合
    - `MYSQL_AUDIT_AUTHENTICATION_AUTHID_DROP`: `DROP USER [IF EXISTS]` の場合
  - `caching_sha2_password` が作るキャッシュの消去を担う、新しい監査プラグイン `sha2_cache_cleaner` を導入しなければならない
    - `FLUSH PRIVILEGES` の場合、`caching_sha2_password` のキャッシュを消去しなければならない
    - `caching_sha2_password` を使うユーザーのキャッシュエントリは、次のいずれかのステートメントがそのユーザーに関わる場合に削除しなければならない: `ALTER USER [IF EXISTS]` による資格情報の変更、`SET PASSWORD`、`RENAME USER`、`GRANT` による資格情報の変更、`DROP USER [IF EXISTS]` によるアカウントの削除
  - libmysql に、新しい boolean オプション `MYSQL_OPT_GET_SERVER_PUBLIC_KEY` を導入しなければならない (`caching_sha2_password` の認証処理の一部として、サーバーから RSA 公開鍵を受け取りたいというクライアントの希望を示すため)
    - このオプションの既定値は false であるべきである (つまり、既定ではクライアントはサーバーに公開鍵を求めない)
  - 高コストな認証の場合、サーバーとクライアントの間の接続は次のいずれかの性質を持たなければならない
    - 接続の種類がソケット、共有メモリ、または TLS であること
    - サーバーとクライアントが RSA 鍵ペアによるパスワードの交換に対応していること
  - 非機能要件: アップグレードの一部として、既存のユーザーアカウントを caching_sha2 認証プラグインを使うように変更してはならない

### 認証メカニズムとアカウントの認証プラグインの対応について

- 認証メカニズムは X Protocol 側の「やり取りの仕方」、認証プラグインはアカウント側の「パスワードの保存形式と照合の仕方」
  - 成り立つ組み合わせは決まっている
- [WL#9271](https://dev.mysql.com/worklog/task/?id=9271) の時点の対応は次の表のとおり
  - `PLAIN` は TLS を有効にした接続、または Unix ソケット接続でだけ使える
  - [WL#9271](https://dev.mysql.com/worklog/task/?id=9271) は、`PLAIN` が安全な接続を要求するため、システム変数 `require_secure_transport` を考慮する必要がないとしている

| X Plugin の認証メカニズム | アカウントの認証プラグイン | TLS の要否 |
| ------------------------- | -------------------------- | ---------- |
| `PLAIN`                   | `mysql_native_password`    | 要         |
| `PLAIN`                   | `sha256_password`          | 要         |
| `MYSQL41`                 | `mysql_native_password`    | 不要       |

- [WL#10992](https://dev.mysql.com/worklog/task/?id=10992) で加わった `SHA256_MEMORY` は、アカウントの認証プラグインによらず、TLS の有無によらず、キャッシュで照合する
- `caching_sha2_password` のアカウントには、SSL 接続では `PLAIN`、非 SSL 接続では `SHA256_MEMORY` で認証する (MySQL 8.4 のマニュアル)
  - `caching_sha2_password` 自身が持つ認証キャッシュは X Plugin と共有されず、X Plugin は `SHA256_MEMORY` のために独自のキャッシュを持つ
  - 非 SSL の X Protocol 接続で認証する前に、そのアカウントは一度 SSL の X Protocol 接続で認証し、X Plugin のキャッシュにパスワードを供給しておく必要がある

## MineSQL での対応範囲

[要件](#要件) のうち、MineSQL が満たすものと満たさないもの

| 種類                               | 要件                                                                                  | MineSQL                                                              | SDR                                                                                                             |
| ---------------------------------- | ------------------------------------------------------------------------------------- | -------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| 認証プラグイン                     | `sha256_password` のアカウントの認証                                                  | 該当なし (アカウントの認証プラグインは `caching_sha2_password` のみ) | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証プラグイン                     | 新しい接続時とセッションのリセット後の `PLAIN` 認証                                   | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証全般                           | ハッシュが一致しない場合の失敗                                                        | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証全般                           | ロックされたアカウントの失敗                                                          | 満たさない                                                           | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証全般                           | オフラインモードでの `super` 権限のないアカウントの失敗                               | 満たさない                                                           | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証全般                           | パスワードの期限切れによる失敗                                                        | 満たさない                                                           | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証全般                           | `ssl/tls` オプションが満たされない場合の失敗                                          | 満たさない                                                           | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証全般                           | 失敗条件に該当しない場合の成功                                                        | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証全般                           | 期限切れのアカウントを `Notice` で知らせる                                            | 満たさない                                                           | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証資格情報のキャッシュ           | 無効化が機能しない場合の失敗                                                          | 該当なし (無効化を止める手段を持たない)                              |                                                                                                                 |
| 認証資格情報のキャッシュ           | 安全な接続上の `PLAIN` の成功でキャッシュに保存する                                   | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)、[0014](../../design-records/sdr/0014.TLS接続を実装する.md) |
| 認証資格情報のキャッシュ           | 一致するエントリがあれば `PLAIN` は成功する                                           | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証資格情報のキャッシュ           | `SHA256_MEMORY` はキャッシュのエントリと一致すれば成功する                            | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| 認証資格情報のキャッシュ           | `SHA256_MEMORY` は安全でない接続でも安全な接続でも動作する                            | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)、[0014](../../design-records/sdr/0014.TLS接続を実装する.md) |
| 認証資格情報のキャッシュ           | 安全でない接続で tls_option のあるアカウントの失敗                                    | 満たさない                                                           | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| プロトコル実装                     | 1 回の失敗で接続を閉じない                                                            | 満たす                                                               |                                                                                                                 |
| プロトコル実装                     | 複数回の失敗で接続を閉じる                                                            | 満たす                                                               |                                                                                                                 |
| プロトコル実装                     | リセット時に失敗回数を戻す                                                            | 満たす                                                               |                                                                                                                 |
| エッジケース                       | SQL からキャッシュにアクセスできない                                                  | 満たす                                                               |                                                                                                                 |
| エッジケース                       | キャッシュを永続化しない                                                              | 満たす                                                               |                                                                                                                 |
| キャッシュの無効化                 | `DROP USER`                                                                           | 満たす                                                               | [0015](../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md)                             |
| キャッシュの無効化                 | `SET PASSWORD`                                                                        | 該当なし (このステートメントを持たない)                              | [0015](../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md)                             |
| キャッシュの無効化                 | `ALTER USER`                                                                          | 満たす                                                               | [0015](../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md)                             |
| キャッシュの無効化                 | `RENAME USER`                                                                         | 該当なし (このステートメントを持たない)                              | [0015](../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md)                             |
| キャッシュの無効化                 | `IDENTIFIED` を伴う `GRANT`                                                           | 該当なし (この形を持たない)                                          | [0015](../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md)                             |
| キャッシュの無効化                 | `FLUSH PRIVILEGES`                                                                    | 該当なし (このステートメントを持たない)                              | [0015](../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md)                             |
| クライアントライブラリ             | MySQL のクライアントライブラリ (libmysqlxclient) の `SHA256_MEMORY` への対応          | 該当なし (クライアントは作らず、公式のクライアントを使う)            | [0001](../../design-records/sdr/0001.実装対象はXProtocolに従うサーバー.md)                                      |
| `caching_sha2_password` プラグイン | サーバー側の認証プラグイン                                                            | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| `caching_sha2_password` プラグイン | クライアント側の認証プラグイン                                                        | 該当なし (クライアントは作らない)                                    | [0001](../../design-records/sdr/0001.実装対象はXProtocolに従うサーバー.md)                                      |
| `caching_sha2_password` プラグイン | `authentication_string` へのハッシュの保存 (`sha256_password` と同様の手法)           | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| `caching_sha2_password` プラグイン | メモリ上のキャッシュ                                                                  | 該当なし (classic protocol の高速認証を持たない)                     |                                                                                                                 |
| `caching_sha2_password` プラグイン | 高速認証 (スクランブル)                                                               | 該当なし (classic protocol の高速認証を持たない)                     |                                                                                                                 |
| `caching_sha2_password` プラグイン | 高コストな認証 (平文)                                                                 | 満たす                                                               | [0013](../../design-records/sdr/0013.認証の方式.md)                                                             |
| `caching_sha2_password` プラグイン | 監査クラス `MYSQL_AUDIT_AUTHENTICATION_CLASS` とそのイベント                          | 該当なし (監査の枠組みを持たない)                                    | [0015](../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md)                             |
| `caching_sha2_password` プラグイン | 監査プラグインへの通知                                                                | 該当なし (監査の枠組みを持たない)                                    | [0015](../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md)                             |
| `caching_sha2_password` プラグイン | 監査プラグイン `sha2_cache_cleaner`                                                   | 該当なし (監査の枠組みを持たない)                                    | [0015](../../design-records/sdr/0015.アカウント管理ステートメントを対象に含める.md)                             |
| `caching_sha2_password` プラグイン | libmysql のオプション `MYSQL_OPT_GET_SERVER_PUBLIC_KEY`                               | 該当なし (クライアントは作らない)                                    | [0001](../../design-records/sdr/0001.実装対象はXProtocolに従うサーバー.md)                                      |
| `caching_sha2_password` プラグイン | 高コストな認証の接続の条件 (ソケット / 共有メモリ / TLS、または RSA 鍵ペアによる交換) | 満たす (TLS または Unix ソケットに限る)                              | [0014](../../design-records/sdr/0014.TLS接続を実装する.md)                                                      |
| `caching_sha2_password` プラグイン | アップグレード時にアカウントを変更しない                                              | 該当なし (アップグレードを持たない)                                  |                                                                                                                 |

## 参考資料

- [WL#9271: Mysqlx authentication of users using SHA256-auth-plugin](https://dev.mysql.com/worklog/task/?id=9271)
  - `sha256_password` のアカウントへの対応と、認証全般の検査項目 (ロック、オフラインモード、期限、TLS 要件)
- [WL#10992: xplugin: sha256 challenge response against in-memory sha256-storage](https://dev.mysql.com/worklog/task/?id=10992)
  - `SHA256_MEMORY` と SHA256 パスワードキャッシュの設計文書
  - High Level Specification に応答の計算式とキャッシュの無効化の規則がある
- [WL#9591: Caching sha2 authentication plugin](https://dev.mysql.com/worklog/task/?id=9591)
  - `caching_sha2_password` の設計文書
  - 認証文字列の形式 (`$A$005$` + salt + ダイジェスト) とスクランブルの計算式がある
- [WL#11057: Make caching_sha2_password default authentication mechanism](https://dev.mysql.com/worklog/task/?id=11057)
  - `caching_sha2_password` が既定の認証プラグインになった経緯
- [MySQL 8.4 Reference Manual: Using X Plugin with the Caching SHA-2 Authentication Plugin](https://dev.mysql.com/doc/refman/8.4/en/x-plugin-sha2-cache-plugin.html)
- [mysqlx-protocol-authentication.dox](https://github.com/mysql/mysql-server/blob/aa461240270d809bcac336483b886b3d1789d4d9/plugin/x/protocol/doc/mysqlx-protocol-authentication.dox)
  - 3 つのメカニズムのやり取りと応答の計算式
