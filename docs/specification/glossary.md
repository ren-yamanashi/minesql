# 用語集

`docs/specification/` 配下の仕様書で使う語を統一するための辞書。仕様書ではこの表の「採用する語」を使い、「使わない言い換え」は使わない。新しい語を導入するときはこの表に追加する

- 語の表記は `packages/server/docs/architecture/` (参照実装の文書) に合わせる。英語のまま使う語 (Read View、extent、segment、Pin など) はそのまま採用し、MySQL の日本語マニュアルの訳語は「使わない言い換え」に置く
- 英語のまま使う語は、初出時に括弧で意味を添えてよい (例: Affected Rows (影響を受けた行数))
- メッセージ名 (`StmtExecute`、`ColumnMetaData` など) と `.proto` 上の識別子は訳さず、バッククォートで書く

## 全般

| 採用する語 | 使わない言い換え | 英語 / ソース上の名前 | 意味・使い分け |
| --- | --- | --- | --- |
| MineSQL | minesql、mineSQL | MineSQL (リポジトリ名とパスは `minesql`) | この仕様書が対象とする、MySQL を参考に作るデータベースの名前。文中の表記は MineSQL に統一し、小文字の minesql はリポジトリ名・パス・URL と、minesql スキーマの名前にだけ使う |
| ユーザー | 利用者、クライアント (人を指すとき) | user | サーバーに接続してステートメントを送る人またはプログラム。認証と権限の記録であるアカウントとは区別する |

## プロトコル

| 採用する語 | 使わない言い換え | 英語 / ソース上の名前 | 意味・使い分け |
| --- | --- | --- | --- |
| X Protocol | X プロトコル | X Protocol | 通信規約そのもの (フレーム + protobuf メッセージ)。`.proto` ファイルが仕様の正 |
| フレーム | パケット、メッセージ (送受信の単位を指すとき) | frame | 送受信の単位 (`length` + `message_type` + `message_payload`) |
| メッセージ | | message | フレームに載る protobuf のメッセージ 1 つ |
| リクエスト | 要求 | request | クライアントからサーバーへのメッセージのうち、シーケンスを開始するもの |
| レスポンス | 応答 | response | リクエストに対してサーバーが返すメッセージ (の列) |
| シーケンス | やり取り、メッセージ列 | message sequence | 1 つのリクエストと、それに続くレスポンスの列 |
| 取得完了メッセージ | 取得完了、リザルトセットの終わり、FetchDone (地の文で) | `FetchDone` | 1 つのリザルトセットの行をすべて送ったことを示すメッセージ。シーケンスはまだ終わらず、Notice と終端メッセージが続く |
| 終端メッセージ | 終端、完了メッセージ | end-state | シーケンスを終わらせるメッセージ (`StmtExecuteOk`、`Ok`、`AuthenticateOk`、`Error`)。取得完了メッセージ (`FetchDone`) は含めない |
| Notice | 通知 | notice | サーバーが送る、リクエストへの直接のレスポンスではないメッセージ (`Mysqlx.Notice.Frame`) |
| 警告 | ワーニング | warning | `Warning` 型の Notice の中身。「警告の Notice」と書く |
| capability | 機能、ケイパビリティ | capability | 接続で何ができるかを表す名前つきの値 |
| 安全な接続 | セキュア接続、暗号化接続 | secure connection (`Connection_type_helper::is_secure_type`) | TLS に切り替えた接続、または Unix ソケット接続。`PLAIN` 認証はここでだけ使える |
| 認証メカニズム | 認証方式、認証プラグイン | authentication mechanism (`mech_name`) | `MYSQL41` / `PLAIN` / `SHA256_MEMORY` |
| namespace | 名前空間 | namespace (`StmtExecute.namespace`) | `sql` / `mysqlx` |
| 管理コマンド | アドミンコマンド | admin command | `mysqlx` namespace で実行するコマンド |
| リザルトセット | 結果セット | resultset | `ColumnMetaData` の列と `Row` の列からなる、1 つの結果の集まり |
| 深刻度 | 重大度、レベル | severity (`ERROR` / `FATAL`) | `Error` メッセージがシーケンスだけを中断するか、接続を閉じるか |
| SQLSTATE | | SQLSTATE (`sql_state`) | エラーの種類を表す 5 文字の値で、`Error` の `sql_state` に入る。同じ番号のエラーでも、作る部品で値が違うことがある |
| Expect ブロック | 期待ブロック、エクスペクテーション | expectation block | `Expect.Open` から `Expect.Close` までの、条件つきで実行するリクエストの範囲 |

## SQL の実行

| 採用する語 | 使わない言い換え | 英語 / ソース上の名前 | 意味・使い分け |
| --- | --- | --- | --- |
| ステートメント | 文、クエリ | statement | 実行する SQL の 1 単位。SQL であることを強調するときは「SQL ステートメント」 |
| コンテキスト化 | 文脈化、contextualize (地の文で) | contextualization (`contextualize`) | MySQL のパーサーで、parse tree をルートノードから辿り、各ノードをコンテキスト (どのクエリブロックの中か、内部セッションの実行状態) に当てはめて AST を組み立てる段階。MineSQL は持たず、構文解析が AST を直接作る |
| AST | 構文木、構文ツリー | abstract syntax tree (MySQL では parse tree と、コンテキスト化後の AST を区別する) | パーサーの出力。MineSQL では MySQL の `Query_block` / `Item` に相当する構造を未解決の状態で作ったもので、プリペアが同じノードに解決結果を書き込み、オプティマイザとエグゼキュータも同じ構造を使う |
| ツリー | 木、木構造、Tree | tree | ノードの入れ子で表した構造。「式のツリー」のように使う |
| クエリブロック | SELECT 単位、クエリ単位 | query block (`Query_block`) | 1 つの SELECT に対応する意味の単位 (テーブル一覧、select list、条件、グループ化、並び替え、件数制限) |
| テーブル参照 | テーブル項目、FROM の項目 | table reference (`Table_ref`) | FROM の項目 1 つを表す AST のノード。スキーマ名、テーブル名、別名を持ち、プリペアが解決すると定義を指す |
| カラム参照 | カラム項目、フィールド参照 | column reference (`Item_field`) | 式の中でカラムを指す AST のノード。プリペアが解決するとテーブル参照とカラムの位置、型を持つ |
| 未解決 | 未束縛、unresolved | unresolved | AST のノードのうち、書かれた名前がどのテーブル・どのカラムを指すか、式の値の型が何かがまだ決まっていない状態。プリペアが決めると解決済みになる |
| プリペア | 準備、準備フェーズ、resolve | prepare (`Sql_cmd_dml::prepare`) | AST に対して名前解決と型決定を行う段階。データディクショナリを参照するのはここ |
| オプティマイザ | 最適化 (段階を指すとき)、最適化器、プランナー | optimizer (Query Optimizer) | 解決済みの AST から実行計画を選ぶモジュールと、その段階 |
| エグゼキュータ | 実行 (段階を指すとき)、実行器、実行エンジン | executor (Query Executor) | 実行計画を実行し、結果を返すモジュールと、その段階。SQL コマンドの `execute` のうち DML の部分を担う |
| SQL コマンド | 実行コマンド、コマンドオブジェクト、ステートメントオブジェクト | `Sql_cmd` | ステートメント 1 つの AST を持ち、そのステートメントのプリペアと実行を行うもの。ステートメントの文字列そのものではない。パーサーの出口で AST から作り、内部セッションがプリペアしてから実行する |
| SQL コマンドのプリペア | `prepare`、プリペアの操作 | `Sql_cmd::prepare` | SQL コマンドの 2 つの操作のうち、権限の検査、名前解決、型決定をする方。プリペアのモジュールが中身を担う |
| SQL コマンドの実行 | `execute`、実行の操作、X の実行操作 | `Sql_cmd::execute` | SQL コマンドの 2 つの操作のうち、ステートメントを実行する方。中身は種別ごとに違い、DML ではオプティマイザとエグゼキュータを呼ぶ |
| パラメータ | 引数 (プレースホルダに入る値を指すとき) | `StmtExecute.args` (`sql` namespace) | ステートメント中のプレースホルダ `?` を置き換える値。管理コマンドに渡す名前付きの値は「引数」と呼ぶ |
| プレースホルダ | ワイルドカード | placeholder (`?`) | ステートメント中でパラメータが入る位置 |
| Affected Rows | 影響行数、影響を受けた行数 | `ROWS_AFFECTED` | ステートメントが変更した行数。Notice の `SessionStateChanged` で送られる |
| Last Insert ID | 生成された ID、自動採番値、auto-generated ID | `GENERATED_INSERT_ID` (X Protocol の Notice)、`last_insert_id` (classic の OK パケット)、`LAST_INSERT_ID()` | 直前のステートメントで AUTO_INCREMENT により生成された値。Notice の `SessionStateChanged` で送られる |
| 実行ステータス | 実行結果の付帯情報 | (`ROWS_AFFECTED` / `GENERATED_INSERT_ID` / `PRODUCED_MESSAGE`) | リザルトセットとは別に Notice で届く、実行に関する情報の総称 |
| 内部セッション | THD、サーバーセッション | internal session (`srv_session`、実装上は THD) | セッションごとに 1 つあり、受け取ったステートメントをパーサーで解析し、プリペアしてから実行する部分。実行ユーザー、デフォルトスキーマ、トランザクションの状態、エラーと警告、kill の要求を持ち、SQL はこの状態のもとで実行される |
| 実行コンテキスト | 実行の文脈、セッション状態、コンテキスト | (THD が持つ状態) | 内部セッションが持つ、実行ユーザーとグローバル権限、デフォルトスキーマ、トランザクションの状態、診断領域 (エラーと警告)、kill の要求の集まり |
| 診断領域 | 診断、エラーと警告の記録 | diagnostics area (`Diagnostics_area`) | 内部セッションが持つ、現在のステートメントのエラー (1 つ) と警告 (並び) の記録。ステートメントごとにリセットする |
| 実行ユーザー | 身元、セキュリティコンテキスト (MySQL の用語) | security context (`priv_user`) | 内部セッションが SQL を実行するときのアカウント。認証の成功後に設定され、権限の判定や `CURRENT_USER()` の値になる |
| データディクショナリ | 辞書、カタログ (単独では使わない)、メタデータストア | data dictionary (`sql/dd`) | スキーマ・テーブル・カラム・インデックス・外部キーの定義を保持し、名前解決と DDL に提供する部分。アカウントはシステムテーブルに置き、ここには含めない |
| ディクショナリテーブル | DD テーブル、データディクショナリテーブル | dictionary table (`mysql.tables` など) | 定義を行として持つテーブル。MySQL では mysql スキーマ、MineSQL では minesql スキーマにあり、ユーザーからは見えない。`user` などのシステムテーブルとは別物 |
| ディクショナリオブジェクト | DD オブジェクト、メタデータオブジェクト | dictionary object (`dd::Schema`、`dd::Table`) | ディクショナリテーブルの行を組み立てた、定義のメモリ上の表現。テーブルのオブジェクトはカラムとインデックスを含む |
| オブジェクトキャッシュ | ディクショナリキャッシュ、DD キャッシュ | shared dictionary cache (`Shared_dictionary_cache`) | 読み込み済みのディクショナリオブジェクトを全ての接続で共有して保持するキャッシュ |
| ディクショナリクライアント | キャッシュクライアント、DD クライアント | dictionary client (`Dictionary_client`) | 定義の取得・保存・変更・削除の操作をまとめたもので、内部セッションごとに 1 つある。使用中のオブジェクト (取得してまだ解放していないもの) の一覧を持ち、同じ定義の再取得に使う。MySQL では local object registry |
| メタデータロック | MDL、定義のロック | metadata lock (`MDL_context`、`sql/mdl.cc`) | テーブルやスキーマの定義ごとに持つロック (共有、排他、`ALTER TABLE` のための昇格できる共有など) で、定義を読むセッションと変えるセッションを直列化する。トランザクションの終わりまで持つ。行ロックとは別 |
| 永続統計 | 統計情報、インデックス統計 | persistent statistics (`innodb_table_stats` / `innodb_index_stats`) | テーブルの行数とインデックスのキー値の種類数を、minesql スキーマのシステムテーブルに保存したもの。オプティマイザがコスト計算に使い、行の 10% が変わると背景スレッドが計算し直す |
| ヒストグラム | ヒストグラム統計 | histogram statistics (`histograms::Histogram`) | 1 つのカラムの値の分布を、値の順に並べたバケットで表す統計。`ANALYZE TABLE ... UPDATE HISTOGRAM` で作り、オプティマイザが条件のフィルタ率の計算に使う。種類は singleton と equi-height の 2 つ |
| バケット | | bucket | ヒストグラムの 1 区切り。singleton では値 1 つ、equi-height では値の範囲 (下限と上限) を表し、累積の割合を持つ |
| 選択性 | 選択率 | selectivity | 1 つの述語を満たす行の割合 (0〜1)。ヒストグラムやインデックスの統計から求め、条件のフィルタ率の計算に使う |
| カラムの統計 | カラム統計 | column statistics (`dd::Column_statistics`、`mysql.column_statistics`) | 1 つのカラムのヒストグラムを持つディクショナリオブジェクト。スキーマ名、テーブル名、カラム名から作った名前で取得する最上位のオブジェクトで、名前ごとにメタデータロックを持つ |
| 照合順序 | コレーション | collation | 文字列の大小と等しさを決める規則。MineSQL は、文字の文字列に utf8mb4_0900_ai_ci を、`VARBINARY` の値に binary を使う |
| 範囲オプティマイザ | | range optimizer | WHERE の条件をインデックスごとに読む区間に変え、区間の行数を見積もって範囲走査などの候補を作るオプティマイザの部分 |
| スキップスキャン | | skip scan | 複合インデックスの先頭のカラムに条件がないときに、先頭のカラムの値ごとに範囲走査を繰り返す読み方 |
| MRR | Multi-Range Read | multi-range read | セカンダリインデックスで集めた行の位置を主キーの順に並べてから、テーブルの行を引く読み方 |
| インデックス拡張 | | index extensions (`use_index_extensions`) | セカンダリインデックスのキーを、後ろに主キーのカラムを足したものとしてオプティマイザが扱うこと |
| インデックス条件プッシュダウン | インデックスコンディションプッシュダウン、ICP | index condition pushdown | 段の条件のうちインデックスのカラムだけで評価できる部分を、インデックス条件として段に付けること |
| ビルド側 | | build input | ハッシュ結合で、行をハッシュ表に溜める側の入力。内部表がビルド側になる |
| プローブ側 | | probe input | ハッシュ結合で、1 行ごとにハッシュ表を引く側の入力。それまでの結合の結果がプローブ側になる |
| 開いたテーブル | テーブルハンドル、テーブルオブジェクト | opened table (`TABLE`、`handler`) | 内部セッションがテーブルを開いたときにできる、そのセッション専用の操作の口。定義から組み立てた内部形式と走査の現在位置を持ち、ステートメントの終わりに閉じる |
| 行形式 | サーバーの行形式、行バッファ | row format (`TABLE::record[0]`) | サーバーとストレージエンジンの間で行を受け渡すときの表現。ストレージエンジンの内部のレコード形式とは区別する |
| Read View | 読み取りビュー、リードビュー、スナップショット | read view (`ReadView`) | Consistent Read で、どのトランザクションの変更まで見えるかを決める記録。REPEATABLE READ ではトランザクションの最初の読み取りで作り、READ COMMITTED ではステートメントごとに作り直す |
| Consistent Read | 一貫性読み取り、一貫読み取り、ノンロッキングリード | consistent read | ロックを取らず、Read View に従って行の版を選ぶ読み取り。`FOR UPDATE` / `FOR SHARE` のない SELECT が行う |
| filesort | ファイルソート、ソート | filesort | インデックスの順で ORDER BY を満たせないときに行を並べ替える処理。ソートバッファに収まらない分は一時ファイルへ退避してマージする。MySQL の日本語マニュアルも英語のまま使う |
| クラッシュリカバリ | リカバリ、復旧 | crash recovery | サーバーが途中で止まった後の起動で、redo ログを適用してページを最新にし、未完了のトランザクションを undo ログで戻すこと |
| redo ログ | REDO ログ、WAL | redo log | ページを変える前にその変更を書く先行書き込みのログ。クラッシュリカバリでは、チェックポイント以降の記録をページに適用する |
| undo ログ | UNDO ログ | undo log | 行の変更前の版を残す記録。ロールバックと、Consistent Read での古い版の読み出しに使い、起動時には未完了のトランザクションの一覧をここから復元する |
| ロールバックセグメント | ロールバックセグメント (rseg) | rollback segment (`trx_rseg_t`) | undo テーブルスペースの中で undo ログを束ねる単位。ヘッダーに undo スロットの配列と History List の base node を持つ。tablespace の segment とは別の語 |
| undo スロット | | undo log slot | ロールバックセグメントのヘッダーにある、1 つの undo ログの先頭ページを指す枠。トランザクションは undo ログを割り当てるときに空きのスロットを 1 つ使う |
| 挿入 undo ログ | INSERT undo ログ | insert undo log | 挿入の取り消しを記録する undo ログ。ロールバックでだけ使い、トランザクションの終わりに解放するか、次のトランザクションのために取っておく |
| 更新 undo ログ | UPDATE undo ログ | update undo log | 更新と削除マークの取り消しを記録する undo ログ。ロールバックと Consistent Read で使い、コミットで History List に入れる |
| undo ログレコード | undo レコード | undo log record | undo ログに書く、行 1 つへの 1 つの変更の、変更前の値の記録 |
| ロールバックポインタ | roll pointer、DB_ROLL_PTR | roll pointer | クラスタ化インデックスのレコードが持つ、最新の undo ログレコードの位置。挿入 undo ログかの印、undo テーブルスペースの番号、ページ番号、ページ内の位置からなる |
| トランザクション番号 | trx_no、コミット番号 | transaction number (`trx_t::no`) | トランザクション ID と同じカウンタから、コミットの直前に取る値。コミットの順を表し、パージで消してよい undo ログを決めるのに使う |
| 読み取り専用トランザクション | | read-only transaction | トランザクション ID 0 で始まり、まだ書き込んでいないトランザクション。進行中の読み書きのトランザクションの一覧に入らず、書き込みの前に読み書きのトランザクションに切り替わる |
| セーブポイント | | savepoint | ロールバックで戻す先を表す、undo ログレコードの番号。ステートメントの開始時点のものは、ステートメントのロールバックで使う |
| トランザクションシステムのページ | TRX_SYS ページ | transaction system header page (`FSP_TRX_SYS_PAGE_NO`) | システムテーブルスペースの固定のページで、トランザクション ID のカウンタの値を持つ |
| History List | 履歴リスト | history list | コミット済みでまだパージしていない更新 undo ログを、コミットの順につないだファイル上のリスト |
| redo ログレコード | redo レコード、ログレコード | redo log record (`mlog_id_t` の型ごとの記録) | redo ログに書く、ページ 1 つへの 1 つの操作の記録。型、テーブルスペース ID、ページ番号と、型ごとの中身を持つ |
| ログブロック | | log block | redo ログファイルを 512 バイトに区切った単位で、ヘッダー、データ部、チェックサムを持つ |
| グループコミット | | group commit | 複数のトランザクションのコミットを、redo ログの 1 回の同期で済ませること |
| チェックポイント | | checkpoint | その LSN までの変更がページに書き込み済みであることを示す redo ログ上の位置。クラッシュリカバリはこの位置から redo ログを適用する |
| LSN | ログシーケンス番号 | log sequence number (LSN) | redo ログの先頭からのバイト位置で、変更の順序を表す番号 |
| 二重書き込みバッファ | ダブルライトバッファ | doublewrite buffer | ページをテーブルスペースに書く前に写しを書いておく領域。書き込みが途中で止まったページを、クラッシュリカバリで写しから直す |
| パージ | | purge | コミット済みのトランザクションが残した古い版と削除マークつきのレコードを、どの Read View からも見えなくなった後に消す背景処理 |
| 行ログ | オンラインログ、online log | online log (`row_log_t`) | INPLACE の `ALTER TABLE` の間に、ほかのトランザクションが行った変更の記録。作るインデックスごとか、作り直すテーブルに 1 つ持ち、構築の後に適用する |
| 一括ロード | バルクロード | bulk load (`Btree_load`) | 並べ替えたエントリーで、リーフノードから順にページを埋めて B+Tree を作る処理。redo ログを書かず、終わりにページをまとめて書き出す |
| フラッシュ LSN | | flushed LSN (`FIL_PAGE_FILE_FLUSH_LSN`) | 正常終了の最後に、システムテーブルスペースの先頭のページに書く LSN。起動時にチェックポイントと比べて、クラッシュリカバリが要るかを決める |
| 動的メタデータ | | dynamic metadata (`PersistentTableMetadata`) | redo ログに記録し、隠しテーブル `innodb_dynamic_metadata` に控えを書く、テーブルの状態。インデックスの破損の印と AUTO_INCREMENT のカウンタ |
| ストレージエンジンの隠しテーブル | | hidden SE table (`innodb_ddl_log` など) | ストレージエンジンが定義し、ストレージエンジンだけが読み書きする minesql スキーマのテーブル。ユーザーは参照も変更もできない |
| 起動時の初期化 | bootstrap (地の文で)、ブートストラップ | bootstrap (`dd::bootstrap`) | 初回の起動でディクショナリテーブルと minesql スキーマ (MySQL では mysql) を作り、2 回目以降は既存のディクショナリテーブルを開いて定義を読める状態にする手順 |
| 原子的な DDL | Atomic DDL、アトミック DDL | atomic DDL | 1 つの DDL のディクショナリテーブルの変更とストレージエンジンの操作を、まとめて確定するか、まとめて残さないかのどちらかにすること。ユーザーのトランザクションに DDL を含められること (トランザクショナルな DDL) とは別 |
| 暗黙のコミット | 自動コミット (この意味では使わない) | implicit commit | DDL などの実行前後に、そのセッションで進行中のトランザクションが自動的にコミットされること |
| DDL ログ | | DDL log (`mysql.innodb_ddl_log`) | 原子的な DDL のために、ストレージエンジン側の戻せない操作を記録しておく隠しテーブル。コミット後の後始末と、失敗やクラッシュ後の取り消しに使う |
| テーブル | 表 | table | 行とカラムからなるデータの入れ物で、スキーマに属する。文書内の表 (markdown の表) は「表」、tablespace は「テーブルスペース」と書き、この語は使わない |
| カラム | 列、フィールド | column | テーブルを構成する縦の項目 (行と対)。文書内の表の縦の項目を指すときは「欄」と書く |
| 外部キー | FK、参照整合性制約 | foreign key | 子のテーブルのカラムの値が、親のテーブルのキーの値として存在することを保証する制約。子の側のテーブルの定義に属する |
| 行 | レコード (ページ上の物理形式を指すとき以外)、タプル | row (`Row` メッセージ、Affected Rows) | テーブルの横 1 件のデータ。SQL、プロトコル、ディクショナリの文脈で使う。文書内の表の行は「表の行」(DB のものは「テーブルの行」) と書けば区別できる |
| レコード | 行 (ページ上の物理形式を指すとき) | record (InnoDB の `rec_t`) | 行をページに格納した物理形式で、ストレージの文脈で使う。SQL、プロトコル、ディクショナリの文脈では「行」を使う |
| スキーマ | データベース (MySQL では `SCHEMA` と `DATABASE` は同義) | schema / database | テーブルの名前空間。システムテーブルは minesql スキーマに置く |
| mysql スキーマ | システムスキーマ、mysql データベース、mysql システムスキーマ (マニュアルの節名) | the mysql system schema | MySQL がシステムテーブルとディクショナリテーブルを置くスキーマ (MineSQL の対応物は minesql スキーマ)。MySQL のマニュアルが system schema と呼ぶのはこのスキーマで、監視用のビューを集めた `sys` スキーマや `information_schema` / `performance_schema` とは別のスキーマ |
| minesql スキーマ | システムスキーマ、mysql スキーマ (MineSQL のものを指すとき) | | MineSQL がシステムテーブル (`user`) とディクショナリテーブルを置くスキーマ。MySQL の mysql スキーマに相当し、名前は写さない |
| デフォルトスキーマ | 既定スキーマ、カレントスキーマ、デフォルトデータベース | default schema (`AuthenticateStart.schema`、Notice の `CURRENT_SCHEMA`) | スキーマ名を付けずに書いたテーブル名を、どのスキーマで探すかを決めるスキーマ。接続時の指定で決まり、`USE` で切り替わる |
| システムテーブル | システムテーブル、メタデータテーブル | system table (`mysql.user` など) | アカウントと権限、設定、ログなど、サーバーの動作に必要な情報を持つテーブル。定義を持つディクショナリテーブルとは区別する |
| ユーザーが作成したテーブル | 利用者のテーブル、ユーザーテーブル、普通のテーブル | user-created table、user table | ユーザーが `CREATE TABLE` で作ったテーブル。ディクショナリテーブルとシステムテーブルと区別する |
| テーブルスペース | 表領域 (Oracle Database の呼び名)、テーブル領域 | tablespace | テーブルとインデックスのページを格納するストレージエンジンのファイル。InnoDB にはシステム、file-per-table、一般、undo、一時の種類がある。MineSQL は minesql スキーマのテーブルを置く固定 ID の共有テーブルスペースを 1 つ持ち、ユーザーが作成したテーブルはテーブルごとに持つ |
| extent | エクステント | extent | テーブルスペースの中で連続する固定数のページのまとまり。ページの割り当てと解放の単位 |
| segment | セグメント、file segment | file segment (`fseg`) | テーブルスペースの中で 1 つの利用者 (B+Tree のリーフ用・ブランチ用など) がまとめて伸ばす領域。 extent と単独のページを持つ。ロールバックセグメントは別の語 |
| inode | | inode (`fseg_inode_t`) | segment の管理情報 (segment ID、持っている extent の一覧、単独のページの一覧) を持つページ上の構造 |
| 永続カーソル | | persistent cursor (`btr_pcur_t`) | mini-transaction をまたいで、B+Tree の走査の位置を保つカーソル。位置を控えるときにページの変更回数も控える |
| ページの変更回数 | modify clock | modify clock (`buf_block_t::modify_clock`) | ブロックごとに持つ数で、ページのレコードを指す位置が古くなりうる操作のたびに 1 増える。永続カーソルが控えた位置をそのまま使えるかの判定に使う |
| 検索のモード | | page cursor mode (`PAGE_CUR_G` / `GE` / `L` / `LE`) | B+Tree の検索で、キーに対してどのレコードにカーソルを置くかを決める 4 つのモード (G、GE、L、LE) |
| 早めの分割 | | (`btr_cur_optimistic_insert` の分割の条件) | クラスタ化インデックスのリーフノードで、後の更新に使う空きを残すために、入る空きがあっても分割に進むこと |
| フリーリスト | 空きリスト | free list | バッファプールでページが入っていないブロックをつないだリスト |
| Pin | 固定、buffer fix | buffer fix (`buf_fix_count`) | ブロックを使っている間、追い出しと再利用をさせないために付ける印。読み書きの間だけ付ける |
| システムテーブルスペース | space 0、`ibdata1` | system tablespace | トランザクションシステムのページと ID のカウンタを固定のページ番号で持つテーブルスペース。テーブルとインデックスのデータは置かない |
| 名前解決コンテキスト | 名前解決の文脈、スコープ、名前空間 (名前解決の話をするとき) | name resolution context (`Name_resolution_context`) | クエリブロックごとに持つ、見えているテーブルの一覧。カラム名を探す範囲で、外側のコンテキストを辿れる |
| 型決定 | 型解決、型推論 | type resolution (`resolve_type`) | 式の各ノードの型を、型の規則に従って決める段階。プリペアが行う |
| 結合の単純化 | 結合の平坦化、ON の WHERE への移動 | join simplification | プリペアの最後に、内部結合の ON 条件を WHERE に移し、FROM の入れ子を平坦なテーブルの並びにする変換。MySQL では外部結合の内部結合化も同じ段階で行う |
| ロック読み取り | ロック付き読み取り、ロッキングリード、Current Read | locking read (`SELECT ... FOR UPDATE`) | 読んだ行にロックを取る SELECT。`FOR UPDATE` は排他ロック、`FOR SHARE` (同義語 `LOCK IN SHARE MODE`) は共有ロックを取る |
| 待機キュー | 待ち行列、ロック待ちのキュー | lock wait queue | 同じレコードのロックを待つトランザクションを、待っている順に並べたもの |
| デッドロック | | deadlock | 複数のトランザクションが互いの持つロックを待ち、どれも進めなくなった状態。ストレージエンジンが検出し、片方のトランザクション全体を戻す |
| レコードロック | 行ロック (レコードだけを指すとき) | record lock (`LOCK_REC_NOT_GAP`) | インデックスのレコード 1 つを守るロック。共有 (S) と排他 (X) がある |
| ギャップロック | 範囲ロック | gap lock (`LOCK_GAP`) | インデックスのレコードの間の隙間を守り、その隙間への挿入を止めるロック |
| ネクストキーロック | | next-key lock (`LOCK_ORDINARY`) | レコードとその直前のギャップをまとめて守るロック。REPEATABLE READ のロック読み取りで使い、READ COMMITTED では重複の検査にだけ使う |
| 挿入意図ロック | インサートインテンションロック | insert intention lock (`LOCK_INSERT_INTENTION`) | 挿入が入るギャップに挿入の意図を表すロック。他の挿入意図とは衝突せず、ギャップロックとは衝突する |

## 接続とディスパッチ

| 採用する語 | 使わない言い換え | 英語 / ソース上の名前 | 意味・使い分け |
| --- | --- | --- | --- |
| クライアント | | client | プロトコルの端点としての、接続してくる側 |
| クライアントプログラム | | | X Plugin 内部の「接続 (Client)」と同じ図に登場するときの、接続してくる側の呼び方 |
| サーバー | サーバー本体 | server | プロトコルの端点としての、接続を受ける側 (X Plugin を含む mysqld 全体) |
| 接続 | コネクション、クライアント (X Plugin 内部の要素を指すとき) | connection (X Plugin の実装上は `Client`) | 受け付けた TCP / Unix ソケット接続 1 本と、それに対応するサーバー側の要素 |
| セッション | | session (`Session`) | 1 本の接続の認証の進行と、認証後のコマンドの受け渡しを担うもの。SQL の実行は内部セッションに任せる |
| コネクションハンドラー | 接続層、コネクションハンドラ | connection handler | 接続の受付からセッションの確立・切断までを担う部分 |
| ハンドラ | 種別ごとの処理、ハンドラー | handler | ディスパッチャがリクエストの種別ごとに持つ処理の単位 (SQL ステートメント、管理コマンド、Expect ブロック)。認証メカニズムのものは「認証ハンドラ」と呼び分ける |
| 認証ハンドラ | 認証プラグイン (X Plugin 側を指すとき)、SASL ハンドラ | authentication handler (`iface::Authentication`、`Sasl_*_auth`) | 認証メカニズム 1 つ分のやり取り (チャレンジの生成、応答の受け取り) を進める部品。`AuthenticateStart` ごとに作られる |
| 監査イベント | 監査通知、audit event | audit event (`MYSQL_AUDIT_*`) | MySQL がサーバー内の出来事 (接続、ステートメントの実行、アカウントの変更など) を登録済みのプラグインに知らせる通知。X Plugin はアカウントの変更の通知を受けて SHA256 パスワードキャッシュのエントリを消す。MineSQL はこの仕組みを持たない |
| アカウント照合ハンドラ | アカウント照合 (構成要素を指すとき)、認証チェック、資格情報の検証 | account verification (`Account_verification_handler`) | 資格情報をアカウント情報 (MySQL では `mysql.user` の行) と比べ、結果を返すもの |
| SHA256 パスワードキャッシュ | パスワードキャッシュ | `SHA256_password_cache` | `SHA256_MEMORY` の照合に使う、アカウントごとのパスワードのハッシュを保持するサーバー内のキャッシュ |
| アカウント | ユーザー (アカウントを指すとき) | account (`mysql.user` の 1 行、`'user'@'host'`) | ユーザーの名前とホストの組に、認証文字列とグローバル権限を結びつけたもの。MineSQL のホストは `%` のみ |
| アカウント管理ステートメント | アカウント文、ユーザー管理文、DCL | account management statements (`CREATE USER` / `ALTER USER` / `DROP USER`) | アカウントを作成・変更・削除するステートメント。`GRANT` / `REVOKE` は含めない |
| ACL | アクセス制御、権限システム、アカウントと権限 | ACL (`sql/auth` の `acl_*`。Access Control List) | アカウントとグローバル権限を `minesql.user` テーブルに保存し、アカウント管理ステートメントと `GRANT` / `REVOKE` を実行し、権限の検査の規則を定めるモジュール。MySQL のソースがこの部分をこう呼ぶ |
| グローバル権限 | 全体権限、静的権限 | global privileges (`mysql.user` の `*_priv` カラム、`GRANT ... ON *.*`) | スキーマやテーブルを限定しない権限。MineSQL が持つ唯一の粒度で、認証の成功時に実行ユーザーに設定する |
| デリゲート | 結果の受け口、コールバック | command delegate (`ngs::Command_delegate`、`Streaming_command_delegate`) | ステートメントの実行 1 回につき作られ、内部セッションからのコールバック (カラム定義、行、完了、エラー) を受けてプロトコルのメッセージに変換して送る部品 |
| コマンドディスパッチャ | ディスパッチャ (初出時)、コマンドディスパッチャー | command dispatcher (`Dispatcher`) | セッションが受け取ったリクエストを振り分け、内部セッションに委ねて、レスポンスを返す部分 |
| 受け付ける / 受付 | accept する、アクセプト | accept | 接続を受け入れること。動詞は「受け付ける」、名詞は「受付」 |
| 切断 | 接続を閉じる (曖昧なとき) | | TCP / Unix ソケット接続を閉じること。セッションを閉じることには使わない |
| セッションを閉じる | セッションの切断 | `Session.Close` | 接続を維持したままセッションだけを終えること |
| kill | 強制終了 | kill (`kill_client`、`KILL` ステートメント) | 他の接続 (または自分自身) を強制的に閉じる操作 |
| acceptor スレッド | 受付スレッド、リスナースレッド | acceptor (スケジューラ名 `network`) | listen ソケットのイベントループを回すスレッド |
| ワーカースレッド | 作業スレッド | worker (スケジューラ名 `work`) | 接続 1 本の処理を担うスレッド |
| Expect スタック | | `Expectation_stack` | セッションごとに持つ、開いている Expect ブロックの入れ子 |

## SQL の構文

| 採用する語 | 使わない言い換え | 英語 / ソース上の名前 | 意味・使い分け |
| --- | --- | --- | --- |
| トークン | 字句、語彙素 | token | 字句解析器が返す最小の単位 (キーワード、識別子、リテラル、記号) |
| キーワード | 予約語 (非予約語を含めて指すとき) | keyword (`lex.h` の `symbols`) | キーワード表に載っている語。予約語と非予約語に分かれる |
| 予約語 | | reserved word | キーワードのうち、引用しないと識別子に使えない語 |
| 非予約語 | | non-reserved keyword (`ident_keyword`) | キーワードのうち、識別子としても使える語 |
| 識別子 | 名前 (構文の話をするとき) | identifier (`IDENT` / `IDENT_QUOTED`) | テーブル名、カラム名、別名などを表す語。引用なしと引用あり (バッククォート) がある |
| リテラル | 定数、即値 | literal | 文字列、数値、真偽値をそのまま書いた値 |
| 16 進数のリテラル | | hexadecimal literal (`X'..'`、`0x..`) | 16 進数の桁でバイト列を書いたリテラル。値は binary の文字列で、数値の文脈ではバイト列を整数として読む。2 進数のリテラル (`B'..'`、`0b..`) も同じ扱い |
| イントロデューサー | | character set introducer (`_binary`、`_utf8mb4`) | 文字列、16 進数、2 進数のリテラルの直前に置き、そのリテラルの文字セットを決める `_` で始まる語 |
| select list | 選択リスト、SELECT リスト、射影、出力カラム | select list | `SELECT` と `FROM` の間に並べた、結果のカラムになる式の並び (`SELECT name, id + 1 FROM users` の `name, id + 1`) |
| 句 | 節 | clause | ステートメントを構成する単位 (SELECT の select list、FROM、WHERE など)。MineSQL の AST はこの単位で構成する |
| 規則 | プロダクション、生成規則 | grammar rule (`sql_yacc.yy` の非終端記号の定義) | 文法ファイルの 1 つの定義。複数の選択肢を持つ |
| 選択肢 | 代替、右辺 | alternative | 規則の中で `\|` で区切られた 1 つの形 |
| 優先順位 | 結合の強さ | precedence (`%left` / `%right` / `%nonassoc`) | 演算子どうしの結び付きの順序。同じ順位での左右の結び付き方は結合性と呼ぶ |
