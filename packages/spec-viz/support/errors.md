# エラー の MySQL 機能への対応

## 対応表

- ○ エラーメッセージの書式: MySQL と同じ英語の書式の文字列に値を埋め込む (出どころ: docs/specification/errors/errors.md:36)

## ○/× で表せないもの

- `ER_NOT_SUPPORTED_YET` (1235) の使い道: MySQL が対応しない機能に使うエラーを、アカウントのホストに `%` 以外を書いたときにも使う (MySQL はホストでこのエラーにならない) (出どころ: docs/specification/errors/errors.md:235)
