# EDINET原本取得

**現在の定期対象は下記の Queria です。** 原本取得用 download.yml は無効です。旧「Run workflow」や初期取得例で再開しないでください。日本株の日次市場・ペーパーは [別の運用基盤](https://github.com/seikoubon/japan-swing-market-data) で動きます。Queria が失敗した場合は先に Actions の実行履歴、配信版、既存R2の保存状態を確認します。

## 旧EDINET原本取得の構成（履歴）


金融庁EDINETの有価証券報告書・四半期報告書・半期報告書とその訂正書類を、既存の非公開R2に保存するGitHub Actionsです。初期の対象提出期間は2016年11月14日から2026年11月13日までです。

当時は Actions の「EDINET download」から手動で起動していました。同時取得は1件、要求開始の最短間隔は0.5秒です。R2の取得済み記録を読み込み、保存済みの原本をスキップします。100書類、約2分、または処理終了を契機に変更分をまとめて保存します。

実行には既存のR2チェックポイントと、リポジトリのActions Secretsに設定した `EDINET_API_KEY`、`SWING_S3_BUCKET`、`SWING_S3_ENDPOINT`、`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY` が必要です。最初の動作確認は `max_docs=1`、`max_days=1`、`minutes=3` で実行できます。

## Queriaの財務データ

[Queria financial data](https://github.com/seikoubon/edinet-fetch/actions/workflows/queria.yml) は土日祝日を含め毎日09:37（日本時間、UTC `37 0 * * *`）に配信版を確認します。実行先は GitHub Actions の `main` です。必要な場合は同じ画面の「Run workflow」で `main` を選んで手動起動できます。

定時起動には既存の Cloudflare Cron Triggers を使います。Worker が [queria.yml](.github/workflows/queria.yml) を `workflow_dispatch` で起動します。[Cloudflare 経由の試験実行](https://github.com/seikoubon/edinet-fetch/actions/runs/49592835891)で取得・抽出・保存の成功を確認した後、GitHub 側の `schedule` を削除しました。

起動記録は Actions の実行履歴で確認します。重複を避けるため、受付結果が不明なときは履歴を確認してから手動起動の要否を判断します。配信版の判定に成功し、新しい版がなければ抽出と保存が省略されます。EDINET 原本の取得とは独立しています。

2016年11月14日から確認した配信版に含まれる実行日（日本時間）までの証券コード付き有報・半期報告書・四半期報告書と訂正の一覧、Queriaが提供する主要経営指標・研究開発費・連結子会社数・人的資本を取得します。Parquetと取得版・件数を含むmanifestは非公開R2の `japan-swing/queria/bulk/v1/` に保存します。同じ対象期間・同じ配信版の公開済みスナップショットを再利用します。

出典は金融庁EDINET、加工は[Queria](https://queria.io/datasets/queria/edinet)です。提出書類の一覧と財務数値の収録範囲は異なります。欠損はそのまま保持します。過去の戦略検証では書類の提出日時と訂正履歴を確認してください。
