# 原発近海 海水温モニター（GitHub Pages 自動更新版）

NOAA OISST v2.1（0.25度グリッド・1981年9月〜）および GHRSST MUR（0.01度=約1kmグリッド・2002年6月〜）の日次海面水温データを GitHub Actions で毎日自動取得し、GitHub Pages 上に静的サイトとして公開するツールです。

## 構成

- `plants.json` — 監視対象の観測点リスト（日本の原発18地点＋台湾 第三原発）
- `scripts/fetch_sst.py` — NOAA ERDDAP から差分取得して `docs/data/` の静的JSONを生成するスクリプト（Python標準ライブラリのみ）
- `.github/workflows/update-sst.yml` — 毎日 06:15 JST の自動更新および GitHub Pages へのデプロイワークフロー
- `docs/` — GitHub Pages の公開フォルダ
  - `docs/index.html` — グラフ・地図・分析タブ・CSV/PNG出力を備えた静的Webアプリ（`noindex` メタタグ付き）
  - `docs/robots.txt` — クローラー除外設定（`Disallow: /`）
  - `docs/.nojekyll` — GitHub Pages での Jekyll 処理を無効化
  - `docs/data/` — 観測点ごとの静的JSONデータ
    - `manifest.json` — データソース・地点一覧・最終更新日時
    - `<source>/<plant_id>/history.json` — 前年以前の確定済み過去データ（年1回のみ更新）
    - `<source>/<plant_id>/recent.json` — 直近データ（1日1行フォーマットで差分肥大化を防止）

## データ処理負荷と保存容量について

- **保存料・利用料**: GitHub Pages および GitHub Actions の無料枠内で **無料（0円）** で運用できます。
- **毎日更新の負荷**: 2回目以降の自動実行は直近21日分のみを差分取得するため、全19地点×2ソースでも **1〜2分程度** で完了します（Public リポジトリなら Actions 無制限、Private でも月2,000分の無料枠に対して月約60分＝約3%）。
- **容量とGit履歴の肥大化対策**:
  - サイト全体の容量は全19地点×2ソース揃っても **約9〜10 MB**（GitHub Pages の上限 1 GB の約1%）。
  - 確定済みの過去データ（`history.json`）は年に1回しか書き換えず、毎日更新される `recent.json` は 1日1行 で保存するため、Git の差分圧縮が効きリポジトリの肥大化を抑えられます。

## GitHub での公開手順

1. GitHub で新しいリポジトリを作成します（例: `sea-temp-hist`）。
   - ※ GitHub Free プランで GitHub Pages を利用する場合は **Public** リポジトリが必要です。リポジトリ自体も非公開にしたい場合は GitHub Pro 以上で **Private** リポジトリ＋GitHub Pages を利用してください。
2. このフォルダで Git を初期化してプッシュします:
   ```bash
   git init -b main
   git add .
   git commit -m "Initial commit: GitHub Pages automated SST monitor"
   git remote add origin https://github.com/<あなたのユーザー名>/<リポジトリ名>.git
   git push -u origin main
   ```
3. GitHub のリポジトリ画面で **Settings → Pages** を開きます。
4. **Build and deployment → Source** を **`GitHub Actions`** に変更します。
5. **Actions** タブを開き、**`Update SST Data and Deploy Pages`** → **`Run workflow`** を実行します。
   - 初回実行時に、未取得だった地点（福島第一 OISST、福島第二、大間など）と直近数ヶ月分のデータが自動取得され、そのまま GitHub Pages へデプロイされます。
   - 以降は毎日 06:15 JST に自動更新されます。

## 検索エンジン除外（Noindex）についての注意点

本サイトには以下の2つを設定しています。

- `docs/index.html`: `<meta name="robots" content="noindex, nofollow, noarchive, noimageindex">`
- `docs/robots.txt`: `User-agent: *` / `Disallow: /`

> **補足**:
> - `robots.txt` で `Disallow: /` を設定するとクローラーがページ自体にアクセスしなくなるため、万が一外部サイトから URL にリンクが貼られた場合、Google が `<meta name="robots" content="noindex">` を読めず URL だけ検索結果に残るケースがまれにあります。外部リンクを一切貼らない運用であれば問題ありませんが、より確実に Google から除外したい場合は `docs/robots.txt` の `Disallow: /` を外して `meta noindex` に任せる運用も選択肢になります。
> - リポジトリが **Public** の場合、GitHub 上のリポジトリページ自体は GitHub 検索・Web検索の対象になり得ます。リポジトリの説明文・Topics を空にし、他サイトからリンクしないようにすると目立ちにくくなります。

## 観測点の追加・変更

`plants.json` に以下のようなエントリを追加して `main` ブランチへコミットすると、GitHub Actions が自動で全期間の海水温データを取得して公開サイトへ反映します。

```json
{
  "id": "example_plant",
  "name": "サンプル地点",
  "en": "Sample Point",
  "lat": 35.0,
  "lon": 140.0,
  "color": "#3fc1c9"
}
```

## ローカルでの動作確認

```bash
python -m http.server -d docs 8000
```

ブラウザで `http://localhost:8000` を開くと公開版と同じ画面を確認できます。
