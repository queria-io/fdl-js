# @queria-io/fdl

[English](README.md) · [Queria の利用ガイド](https://docs.queria.io/connection/fdl-js)

FDL JS は、[FDL](https://github.com/queria-io/fdl) でバージョンを管理するデータセットを SQL で読み取る JavaScript ライブラリです。Node.js、ブラウザ、Cloudflare Workers で使えます。Icebird が Iceberg テーブルを読み、Squirreling が SQL を実行します。データベースサーバーや DuckDB-Wasm の準備は不要です。

## このブランチが読む公開形式

同じ URL の[公開履歴](https://github.com/queria-io/fdl/pull/273)に新旧の版が混在していても接続できます。各行に `fdl:version` があればその値を、なければ `name` を版番号として読みます。たとえば 2.0.0 の追加後も `version: "^1"` は有効な 1 系の最新版を選びます。固定版が一覧から消えた場合や、取下げ・失効した場合はエラーになります。

`resolve()` は公開一覧を読みます。`connect()` は固定した目録を取得して検証し、表があるときに限ってカタログに接続します。ファイルや依存先だけのパッケージに REST は不要です。[同梱のパッケージ](test/v2/README.md) では `pnpm test:v2` で配信元への通信なしに試せます。

表を持たないパッケージでは、`resolve()` が返す `catalogUrl` は候補です。`connect()` は単一接続でも `datasets` の各要素でもこのプロパティを省略します。Bearer トークンは HTTPS またはローカル開発用の HTTP（`localhost`、`127.0.0.1`、`[::1]`）に限ります。

## 名前で開く（開発版）

開発版では `await connect("queria/calendar@1.2.1")` や `await connect({ dates: "queria/calendar@1.2.1", codes: "queria/lg_code@1.2.0" })` と書けます。既定では名前を Queria に送ります。社内の配信先なら第2引数に `{ registry: "https://example.org/packages/" }` を指定してください。URL を直接渡すとその配信先に接続します。以下は公開版 0.37.1 の URL 指定の例です。

## プロジェクトの依存関係を開く（開発版）

ソースの `datapackage.json` と `lockfileVersion: 2` の `fdl-lock.json` を読み込めます。例では `dependencies` に `"dates": { "url": "https://data.queria.io/datasets/queria/calendar/", "version": "^1.2.1" }` を宣言し、対応するロックを用意します。

形式 1 の既存ロックも書き換えずに使えます。保存された目録パスと、指定があればカタログ URL も固定版と照合します。

```js
import { connect } from "@queria-io/fdl";
import pkg from "./datapackage.json" with { type: "json" };
import lock from "./fdl-lock.json" with { type: "json" };

const db = await connect({ package: pkg, lock });
const result = await db.query('SELECT COUNT(*) AS n FROM "dates.calendar.day"');
console.log(await result.toArray());
```

`connect({ package: pkg })` は宣言に合う版を接続時に選び、`connect({ lock })` は固定した版を開きます。両方を渡すと通信前に別名と宣言の一致も確認します。複数の依存先は SQL で `"別名.名前空間.表"` と書いて結合できます。

データの入力と語彙の参照先は同じ `dependencies` に宣言します。SQL に必要な依存先だけを開くには `connect({ package: pkg, lock, only: ["dates"] })` を使います。全項目の形式と宣言の一致をローカルで検査し、指定した別名だけに接続します。省略するとすべて開きます。

保存する依存条件は `1.2.3`（完全一致）、`^1.2.3`、`~1.2.3`、`*`、または `>=1.0.0, <2.0.0` のようなカンマ区切りの比較式です。各バージョンは先頭ゼロのない3つの非負の安全整数で構成します。プレリリースとビルド情報は使えません。`latest` や `^1` は直接接続時だけ使えます。

信頼するプロジェクトだけを読み込んでください。この方法は公開 HTTP(S) の依存先に接続します。すべての宣言と形式 2 のロックの `requested` に `{url, version}` を使います。接続時にレジストリを指定しても保存した URL は変わりません。短縮名は直接接続時と `fdl install` で使えます。配信元の URL を含む JSON 全体をブラウザに配布できるか確認してください。

## 公開データの行数を数える

Node.js のプロジェクトで、このガイドの動作確認に使ったバージョンをインストールします。

```sh
npm install @queria-io/fdl@0.37.1
```

次のコードを `count.mjs` に保存し、Node.js 24 で `node count.mjs` を実行します。全国地方公共団体コードのバージョン 1.2.0 で、都道府県が東京都の行数が `[{ n: 63 }]` と表示されます。認証は不要です。

```js
import { connect } from "@queria-io/fdl";

const db = await connect("https://data.queria.io/datasets/queria/lg_code/", {
  version: "1.2.0",
});
const result = await db.query(`
  SELECT COUNT(*) AS n
  FROM "main.mart_lg_code"
  WHERE prefecture = '東京都'
`);
console.log(await result.toArray());
```

ほかの公開データを読むときは [Queria のデータセット一覧](https://queria.io/ja/datasets) で名前を確認します。FDL v2 のルート URL は `https://data.queria.io/datasets/<所有者>/<データセット>/` です。認証情報、クエリ文字列、フラグメントは付けません。SQL では `"スキーマ名.テーブル名"` 全体を二重引用符で囲み、文字列の値は単一引用符で囲みます。

ブラウザでは同じモジュールを Vite などでビルドし、HTTPS または localhost で開きます。別のオリジンから読む場合は、配信元でカタログとデータの読み取りを許可します。バイト範囲を指定した取得にも対応する必要があります。

## 同じデータで集計を再現する

`version` を省くと、接続時に利用できる最新版を選びます。接続中はすべてのテーブルが同じコミットに固定されます。更新を取り込むには再接続してください。集計結果と一緒にコミット ID を保存すると、後から同じバージョンを指定できます。次の例はバージョンからコミットを調べ、その ID で接続して全 1,965 行を数えます。

```js
import { connect, resolve } from "@queria-io/fdl";

const url = "https://data.queria.io/datasets/queria/lg_code/";
const dataset = await resolve(url, { version: "1.2.0" });
console.log(dataset.commit, dataset.catalogUrl);
const db = await connect(url, { version: dataset.commit });
const result = await db.query('SELECT COUNT(*) AS n FROM "main.mart_lg_code"');
console.log(await result.toArray());
```

- `resolve` はコミット ID、バージョン、カタログ URL などを返します。通常は `datapackage.json` だけを読みます。旧版だけの一覧で `id` がない場合は対象の目録も検証し、ID を取得します。カタログへの接続確認は行いません。
- `version` にはバージョン番号、UUIDv7 のコミット ID、または範囲を指定します。範囲は `*`、`^`、`~`、`=`、カンマや空白でつないだ比較に対応し、利用できる最大のバージョンを選びます。失効版を明示すると `ExpiredError` が発生します。一覧にあるコミットだけを指定できます。
- `versions` は利用できないバージョンも含めて公開一覧の順に返します。`connectCatalog` は、信頼できる `/rest/<commit>` で終わる URL に直接接続します。公開状態と目録のハッシュの確認は省きます。

## 2 つのデータセットを結合する

次の例を `join.mjs` に保存して実行します。別名ごとにバージョンを指定し、全国地方公共団体コードをアドレス・ベース・レジストリの都道府県と市区町村の表に結合します。両方のコミット ID と、結合条件に一致した行数 `[{ n: 1918 }]` が表示されます。

```js
import { connect } from "@queria-io/fdl";

const root = "https://data.queria.io/datasets/queria/";
const db = await connect({
  lg: { url: root + "lg_code/", version: "1.2.0" },
  addr: { url: root + "address_br/", version: "1.3.0" },
});
console.log(db.datasets.lg.commit, db.datasets.addr.commit);
const result = await db.query(`
  SELECT COUNT(*) AS n
  FROM "lg.main.mart_lg_code" l
  JOIN "addr.addresses.prefectures" p ON l.pref_code = p.prefecture_code
  JOIN "addr.addresses.cities" c ON l.lg_code = c.local_government_code
`);
console.log(await result.toArray());
```

別名には半角英数字とアンダースコアを使い、先頭は英字かアンダースコアにします。大文字と小文字は区別します。FROM と JOIN の直後では `"別名.スキーマ名.テーブル名"` と `"別名"."スキーマ名"."テーブル名"` の両方を使えます。後者の各要素にドットは使えません。各接続先のバージョンを並行して解決し、SQL で参照したテーブルだけを読みます。同じ接続設定オブジェクトを再利用すると読み取り処理を共有します。

### 名前でファイルを読む（開発版）

```js
import { resolve } from "@queria-io/fdl";

const pkg = await resolve("https://example.org/analysis/", { version: "1.0.0" });
const yaml = await pkg.resource("population").text();
```

公開目録の論理名か、Iceberg 表 `fdl.resources` の `name` 列の値を指定します。例えば、`await pkg.resource("originals/report.pdf").bytes()` で PDF を取得できます。SDK は目録を先に調べ、一覧表を使う場合は同じコミットの削除されていない行から名前が完全に一致するものを探します。モデルと固定した依存先だけのパッケージでも、カタログに接続せずにモデルを読めます。読み取るたびにファイル全体を取得し、サイズと SHA-256 を検証します。ハッシュ計算には Web Crypto が必要です。バイナリは `bytes()`、UTF-8 は `text()`、JSON は `json()` を使います。いずれも `{ signal }` を渡して中断できます。SQL の生成に使う場合はモデルの内容も検証してください。

### 公開者が指定した依存先を使う

解決済みのデータセットの `describe()` はそのバージョンの目録を、`dependencies()` は直接の依存先をローカル名ごとに返します。どちらも一度取得した目録を再利用します。公開一覧にあるバージョンでは、Web Crypto を使って目録の SHA-256 と信頼する公開一覧の値を照合します。検証対象は取得した目録だけです。Parquet ファイルの照合や依存先の再帰的な取得は行いません。

公開者を信頼できる場合は、接続設定の `url` の代わりに `from`（解決済みの親、または単一データセットへの接続）と `dependency`（依存先のローカル名）を指定できます。選択した HTTP(S) の依存先だけを開きます。公開データのコミット、バージョン、宣言済みハッシュ、データセット IDが親の記録と一致する必要があります。ローカルファイルは開けません。親の認証情報は引き継ぎません。依存先にトークンや独自の fetch を渡すときは、`trustedRoot` に接続を許可するルート URL を正確に指定します。

## 行、列、バッチで結果を受け取る

1 つの結果を読み取れるのは 1 回です。行の配列には `toArray()`、列ごとの一括取得には `toColumns()`、分割して処理する場合は `batches()` を使います。次の例は 1 つの接続で 2 回問い合わせます。先頭の 3 件が文字列 `010006`、`011002`、`011011` として表示され、その後に行数 `3` が表示されます。

```js
import { connect } from "@queria-io/fdl";

const db = await connect("https://data.queria.io/datasets/queria/lg_code/", {
  version: "1.2.0",
});
const sql = 'SELECT lg_code FROM "main.mart_lg_code" ORDER BY lg_code LIMIT 3';
const { columns } = await (await db.query(sql)).toColumns();
console.log(columns.lg_code.values);

let total = 0;
for await (const batch of (await db.query(sql)).batches()) {
  total += batch.rows;
}
console.log(total);
```

各列のデータは `values` に入ります。`valid` があるときは、対応する位置が 0 なら値は null です。通常の配列には null が直接入ります。整数が `bigint` で返る場合は、JSON に変換する前に文字列にするなどの処理が必要です。

## Cloudflare Workers から行数を返す

次のモジュールを Worker のエントリーポイントにします。互換日付 `2026-01-01` で GET リクエストを送ると `[{"n":1965}]` が返ります。接続の再利用は同じリクエスト内に限ります。`query` に渡すシグナルは結果を読み取る間も有効です。`connect` に渡すシグナルは接続時だけ有効です。

```js
import { connect } from "@queria-io/fdl";

export default {
  async fetch(request) {
    const db = await connect("https://data.queria.io/datasets/queria/lg_code/", {
      version: "1.2.0",
      signal: request.signal,
    });
    const result = await db.query('SELECT COUNT(*) AS n FROM "main.mart_lg_code"', {
      signal: request.signal,
    });
    return Response.json(await result.toArray());
  },
};
```

## 認証とキャンセル

非公開データは HTTPS を使い、接続先ごとに `token` と必要に応じて `fetch` を指定します。秘密のトークンはサーバー側で管理します。独自の fetch には絶対 URL とリクエスト設定が渡されます。認証ヘッダー、手動リダイレクト、HEAD、Range、中断シグナルを引き継いでください。不要になった問い合わせは AbortController で中断できます。同期処理中は次の中断確認まで処理が続くことがあります。利用者ごとにキャッシュを分け、権限変更時には接続し直します。

## 性能と精度

同じデータで繰り返し集計するときは接続を再利用します。各接続先でテーブルのメタデータ、Avro、最大 4 MiB（1,024 件）のバイト範囲を保持します。SQL は毎回実行します。次の設定は接続先ごとに指定でき、既定では無効です。

| 設定 | 用途 | 注意点 |
| --- | --- | --- |
| `coalesceRanges` | 同じ Parquet ファイルを同時に読む範囲をまとめる | 範囲の間のデータも転送する |
| `prefetchMetadata` | 表の取得と同時に Avro を 2 件先読みする | 最大 2 件の不要な通信が発生する |
| `sortCacheBytes` | ページを移動するときに並べ替えキーと順位を再利用する | 初回の処理時間やメモリ消費が増える場合がある |

順位キャッシュの予算は保持する索引の推定バイト数です。プロセス全体のメモリ上限は設定しません。昇順と降順で 1 つの索引を共有し、表やキー、条件を変えると作り直す場合があります。行数が分かる単一テーブルで、列または全列を選択し、表名を付けずに int、long、string の 1 列で並べ替え、1〜4,096 行を指定するときに使えます。開始位置も指定できます。絞り込みは同じ 3 種類の型の 1 列と対応する値の比較に限ります。対象外の SQL や予算超過時には通常の処理を使います。表示に必要な未取得の列は別途読みます。

SQL の対応範囲は Squirreling に従います。比較には小数点を除いた整数と、エポックからのマイクロ秒を使います。結果の DECIMAL は固定小数点の文字列、タイムスタンプはミリ秒精度の Date です。下記の SUM を除き、DECIMAL を使う場合やタイムスタンプを比較、集約、並べ替えに使う場合は単一の SELECT に限ります。結合は列名を明記して ON を使い、表間の列名の重複、USING、全列指定は避けます。外側の SELECT にタイムスタンプを表示するだけならこの制限はありません。

1 表の `SUM(amount) AS total` は DECIMAL の小数桁数を保ち、固定小数点の文字列を返します。NULL は除き、すべて NULL のグループには NULL を返します。入力が空の場合、GROUP BY がなければ合計が NULL の 1 行、あれば 0 行を返します。

`GROUP BY company, yr` のように複数の通常列でグループ化できます。同じ SELECT に複数の DECIMAL の SUM を書く場合も、各 SUM に別名を付けます。グループごとに各列の合計だけを更新するため、異なるキーの数が多いほどメモリを使います。

WITH や FROM 内の副問い合わせで複数段にわたって列名を変えたり、後段で `LAG(total) OVER (ORDER BY yr)` を使ったりできます。集計は 1 段までです。合計の再集計、式によるグループ化、DISTINCT、SUM の FILTER、AVG、JOIN、合計を使う算術・比較・並べ替えは、この処理ではエラーになります。

## Iceberg との連携と移行

開発中の SDK では、変更のない表を複数のコミットで共有できます。SQL や接続方法は同じです。読み手は固定 REST の `metadata-location` で共有先を確認します。共有元のバージョンが失効しても、選択したバージョンと共有ファイルが残っていれば読み取れます。共有先を初めて確認した後は、同じ接続でコミットごとの Avro パスの先読みを止めます。

- `icebergResolver` は特定のバージョンのカタログを Icebird から読むための関数です。既定でメタデータを先読みします。止めるには `prefetchMetadata` を false にします。別の Iceberg クライアントには認証情報を個別に設定します。
- `metadataCache()` は `id`、`text`、`size`、`range` を持つストアを包みます。アクセス権ごとに分け、データセットと権限の組み合わせに一意な ID を使い、ファイル末尾までで読み取りを止めます。取得済みのテーブル定義と Avro だけを最大 30 秒、16 件、1 件あたり 256 KiB まで共有します。ID のないストアはそのまま返します。
- 0.36 からはパッケージのルートから SQL 関数を読み込みます。SQL では物理的な行位置を指定できません。従来のファイル読み取りが必要なアプリは移行まで 0.35.0 に固定してください。
- [設計書](design/package-reader.ja.md)、[ローカルのテストデータ](test/v2/README.md)、[リリース手順](.github/workflows/release.yml) も参照してください。開発時には `pnpm check`、`pnpm typecheck`、`pnpm test`、`pnpm build`、`pnpm test:v2`、`bash test/pack.sh` を実行します。ビルド後に `node test/live-performance.mjs` を実行すると、公開データの結果と通信量を確認できます。

### メンテナー向けの公開準備

main への push で CI がパッケージを検査し、Conventional Commits に従ってリリース作成と npm での承認待ち登録の要否を判定します。試用版を用意する場合やコミットを選ぶ場合は、main で「Stage npm release」を手動実行します。基準のバージョンには既存の正式版より新しいバージョン番号を指定します。コミット欄は空欄で実行時点の main、またはその履歴にある完全な小文字の SHA を指定します。

既定のチャネルは `next` です。基準のバージョンごとに末尾が `-next.0` から始まり、公開済みの最大番号の次を使います。承認待ちのバージョンは公開履歴に含まれないため、同じバージョンを再登録する前に承認または破棄します。正式版は `latest` を明示します。実行結果の SHA、バージョン、チャネルを確認してから、検査済みの配布物を npm で承認します。
