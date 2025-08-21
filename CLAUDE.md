# CLAUDE.md

このファイルは、このリポジトリでコード作業を行うClaude Code (claude.ai/code) へのガイダンスを提供します。

## プロジェクト概要

これはNode.jsで構築された日本語バッチ管理システム（バッチ管理システム）で、以下の機能を提供します：
- 表形式UIによるバッチジョブ管理（作成、編集、削除、実行）
- 有効/無効切替付きのcronによるスケジュール実行
- 分散エージェントによるリモート実行（Windows/macOS/Linux）
- 設定可能な待ち時間付き連続実行フロー（0-3600秒）
- WebSocket接続によるリアルタイム監視
- バッチ・エージェント用ソート可能テーブル
- ダウンロード機能付きログ管理

## アーキテクチャ

システムは3つの主要コンポーネントで構成されています：
1. **サーバー** (`server.js`) - ポート3005で動作するメインアプリケーションサーバー
2. **エージェント** (`agent/agent-ws.js`) - ポート5066で動作するリモート実行エージェント
3. **Web UI** (`public/index.html`) - http://localhost:3005 でアクセス可能なフロントエンドインターフェース

通信フロー:
```
Web UI ←→ サーバー (WebSocket) ←→ エージェント (WebSocket)
```

## 開発コマンド

### メインサーバー
```bash
# 依存関係のインストール
npm install

# サーバー起動
npm start
# または
node server.js

# 自動リロード付き開発モード
npm run dev
```

### エージェント
```bash
# エージェントの依存関係をインストール
cd agent
npm install

# WebSocket接続でエージェント起動
npm run start-ws
# または
node agent-ws.js

# エージェントテスト
npm test
# または
node test-agent.js
```

### サービスインストール
```bash
# システムサービスとしてインストール (Windows/macOS/Linux)
cd agent
npm run install-service

# サービスをアンインストール
npm run uninstall-service
```

## 主要ファイルとディレクトリ

- `server.js` - ExpressとWebSocket処理を行うメインサーバー
- `agent/agent-ws.js` - リモートバッチ実行用WebSocketベースエージェント
- `agent/config.json` - エージェント設定 (ポート、同時実行数、ログ設定)
- `public/index.html` - メインWebインターフェース
- `batch_logs/` - バッチIDごとに整理された実行ログ
- `agent/logs/` - エージェント動作ログ

## 重要な実装詳細

### 終了コード処理
システムは成功/失敗の判定に終了コードを大きく依存しています：
- 終了コード 0: 成功
- 終了コード 1+: 失敗

すべてのバッチスクリプトは明示的に終了コードを設定する必要があります：
- Windows: `exit /b 0` または `exit /b 1`
- Linux/Unix: `exit 0` または `exit 1`
- PowerShell: `exit 0` または `exit 1`

### WebSocket通信
- サーバーはポート3005でWebSocketサーバーを実行
- エージェントは `ws://localhost:3005/ws/agent` に接続
- リアルタイムジョブステータス更新とログストリーミング

### ログシステム
- バッチログは `batch_logs/{batchId}/` にタイムスタンプ付きで保存
- 出力キャプチャ用の個別stdoutログ
- エージェントログは `agent/logs/` にローテーション付きで保存 (最大10ファイル、各10MB)

### エージェント設定
`agent/config.json` のデフォルト設定：
- ポート: 5066
- 最大同時実行ジョブ数: 5
- ハートビート間隔: 30秒
- GC間隔でのメモリ最適化

## クイックスタート

プラットフォーム固有の起動スクリプトを使用します：

### Windows
```batch
start.bat
```
or
```powershell
powershell -ExecutionPolicy Bypass -File start.ps1
```

### Linux/Mac
```bash
./start.sh
```

これらのスクリプトはサーバーとエージェントの両方のコンポーネントを自動的に起動します。

## 主要機能実装

### 待ち時間付き連続実行
- **フィールド**: `waitBeforeNext` (0-3600秒)
- **デフォルト**: 0秒 (即座実行)
- **使用方法**: バッチ設定モーダルの「次のバッチ設定」で設定
- **実装**: `server.js:573` の `handleBatchCompletion()` 関数
- **ログ**: 実行ログに待ち時間を表示

### テーブルベースUI
- **バッチ**: ソート可能列 (名前、ステータス、スケジュール、実行場所、最終実行)
- **エージェント**: ソート可能列 (名前、ステータス、プラットフォーム、メモリ、ジョブ数、最終接続)
- **実装**: `sortTable()` と `sortAgentTable()` 関数
- **スタイル**: CSSクラス `.sortable`、`.sort-asc`、`.sort-desc`

### クロスプラットフォームサポート
- **ファイルエンコーディング**: Windows用UTF-8/Shift_JIS処理
- **プロセス制御**: プラットフォーム固有のkillコマンド
- **パス処理**: Unix/Windowsパス正規化
- **起動スクリプト**: すべてのプラットフォーム用 `.bat`、`.ps1`、`.sh`

### ログ管理
- **リアルタイム**: UIへのWebSocketストリーミング
- **ダウンロード**: `/api/batches/{id}/logs/download/{filename}` 経由の標準出力ログ
- **ローテーション**: ファイルサイズ闾値に基づく自動クリーンアップ
- **構造**: 実行コンテキスト付きタイムスタンプエントリ

## 重要なデータ構造変更

### バッチオブジェクトスキーマ
```javascript
{
  id: string,
  name: string,
  command: string,
  schedule: string,
  scheduleType: string,
  scheduleEnabled: boolean,
  executionAgent: string,
  onSuccessAction: 'none' | 'run_next',
  onErrorAction: 'stop' | 'run_next' | 'ignore',
  nextBatchId: string,
  waitBeforeNext: number, // 新規: 0-3600秒
  status: 'stopped' | 'running' | 'completed' | 'error',
  lastRun: string | null,
  logs: array
}
```

### 更新されたAPIエンドポイント
- `POST /api/batches` - `waitBeforeNext` パラメータを受け入れるようになりました
- `PUT /api/batches/:id` - `waitBeforeNext` パラメータを受け入れるようになりました
- `GET /api/batches` - レスポンスに `waitBeforeNext` を返すようになりました

### 更新されたUI関数
- `fillBatchForm()` - 待ち時間フィールドを設定
- `clearBatchForm()` - 待ち時間を0にリセット
- `getNextBatchText()` - 表示で待ち時間を表示
- `handleBatchCompletion()` - 遅延実行のために待ち時間を使用