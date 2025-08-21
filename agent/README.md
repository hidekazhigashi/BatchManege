# バッチ実行エージェント

軽量で高性能なバッチ実行エージェントです。リモートサーバーでバッチジョブを実行するための常駐サービスとして動作します。

## 特徴

- **軽量設計**: メモリ使用量を128MB以下に抑制
- **クロスプラットフォーム**: Windows、macOS、Linuxに対応
- **サービス化**: OS標準のサービス管理機能に対応
- **並行実行**: 複数のバッチジョブを同時実行可能
- **メモリ最適化**: 自動ガベージコレクションとメモリ監視
- **ログ管理**: 実行ログの自動管理とローテーション

## システム要件

- Node.js 14.0.0以上
- RAM: 最低128MB（推奨256MB）
- ディスク: 最低100MB

## インストール

### 1. 依存関係のインストール

```bash
cd agent
npm install
```

### 2. 設定ファイルの編集

`config.json`ファイルを編集して、環境に合わせて設定を変更してください。

```json
{
  "agent": {
    "port": 8080,
    "host": "0.0.0.0",
    "maxConcurrentJobs": 5
  }
}
```

### 3. プラットフォーム別インストール

#### Windows

```cmd
# 管理者権限でコマンドプロンプトを開く
npm run install-service
```

サービス管理:
```cmd
# サービス開始
net start BatchAgent

# サービス停止
net stop BatchAgent

# サービス削除
npm run uninstall-service
```

#### Linux (systemd)

```bash
# scripts ディレクトリに移動
cd scripts

# 実行権限を付与
chmod +x install-linux.sh

# インストール実行
sudo ./install-linux.sh
```

サービス管理:
```bash
# サービス開始
sudo systemctl start batch-agent

# サービス停止
sudo systemctl stop batch-agent

# サービス状態確認
sudo systemctl status batch-agent

# ログ確認
sudo journalctl -u batch-agent -f
```

#### macOS (launchd)

```bash
# scripts ディレクトリに移動
cd scripts

# 実行権限を付与
chmod +x install-macos.sh

# インストール実行
sudo ./install-macos.sh
```

サービス管理:
```bash
# サービス開始
sudo launchctl start com.batchagent

# サービス停止
sudo launchctl stop com.batchagent

# サービス状態確認
sudo launchctl list | grep com.batchagent
```

## 開発・テスト実行

サービス化せずに直接実行する場合:

```bash
# 通常実行
npm start

# 開発モード（自動再起動）
npm run dev
```

## API エンドポイント

### ヘルスチェック
```
GET /health
```

レスポンス例:
```json
{
  "status": "ok",
  "agentId": "win32-DESKTOP-ABC123-1703123456789",
  "uptime": 3600,
  "memory": {
    "rss": 45,
    "heapUsed": 32,
    "heapTotal": 64
  },
  "runningJobs": 2,
  "platform": "win32",
  "hostname": "DESKTOP-ABC123"
}
```

### バッチ実行
```
POST /execute
Content-Type: application/json

{
  "jobId": "job_001",
  "command": "echo Hello World",
  "workingDir": "/path/to/workdir",
  "timeout": 300000
}
```

### ジョブ停止
```
POST /kill/:jobId
```

### 実行中ジョブ一覧
```
GET /jobs
```

## 設定項目

### agent セクション
- `name`: エージェント名
- `port`: リスニングポート（デフォルト: 8080）
- `host`: バインドアドレス（デフォルト: 0.0.0.0）
- `maxConcurrentJobs`: 最大同時実行ジョブ数（デフォルト: 5）

### memory セクション
- `gcInterval`: ガベージコレクション実行間隔（ミリ秒）
- `maxMemoryUsage`: 最大メモリ使用量（MB）

### logging セクション
- `enabled`: ログ出力の有効/無効
- `logDirectory`: ログファイル出力ディレクトリ
- `maxLogFiles`: 保持するログファイル数
- `maxLogSize`: 1ファイルあたりの最大サイズ

## トラブルシューティング

### メモリ使用量が多い場合
1. `config.json`の`maxConcurrentJobs`を減らす
2. `gcInterval`を短くしてガベージコレクションを頻繁に実行
3. 長時間実行されるジョブのタイムアウト設定を見直す

### サービスが起動しない場合
1. Node.jsのバージョンを確認（14.0.0以上）
2. ポート番号の競合を確認
3. ログファイルでエラー内容を確認

### パフォーマンスチューニング
- Node.jsオプション: `--max-old-space-size=128`でヒープサイズを制限
- OS設定: ファイルディスクリプタ制限を適切に設定
- ネットワーク: Keep-Aliveを無効化してメモリを節約

## ライセンス

MIT License