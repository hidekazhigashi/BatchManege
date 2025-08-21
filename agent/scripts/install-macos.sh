#!/bin/bash

# macOS (launchd) インストールスクリプト

set -e

SERVICE_NAME="com.batchagent"
PLIST_FILE="/Library/LaunchDaemons/${SERVICE_NAME}.plist"
INSTALL_DIR="/usr/local/lib/batch-agent"

echo "バッチエージェント（macOS版）をインストールしています..."

# 管理者権限チェック
if [ "$EUID" -ne 0 ]; then
    echo "このスクリプトは管理者権限で実行してください (sudo)"
    exit 1
fi

# インストールディレクトリ作成
echo "インストールディレクトリを作成しています..."
mkdir -p "$INSTALL_DIR"
mkdir -p "$INSTALL_DIR/logs"

# ファイルをコピー
echo "ファイルをコピーしています..."
cp -r ../* "$INSTALL_DIR/"

# 権限設定
chown -R root:wheel "$INSTALL_DIR"
chmod +x "$INSTALL_DIR/agent.js"

# plistファイルをコピー
echo "launchdサービスを設定しています..."
cp "${SERVICE_NAME}.plist" "$PLIST_FILE"
chown root:wheel "$PLIST_FILE"
chmod 644 "$PLIST_FILE"

# 依存関係インストール
echo "Node.js依存関係をインストールしています..."
cd "$INSTALL_DIR"
npm install --production

# サービス読み込み
echo "サービスを読み込んでいます..."
launchctl load "$PLIST_FILE"

echo "インストールが完了しました！"
echo ""
echo "使用方法:"
echo "  サービス開始: sudo launchctl start $SERVICE_NAME"
echo "  サービス停止: sudo launchctl stop $SERVICE_NAME"
echo "  サービス状態: sudo launchctl list | grep $SERVICE_NAME"
echo "  ログ確認:     tail -f $INSTALL_DIR/logs/stdout.log"
echo ""
echo "サービスは自動的に開始されます"
echo "状態を確認しています..."
sleep 2
launchctl list | grep "$SERVICE_NAME" || echo "サービスが見つかりません"