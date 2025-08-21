#!/bin/bash

# Linux (systemd) インストールスクリプト

set -e

SERVICE_NAME="batch-agent"
SERVICE_FILE="/etc/systemd/system/${SERVICE_NAME}.service"
INSTALL_DIR="/opt/batch-agent"
USER_NAME="batchagent"

echo "バッチエージェント（Linux版）をインストールしています..."

# 管理者権限チェック
if [ "$EUID" -ne 0 ]; then
    echo "このスクリプトは管理者権限で実行してください"
    exit 1
fi

# ユーザー作成
if ! id "$USER_NAME" &>/dev/null; then
    echo "ユーザー '$USER_NAME' を作成しています..."
    useradd --system --no-create-home --shell /bin/false "$USER_NAME"
fi

# インストールディレクトリ作成
echo "インストールディレクトリを作成しています..."
mkdir -p "$INSTALL_DIR"
mkdir -p "$INSTALL_DIR/logs"

# ファイルをコピー
echo "ファイルをコピーしています..."
cp -r ../* "$INSTALL_DIR/"

# 権限設定
chown -R "$USER_NAME:$USER_NAME" "$INSTALL_DIR"
chmod +x "$INSTALL_DIR/agent.js"

# サービスファイルをコピー
echo "systemdサービスを設定しています..."
cp "${SERVICE_NAME}.service" "$SERVICE_FILE"

# systemdリロード
systemctl daemon-reload

# サービス有効化
systemctl enable "$SERVICE_NAME"

# 依存関係インストール
echo "Node.js依存関係をインストールしています..."
cd "$INSTALL_DIR"
npm install --production

echo "インストールが完了しました！"
echo ""
echo "使用方法:"
echo "  サービス開始: sudo systemctl start $SERVICE_NAME"
echo "  サービス停止: sudo systemctl stop $SERVICE_NAME"
echo "  サービス状態: sudo systemctl status $SERVICE_NAME"
echo "  ログ確認:     sudo journalctl -u $SERVICE_NAME -f"
echo ""
echo "サービスを開始しますか? (y/N)"
read -r response
if [[ "$response" =~ ^[Yy]$ ]]; then
    systemctl start "$SERVICE_NAME"
    echo "サービスが開始されました"
    systemctl status "$SERVICE_NAME"
fi