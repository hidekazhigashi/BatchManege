const Service = require('node-windows').Service;
const path = require('path');

// Windowsサービスをアンインストール
const svc = new Service({
  name: 'BatchAgent',
  script: path.join(__dirname, '..', 'agent.js')
});

svc.on('uninstall', () => {
  console.log('BatchAgentサービスが正常にアンインストールされました');
});

svc.on('error', (err) => {
  console.error('アンインストールエラー:', err);
});

console.log('BatchAgentサービスをアンインストールしています...');
svc.uninstall();