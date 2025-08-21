const Service = require('node-windows').Service;
const path = require('path');

// Windowsサービスとしてインストール
const svc = new Service({
  name: 'BatchAgent',
  description: 'バッチ実行エージェント - リモートでバッチジョブを実行するサービス',
  script: path.join(__dirname, '..', 'agent.js'),
  nodeOptions: [
    '--max-old-space-size=128',
    '--expose-gc'
  ],
  env: [
    {
      name: 'NODE_ENV',
      value: 'production'
    }
  ]
});

svc.on('install', () => {
  console.log('BatchAgentサービスがインストールされました');
  console.log('サービスを開始しています...');
  svc.start();
});

svc.on('start', () => {
  console.log('BatchAgentサービスが正常に開始されました');
  console.log('サービス管理: services.msc で確認できます');
});

svc.on('error', (err) => {
  console.error('サービスエラー:', err);
});

console.log('BatchAgentサービスをインストールしています...');
svc.install();