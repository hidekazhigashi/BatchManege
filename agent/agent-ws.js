const WebSocket = require('ws');
const { spawn, exec } = require('child_process');
const fs = require('fs');
const path = require('path');
const os = require('os');

class BatchAgentWebSocket {
  constructor() {
    this.config = this.loadConfig();
    this.wss = null;
    this.serverConnection = null;
    this.runningJobs = new Map();
    this.agentId = this.generateAgentId();
    this.isShuttingDown = false;
    this.heartbeatInterval = null;
    this.reconnectInterval = null;
    this.reconnectAttempts = 0;
    this.maxReconnectAttempts = 600;
    
    this.setupGracefulShutdown();
    this.startMemoryOptimization();
  }

  loadConfig() {
    try {
      const configPath = path.join(__dirname, 'config.json');
      return JSON.parse(fs.readFileSync(configPath, 'utf8'));
    } catch (error) {
      console.error('設定ファイルの読み込みに失敗しました:', error.message);
      process.exit(1);
    }
  }

  generateAgentId() {
    const hostname = os.hostname();
    const platform = os.platform();
    const timestamp = Date.now();
    return `${platform}-${hostname}-${timestamp}`;
  }

  startWebSocketServer() {
    const { port } = this.config.agent;
    
    try {
      this.wss = new WebSocket.Server({ 
        port, 
        perMessageDeflate: false  // メモリ使用量を抑制
      });
    } catch (error) {
      if (error.code === 'EADDRINUSE') {
        this.log(`ポート ${port} は既に使用中です。別のエージェントが稼働している可能性があります。`, 'error');
        this.log('同一PC上では1つのエージェントのみ稼働できます。', 'error');
        process.exit(1);
      }
      throw error;
    }

    this.wss.on('error', (error) => {
      if (error.code === 'EADDRINUSE') {
        this.log(`ポート ${port} は既に使用中です。別のエージェントが稼働している可能性があります。`, 'error');
        this.log('同一PC上では1つのエージェントのみ稼働できます。', 'error');
        process.exit(1);
      }
      this.log(`WebSocketサーバーエラー: ${error.message}`, 'error');
    });

    this.wss.on('connection', (ws, req) => {
      const clientIP = req.socket.remoteAddress;
      this.log(`WebSocket接続: ${clientIP}`);

      ws.on('message', async (data) => {
        try {
          const message = JSON.parse(data.toString());
          await this.handleMessage(ws, message);
        } catch (error) {
          this.log(`メッセージ処理エラー: ${error.message}`, 'error');
          this.sendMessage(ws, {
            type: 'error',
            error: 'メッセージの処理に失敗しました'
          });
        }
      });

      ws.on('close', () => {
        this.log(`WebSocket切断: ${clientIP}`);
      });

      ws.on('error', (error) => {
        this.log(`WebSocketエラー: ${error.message}`, 'error');
      });

      // 接続確認メッセージを送信
      this.sendMessage(ws, {
        type: 'connected',
        agentId: this.agentId,
        status: this.getAgentStatus()
      });
    });

    this.log(`WebSocketサーバーがポート ${port} で起動しました`);
  }

  async handleMessage(ws, message) {
    const { type, ...payload } = message;

    switch (type) {
      case 'ping':
        this.sendMessage(ws, { type: 'pong', agentId: this.agentId });
        break;

      case 'status':
        this.sendMessage(ws, {
          type: 'status_response',
          ...this.getAgentStatus()
        });
        break;

      case 'execute':
        await this.handleExecuteJob(ws, payload);
        break;

      case 'kill':
        await this.handleKillJob(ws, payload);
        break;

      case 'list_jobs':
        this.handleListJobs(ws);
        break;

      case 'check_file':
        this.handleCheckFile(ws, payload);
        break;

      default:
        this.log(`未知のメッセージタイプ: ${type}`, 'warn');
        this.sendMessage(ws, {
          type: 'error',
          error: `未知のメッセージタイプ: ${type}`
        });
    }
  }

  async handleExecuteJob(ws, { jobId, command, workingDir, timeout }) {
    try {
      if (!jobId || !command) {
        this.sendMessage(ws, {
          type: 'execute_error',
          jobId,
          error: '必須パラメータが不足しています'
        });
        return;
      }

      if (this.runningJobs.has(jobId)) {
        this.sendMessage(ws, {
          type: 'execute_error',
          jobId,
          error: 'ジョブは既に実行中です'
        });
        return;
      }

      if (this.runningJobs.size >= this.config.agent.maxConcurrentJobs) {
        this.sendMessage(ws, {
          type: 'execute_error',
          jobId,
          error: '同時実行ジョブ数の上限に達しています'
        });
        return;
      }

      const job = await this.executeJob(ws, jobId, command, workingDir, timeout);
      
      this.sendMessage(ws, {
        type: 'execute_started',
        agentId: this.agentId,
        jobId,
        pid: job.pid,
        startTime: job.startTime
      });

    } catch (error) {
      this.log(`ジョブ実行エラー: ${error.message}`, 'error');
      this.sendMessage(ws, {
        type: 'execute_error',
        agentId: this.agentId,
        jobId,
        error: 'ジョブの実行に失敗しました'
      });
    }
  }

  async handleKillJob(ws, { jobId }) {
    const job = this.runningJobs.get(jobId);
    
    if (!job) {
      this.sendMessage(ws, {
        type: 'kill_error',
        jobId,
        error: 'ジョブが見つかりません'
      });
      return;
    }

    try {
      if (process.platform === 'win32') {
        exec(`taskkill /PID ${job.pid} /T /F`);
      } else {
        job.process.kill('SIGTERM');
      }
      
      this.runningJobs.delete(jobId);
      
      this.sendMessage(ws, {
        type: 'kill_success',
        jobId
      });
      
    } catch (error) {
      this.sendMessage(ws, {
        type: 'kill_error',
        jobId,
        error: 'ジョブの停止に失敗しました'
      });
    }
  }

  handleListJobs(ws) {
    const jobs = Array.from(this.runningJobs.entries()).map(([jobId, job]) => ({
      jobId,
      pid: job.pid,
      startTime: job.startTime,
      command: job.command
    }));
    
    this.sendMessage(ws, {
      type: 'jobs_list',
      jobs
    });
  }

  handleCheckFile(ws, { filePath, requestId }) {
    try {
      if (!filePath) {
        this.sendMessage(ws, {
          type: 'file_check_result',
          agentId: this.agentId,
          requestId,
          exists: false,
          error: 'ファイルパスが指定されていません'
        });
        return;
      }

      // Unix系OSで実行コマンドの場合、先頭の./を適切に処理
      let actualFilePath = filePath;
      console.log(`[DEBUG] ファイル存在確認: 元のパス="${filePath}"`);
      
      if ((process.platform === 'darwin' || process.platform === 'linux') && filePath.startsWith('./')) {
        const withoutDot = filePath.substring(2);
        if (withoutDot.startsWith('/')) {
          // ./Users/... のような場合は絶対パスに./が付いている
          // 絶対パスとして扱う
          actualFilePath = withoutDot;
          console.log(`[DEBUG] 絶対パスから./削除: "${actualFilePath}"`);
        } else {
          // ./test.sh のような相対パスの場合
          actualFilePath = withoutDot;
          console.log(`[DEBUG] 相対パスから./削除: "${actualFilePath}"`);
        }
      }

      console.log(`[DEBUG] 処理後のパス: "${actualFilePath}"`);

      // セキュリティチェック: 危険なパスを拒否
      // 絶対パスの場合はpath.resolve()を使わず、そのまま使用
      let normalizedPath;
      if (path.isAbsolute(actualFilePath)) {
        normalizedPath = actualFilePath;
        console.log(`[DEBUG] 絶対パスをそのまま使用: "${normalizedPath}"`);
      } else {
        normalizedPath = path.resolve(actualFilePath);
        console.log(`[DEBUG] 相対パスを正規化: "${normalizedPath}"`);
      }
      const isDangerous = normalizedPath.includes('..') || 
          // Windows
          normalizedPath.startsWith('C:\\Windows') ||
          normalizedPath.startsWith('C:\\Program Files') ||
          // macOS/Linux
          normalizedPath.startsWith('/System') ||
          normalizedPath.startsWith('/usr/bin') ||
          normalizedPath.startsWith('/usr/sbin') ||
          normalizedPath.startsWith('/bin') ||
          normalizedPath.startsWith('/sbin');
      
      if (isDangerous) {
        this.sendMessage(ws, {
          type: 'file_check_result',
          agentId: this.agentId,
          requestId,
          exists: false,
          error: 'アクセスが許可されていないパスです'
        });
        return;
      }

      const exists = fs.existsSync(normalizedPath);
      console.log(`[DEBUG] ファイル存在確認結果: ${exists}`);
      let fileInfo = null;

      if (exists) {
        try {
          const stats = fs.statSync(normalizedPath);
          fileInfo = {
            size: stats.size,
            isFile: stats.isFile(),
            isDirectory: stats.isDirectory(),
            modified: stats.mtime.toISOString(),
            executable: stats.mode & 0o111 ? true : false
          };
        } catch (error) {
          this.log(`ファイル情報取得エラー: ${error.message}`, 'warn');
        }
      }

      this.sendMessage(ws, {
        type: 'file_check_result',
        agentId: this.agentId,
        requestId,
        exists,
        filePath: normalizedPath,
        fileInfo
      });

      this.log(`ファイル存在確認: ${normalizedPath} -> ${exists ? '存在' : '存在しない'}`);
    } catch (error) {
      this.log(`ファイル確認エラー: ${error.message}`, 'error');
      this.sendMessage(ws, {
        type: 'file_check_result',
        agentId: this.agentId,
        requestId,
        exists: false,
        error: `ファイル確認エラー: ${error.message}`
      });
    }
  }

  async executeJob(ws, jobId, command, workingDir = process.cwd(), timeout = 3600000) {
    return new Promise((resolve, reject) => {
      const options = {
        cwd: workingDir,
        shell: true,
        stdio: ['ignore', 'pipe', 'pipe']
      };

      let child;
      
      if (process.platform === 'win32') {
        // Windows環境では文字化け対策のためcmd.exeに適切なエンコーディングを設定
        options.env = { 
          ...process.env, 
          'CHCP': '65001' // UTF-8コードページ
        };
        child = spawn('cmd', ['/c', `chcp 65001 > nul 2>&1 && ${command}`], options);
      } else {
        child = spawn('sh', ['-c', command], options);
      }

      const job = {
        pid: child.pid,
        startTime: new Date().toISOString(),
        command: command,
        process: child,
        ws: ws  // WebSocket接続を保持
      };

      this.runningJobs.set(jobId, job);

      // リアルタイムでstdoutを送信
      child.stdout.on('data', (data) => {
        let output;
        if (process.platform === 'win32') {
          try {
            // Windows環境では複数のエンコーディングを試す
            output = data.toString('utf8');
            // 文字化けが検出された場合はShift_JISとして再処理
            if (output.includes('�') || output.includes('\ufffd')) {
              // Node.jsの標準機能でCP932（Shift_JIS）をUTF-8に変換
              const { TextDecoder } = require('util');
              try {
                const decoder = new TextDecoder('shift_jis');
                output = decoder.decode(data);
              } catch (e) {
                // デコードに失敗した場合はバイナリとして扱う
                output = data.toString('binary').replace(/[\x00-\x1F\x7F-\xFF]/g, '?');
              }
            }
          } catch (e) {
            output = data.toString('utf8');
          }
        } else {
          output = data.toString();
        }
        this.sendMessage(ws, {
          type: 'job_output',
          agentId: this.agentId,
          jobId,
          stream: 'stdout',
          data: output
        });
      });

      // リアルタイムでstderrを送信
      child.stderr.on('data', (data) => {
        let output;
        if (process.platform === 'win32') {
          try {
            // Windows環境では複数のエンコーディングを試す
            output = data.toString('utf8');
            // 文字化けが検出された場合はShift_JISとして再処理
            if (output.includes('�') || output.includes('\ufffd')) {
              // Node.jsの標準機能でCP932（Shift_JIS）をUTF-8に変換
              const { TextDecoder } = require('util');
              try {
                const decoder = new TextDecoder('shift_jis');
                output = decoder.decode(data);
              } catch (e) {
                // デコードに失敗した場合はバイナリとして扱う
                output = data.toString('binary').replace(/[\x00-\x1F\x7F-\xFF]/g, '?');
              }
            }
          } catch (e) {
            output = data.toString('utf8');
          }
        } else {
          output = data.toString();
        }
        this.sendMessage(ws, {
          type: 'job_output',
          agentId: this.agentId,
          jobId,
          stream: 'stderr',
          data: output
        });
      });

      // タイムアウト設定
      const timeoutId = setTimeout(() => {
        if (this.runningJobs.has(jobId)) {
          child.kill('SIGTERM');
          this.log(`ジョブ ${jobId} がタイムアウトしました`, 'warn');
          
          this.sendMessage(ws, {
            type: 'job_timeout',
            agentId: this.agentId,
            jobId
          });
        }
      }, timeout);

      child.on('close', (code, signal) => {
        clearTimeout(timeoutId);
        this.runningJobs.delete(jobId);
        
        this.log(`ジョブ ${jobId} が終了しました (code: ${code}, signal: ${signal})`);
        
        this.sendMessage(ws, {
          type: 'job_completed',
          agentId: this.agentId,
          jobId,
          exitCode: code,
          signal: signal,
          endTime: new Date().toISOString()
        });
      });

      child.on('error', (error) => {
        clearTimeout(timeoutId);
        this.runningJobs.delete(jobId);
        this.log(`ジョブ ${jobId} でエラーが発生しました: ${error.message}`, 'error');
        
        this.sendMessage(ws, {
          type: 'job_error',
          agentId: this.agentId,
          jobId,
          error: error.message
        });
        
        reject(error);
      });

      resolve(job);
    });
  }

  connectToServer() {
    if (this.isShuttingDown) return;

    const serverUrl = this.config.server.wsUrl || 'ws://localhost:3003/ws/agent';
    this.log(`サーバーに接続中: ${serverUrl}`);

    try {
      this.serverConnection = new WebSocket(serverUrl);

      this.serverConnection.on('open', () => {
        this.log('サーバーに接続しました');
        this.reconnectAttempts = 0;
        
        // エージェント登録
        this.sendMessageToServer({
          type: 'register',
          agentId: this.agentId,
          ...this.getAgentStatus()
        });

        // ハートビート開始
        this.startHeartbeat();
      });

      this.serverConnection.on('message', (data) => {
        try {
          const message = JSON.parse(data.toString());
          this.handleServerMessage(message);
        } catch (error) {
          this.log(`サーバーメッセージ処理エラー: ${error.message}`, 'error');
        }
      });

      this.serverConnection.on('close', () => {
        this.log('サーバー接続が切断されました');
        this.stopHeartbeat();
        this.scheduleReconnect();
      });

      this.serverConnection.on('error', (error) => {
        this.log(`サーバー接続エラー: ${error.message}`, 'error');
      });

    } catch (error) {
      this.log(`サーバー接続失敗: ${error.message}`, 'error');
      this.scheduleReconnect();
    }
  }

  handleServerMessage(message) {
    const { type, ...payload } = message;

    switch (type) {
      case 'ping':
        this.sendMessageToServer({ type: 'pong', agentId: this.agentId });
        break;

      case 'execute':
        // サーバーからのリモート実行要求を処理
        this.handleExecuteJob(this.serverConnection, payload);
        break;

      case 'check_file':
        // サーバーからのファイル存在確認要求を処理
        this.handleCheckFile(this.serverConnection, payload);
        break;

      default:
        this.log(`サーバーからの未知のメッセージ: ${type}`, 'warn');
    }
  }

  sendMessage(ws, message) {
    if (ws && ws.readyState === WebSocket.OPEN) {
      try {
        ws.send(JSON.stringify(message));
      } catch (error) {
        this.log(`メッセージ送信エラー: ${error.message}`, 'error');
      }
    }
  }

  sendMessageToServer(message) {
    this.sendMessage(this.serverConnection, message);
  }

  startHeartbeat() {
    this.heartbeatInterval = setInterval(() => {
      if (this.serverConnection && this.serverConnection.readyState === WebSocket.OPEN) {
        this.sendMessageToServer({
          type: 'heartbeat',
          agentId: this.agentId,
          timestamp: new Date().toISOString(),
          ...this.getAgentStatus()
        });
      }
    }, this.config.agent.heartbeatInterval || 30000);
  }

  stopHeartbeat() {
    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
      this.heartbeatInterval = null;
    }
  }

  scheduleReconnect() {
    if (this.isShuttingDown) return;
    
    if (this.reconnectAttempts >= this.maxReconnectAttempts) {
      this.log('最大再接続試行回数に達しました', 'error');
      return;
    }

    const delay = this.calculateReconnectDelay(this.reconnectAttempts);
    this.reconnectAttempts++;

    const delayText = this.formatDelay(delay);
    this.log(`${delayText}後に再接続を試行します (${this.reconnectAttempts}/${this.maxReconnectAttempts})`);

    this.reconnectInterval = setTimeout(() => {
      this.connectToServer();
    }, delay);
  }

  calculateReconnectDelay(attempt) {
    // 再接続間隔の定義：
    // 1回目～5回目: 指数バックオフ (1s, 2s, 4s, 8s, 16s)
    // 6回目: 30秒
    // 7回目: 60秒  
    // 8回目以降: 30分間隔
    // 最終的に: 60分間隔
    
    if (attempt <= 5) {
      // 指数バックオフ: 1秒, 2秒, 4秒, 8秒, 16秒
      return 1000 * Math.pow(2, attempt - 1);
    } else if (attempt === 6) {
      // 30秒
      return 30000;
    } else if (attempt === 7) {
      // 60秒
      return 60000;
    } else if (attempt <= 20) {
      // 30分間隔 (8回目～20回目)
      return 30 * 60 * 1000; // 1800000ms
    } else {
      // 60分間隔 (21回目以降)
      return 60 * 60 * 1000; // 3600000ms
    }
  }

  formatDelay(milliseconds) {
    if (milliseconds < 60000) {
      return `${Math.round(milliseconds / 1000)}秒`;
    } else if (milliseconds < 3600000) {
      return `${Math.round(milliseconds / 60000)}分`;
    } else {
      return `${Math.round(milliseconds / 3600000)}時間`;
    }
  }

  getAgentStatus() {
    const memUsage = process.memoryUsage();
    return {
      agentId: this.agentId,
      name: this.config.agent.name || 'BatchAgent',
      displayName: this.config.agent.displayName || this.config.agent.name || 'BatchAgent',
      description: this.config.agent.description || '',
      uptime: process.uptime(),
      memory: {
        rss: Math.round(memUsage.rss / 1024 / 1024),
        heapUsed: Math.round(memUsage.heapUsed / 1024 / 1024),
        heapTotal: Math.round(memUsage.heapTotal / 1024 / 1024)
      },
      runningJobs: this.runningJobs.size,
      platform: os.platform(),
      hostname: os.hostname(),
      timestamp: new Date().toISOString()
    };
  }

  setupGracefulShutdown() {
    const shutdown = async () => {
      if (this.isShuttingDown) return;
      this.isShuttingDown = true;
      
      this.log('エージェントをシャットダウンしています...');
      
      // ハートビート停止
      this.stopHeartbeat();
      
      // 再接続タイマー停止
      if (this.reconnectInterval) {
        clearTimeout(this.reconnectInterval);
      }

      // サーバー接続切断
      if (this.serverConnection) {
        this.serverConnection.close();
      }

      // WebSocketサーバー停止
      if (this.wss) {
        this.wss.close();
      }
      
      // 実行中のジョブを終了
      for (const [jobId, job] of this.runningJobs) {
        try {
          this.log(`ジョブ ${jobId} を停止しています...`);
          job.process.kill('SIGTERM');
        } catch (error) {
          this.log(`ジョブ ${jobId} の停止に失敗しました: ${error.message}`, 'error');
        }
      }

      // ジョブが終了するまで少し待機
      await new Promise(resolve => setTimeout(resolve, 2000));
      
      this.log('エージェントが正常にシャットダウンしました');
      process.exit(0);
    };

    process.on('SIGINT', shutdown);
    process.on('SIGTERM', shutdown);
    process.on('SIGHUP', shutdown);
  }

  startMemoryOptimization() {
    setInterval(() => {
      if (global.gc) {
        global.gc();
      }
      
      const memUsage = process.memoryUsage();
      const heapUsedMB = Math.round(memUsage.heapUsed / 1024 / 1024);
      
      // メモリ使用量が設定値を超えた場合の警告
      const maxMemoryMB = parseInt(this.config.memory.maxMemoryUsage) || 128;
      if (heapUsedMB > maxMemoryMB) {
        this.log(`メモリ使用量が上限(${maxMemoryMB}MB)を超えています: ${heapUsedMB}MB`, 'warn');
      }
    }, this.config.memory.gcInterval || 300000);
  }

  log(message, level = 'info') {
    const timestamp = new Date().toISOString();
    const logMessage = `[${timestamp}] [${level.toUpperCase()}] [${this.agentId}] ${message}`;
    
    console.log(logMessage);
    
    // ファイルログ（簡易実装）
    if (this.config.logging.enabled) {
      const logDir = path.join(__dirname, this.config.logging.logDirectory);
      if (!fs.existsSync(logDir)) {
        fs.mkdirSync(logDir, { recursive: true });
      }
      
      const logFile = path.join(logDir, `agent-${new Date().toISOString().split('T')[0]}.log`);
      fs.appendFileSync(logFile, logMessage + '\n');
    }
  }

  start() {
    this.log(`バッチエージェント（WebSocket版）が起動しました`);
    this.log(`  - Agent ID: ${this.agentId}`);
    this.log(`  - Platform: ${os.platform()}`);
    this.log(`  - Max Jobs: ${this.config.agent.maxConcurrentJobs}`);
    this.log(`  - PID: ${process.pid}`);

    // WebSocketサーバー開始
    this.startWebSocketServer();

    // サーバーに接続
    if (this.config.server.wsUrl) {
      setTimeout(() => {
        this.connectToServer();
      }, 1000);
    }
  }
}

// エージェント起動
if (require.main === module) {
  const agent = new BatchAgentWebSocket();
  agent.start();
}

module.exports = BatchAgentWebSocket;