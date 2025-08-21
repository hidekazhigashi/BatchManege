const express = require('express');
const { exec } = require('child_process');
const cron = require('node-cron');
const path = require('path');
const fs = require('fs');
const WebSocket = require('ws');
const http = require('http');

const app = express();
const PORT = 3005;

// ログディレクトリの設定
const BATCH_LOGS_DIR = path.join(__dirname, 'batch_logs');
const MAX_LOG_FILE_SIZE = 10 * 1024 * 1024; // 10MB
const MAX_LOG_FILES = 10;

// ログディレクトリの作成
if (!fs.existsSync(BATCH_LOGS_DIR)) {
  fs.mkdirSync(BATCH_LOGS_DIR, { recursive: true });
}

// ログファイル管理関数
function getBatchLogFilePath(batchId, executionId) {
  const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
  const batchLogDir = path.join(BATCH_LOGS_DIR, batchId);
  
  // バッチ専用ディレクトリを作成
  if (!fs.existsSync(batchLogDir)) {
    fs.mkdirSync(batchLogDir, { recursive: true });
  }
  
  return path.join(batchLogDir, `batch_${batchId}_${executionId}_${timestamp}.log`);
}

function getStdoutLogFilePath(batchId, executionId) {
  const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
  const batchLogDir = path.join(BATCH_LOGS_DIR, batchId);
  
  // バッチ専用ディレクトリを作成
  if (!fs.existsSync(batchLogDir)) {
    fs.mkdirSync(batchLogDir, { recursive: true });
  }
  
  return path.join(batchLogDir, `stdout_${batchId}_${executionId}_${timestamp}.log`);
}

function writeBatchLog(logFilePath, content) {
  try {
    fs.appendFileSync(logFilePath, content + '\n', 'utf8');
  } catch (error) {
    console.error('バッチログ書き込みエラー:', error);
  }
}

function writeStdoutLog(logFilePath, content) {
  try {
    fs.appendFileSync(logFilePath, content, 'utf8');
  } catch (error) {
    console.error('標準出力ログ書き込みエラー:', error);
  }
}

function cleanupEmptyLogFile(logFilePath) {
  try {
    if (fs.existsSync(logFilePath)) {
      const stats = fs.statSync(logFilePath);
      // ファイルが空または非常に小さい場合は削除
      if (stats.size === 0) {
        fs.unlinkSync(logFilePath);
        console.log(`空のログファイルを削除: ${path.basename(logFilePath)}`);
        return true;
      } else if (stats.size < 100) {
        // 小さなファイルの内容をチェック（100バイト未満のみ）
        const content = fs.readFileSync(logFilePath, 'utf8').trim();
        // ヘッダーとフッターのみで実際の出力がない場合のみ削除
        const meaningfulContent = content.replace(/=== .* ===\n?/g, '') // ヘッダー・フッター行を除去
                                         .replace(/\s/g, ''); // 空白文字を除去
        if (!meaningfulContent || meaningfulContent.length === 0) {
          fs.unlinkSync(logFilePath);
          console.log(`実質的に空のログファイルを削除: ${path.basename(logFilePath)}`);
          return true;
        }
      }
    }
    return false;
  } catch (error) {
    console.error('ログファイルクリーンアップエラー:', error);
    return false;
  }
}

function rotateBatchLogs(batchId) {
  try {
    const batchLogDir = path.join(BATCH_LOGS_DIR, batchId);
    
    // バッチディレクトリが存在しない場合は何もしない
    if (!fs.existsSync(batchLogDir)) {
      return;
    }
    
    // バッチログファイルと標準出力ファイルの両方を取得
    const allLogFiles = fs.readdirSync(batchLogDir)
      .filter(file => 
        file.startsWith(`batch_${batchId}_`) || 
        file.startsWith(`stdout_${batchId}_`)
      )
      .map(file => ({
        name: file,
        path: path.join(batchLogDir, file),
        stat: fs.statSync(path.join(batchLogDir, file))
      }))
      .sort((a, b) => b.stat.mtime - a.stat.mtime);

    // バッチログと標準出力ログをそれぞれ個別に管理
    const batchLogFiles = allLogFiles.filter(file => file.name.startsWith(`batch_${batchId}_`));
    const stdoutLogFiles = allLogFiles.filter(file => file.name.startsWith(`stdout_${batchId}_`));

    // 古いバッチログファイルを削除（MAX_LOG_FILES個を超える場合）
    if (batchLogFiles.length > MAX_LOG_FILES) {
      batchLogFiles.slice(MAX_LOG_FILES).forEach(file => {
        try {
          fs.unlinkSync(file.path);
          console.log(`古いバッチログファイルを削除: ${file.name}`);
        } catch (error) {
          console.error(`バッチログファイル削除エラー: ${file.name}`, error);
        }
      });
    }

    // 古い標準出力ファイルを削除（MAX_LOG_FILES個を超える場合）
    if (stdoutLogFiles.length > MAX_LOG_FILES) {
      stdoutLogFiles.slice(MAX_LOG_FILES).forEach(file => {
        try {
          fs.unlinkSync(file.path);
          console.log(`古い標準出力ファイルを削除: ${file.name}`);
        } catch (error) {
          console.error(`標準出力ファイル削除エラー: ${file.name}`, error);
        }
      });
    }
  } catch (error) {
    console.error('ログローテーションエラー:', error);
  }
}

// HTTPサーバーを作成
const server = http.createServer(app);

app.use(express.json());
app.use(express.static('public'));

// WebSocketサーバーを作成
const wss = new WebSocket.Server({ 
  server,
  path: '/ws/agent'
});

// 接続されたエージェントを管理
const connectedAgents = new Map();

// WebSocket接続処理
wss.on('connection', (ws, req) => {
  const clientIP = req.socket.remoteAddress;
  console.log(`エージェント接続: ${clientIP}`);

  ws.on('message', (data) => {
    try {
      const message = JSON.parse(data.toString());
      handleAgentMessage(ws, message);
    } catch (error) {
      console.error('エージェントメッセージ処理エラー:', error);
    }
  });

  ws.on('close', () => {
    // 切断されたエージェントを削除
    for (const [agentId, agent] of connectedAgents) {
      if (agent.ws === ws) {
        console.log(`エージェント切断: ${agentId}`);
        
        // 切断されたエージェントで実行中のバッチをエラー状態にする
        handleAgentDisconnection(agentId, agent);
        
        connectedAgents.delete(agentId);
        break;
      }
    }
  });

  ws.on('error', (error) => {
    console.error('WebSocketエラー:', error);
  });
});

// エージェントからのメッセージを処理
function handleAgentMessage(ws, message) {
  const { type, agentId, ...payload } = message;

  switch (type) {
    case 'register':
      registerAgent(ws, agentId, payload);
      break;

    case 'heartbeat':
      updateAgentHeartbeat(agentId, payload);
      break;

    case 'pong':
      // ポンレスポンス（特に処理なし）
      break;

    case 'file_check_result':
      // ファイル存在確認の結果を処理
      handleFileCheckResult(agentId, payload);
      break;

    case 'execute_started':
    case 'execute_error':
    case 'job_output':
    case 'job_completed':
    case 'job_error':
    case 'job_timeout':
      // バッチジョブの状態を更新
      handleBatchJobEvent(type, agentId, payload);
      
      // ジョブ関連イベントをフロントエンドに転送
      broadcastToClients({
        type: 'agent_event',
        agentId,
        event: type,
        ...payload
      });
      break;

    default:
      console.log(`未知のメッセージタイプ: ${type} from ${agentId}`);
  }
}

// ファイル存在確認結果ハンドラー
function handleFileCheckResult(agentId, payload) {
  const { requestId, exists, error, filePath } = payload;
  
  // APIリクエスト用のハンドラーを先にチェック
  if (handleFileCheckResultForAPI) {
    handleFileCheckResultForAPI(requestId, { exists, error, filePath });
  }
  
  // requestIdからバッチを見つける
  const batch = batchJobs.find(b => b._fileCheckRequestId === requestId);
  if (!batch) {
    console.log(`ファイル確認対象のバッチが見つかりません: requestId=${requestId}`);
    return;
  }
  
  // タイムアウトをクリア
  if (batch._fileCheckTimeout) {
    clearTimeout(batch._fileCheckTimeout);
    batch._fileCheckTimeout = null;
  }
  
  // 一時的な確認用データを削除
  delete batch._fileCheckRequestId;
  delete batch._fileCheckTimeout;
  delete batch._fileCheckFilePath;
  
  if (error) {
    // ファイル確認でエラーが発生
    batch.status = 'error';
    const errorMsg = `ファイル存在確認エラー: ${error}`;
    addLog(batch, errorMsg);
    writeBatchLog(batch.currentLogFile, `\n[FILE_CHECK_ERROR] ${errorMsg}`);
    writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
    return;
  }
  
  if (!exists) {
    // ファイルが存在しない
    batch.status = 'error';
    const errorMsg = `エラー: 指定されたファイルが存在しません: ${filePath}`;
    addLog(batch, errorMsg);
    writeBatchLog(batch.currentLogFile, `\n[FILE_NOT_FOUND] ${errorMsg}`);
    writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
    return;
  }
  
  // ファイルが存在する場合、実行を継続
  addLog(batch, `ファイル存在確認OK: ${filePath}`);
  writeBatchLog(batch.currentLogFile, `[FILE_CHECK_OK] ファイル存在確認完了: ${filePath}`);
  
  // 実行を継続
  executeOnAgentAfterFileCheck(batch);
}

// バッチジョブイベントハンドラー
function handleBatchJobEvent(eventType, agentId, payload) {
  const { jobId } = payload;
  
  // jobIdからバッチを特定
  const batch = findBatchByJobId(jobId);
  if (!batch) {
    console.log(`バッチが見つかりません: jobId=${jobId}`);
    return;
  }

  switch (eventType) {
    case 'execute_started':
      // 通信タイムアウトをクリア（実行開始の応答を受信したため）
      const process = runningProcesses.get(batch.id);
      if (process && process.timeoutId) {
        clearTimeout(process.timeoutId);
        process.timeoutId = null;
      }
      const startedMsg = `リモート実行開始: ジョブID ${jobId}`;
      const agentStartedMsg = `エージェントで正常に実行開始されました`;
      addLog(batch, startedMsg);
      addLog(batch, agentStartedMsg);
      writeBatchLog(batch.currentLogFile, `\n[REMOTE STARTED]`);
      writeBatchLog(batch.currentLogFile, startedMsg);
      writeBatchLog(batch.currentLogFile, agentStartedMsg);
      break;

    case 'job_output':
      console.log('job_output処理開始:', { batchId: batch.id, jobId, dataLength: payload.data ? payload.data.length : 0, currentStdoutFile: batch.currentStdoutFile });
      
      if (payload.data) {
        // ストリーム別の初回出力管理
        const streamKey = `_remote${payload.stream}Started`;
        if (!batch[streamKey]) {
          const streamType = payload.stream === 'stderr' ? '標準エラー出力' : '標準出力';
          writeStdoutLog(batch.currentStdoutFile, `=== ${streamType} (${new Date().toISOString()}) ===\n`);
          batch[streamKey] = true;
        }
        
        // 標準出力を専用ファイルに記録（構造化形式で）
        console.log('標準出力ファイルに書き込み:', batch.currentStdoutFile);
        
        // 文字エンコーディング変換（Windows環境での文字化け対策）
        let cleanData = payload.data;
        if (require('process').platform === 'win32') {
          try {
            // 文字化けが検出された場合はShift_JISとして再処理
            if (cleanData.includes('�') || cleanData.includes('\ufffd') || /[��-��]/.test(cleanData)) {
              const { TextDecoder } = require('util');
              try {
                // バイナリデータとして扱い、Shift_JISからUTF-8に変換
                const buffer = Buffer.from(cleanData, 'binary');
                const decoder = new TextDecoder('shift_jis');
                cleanData = decoder.decode(buffer);
              } catch (e) {
                console.log('エンコーディング変換に失敗:', e.message);
              }
            }
          } catch (e) {
            console.log('エンコーディング処理エラー:', e.message);
          }
        }
        
        writeStdoutLog(batch.currentStdoutFile, cleanData);
        
        // ストリーム別の累積サイズ管理
        const sizeKey = `_remote${payload.stream}Size`;
        const linesKey = `_remote${payload.stream}Lines`;
        if (!batch[sizeKey]) {
          batch[sizeKey] = 0;
          batch[linesKey] = 0;
        }
        batch[sizeKey] += Buffer.byteLength(cleanData, 'utf8');
        batch[linesKey] += cleanData.split('\n').length - 1;
        
        // UIログにはローカル実行と同じ形式で要約を表示
        const streamType = payload.stream === 'stderr' ? '標準エラー' : '標準出力';
        const message = `${streamType}: ${batch[linesKey]}行 (${batch[sizeKey]}バイト) - 詳細はログファイルを参照`;
        console.log(`[DEBUG] addLog呼び出し: message="${message}", logFile="${batch.currentStdoutFile}"`);
        addLog(batch, message, batch.currentStdoutFile);
        
        // バッチログファイルには要約のみ記録
        const size = Buffer.byteLength(cleanData, 'utf8');
        writeBatchLog(batch.currentLogFile, `\n[${payload.stream.toUpperCase()}] ${size}バイト受信 - ファイル: ${path.basename(batch.currentStdoutFile)}`);
        console.log('job_output処理完了');
      }
      break;

    case 'job_completed':
      const isSuccess = payload.exitCode === 0;
      batch.status = isSuccess ? 'completed' : 'error';
      const completedMsg = `リモート実行完了: 終了コード ${payload.exitCode}`;
      addLog(batch, completedMsg);
      
      // リモート実行の標準出力ログにフッターを追加
      if (batch.currentStdoutFile) {
        if (batch._remotestdoutStarted) {
          writeStdoutLog(batch.currentStdoutFile, `\n=== 標準出力終了 ===\n\n`);
          batch._remotestdoutStarted = false;
        }
        if (batch._remotestderrStarted) {
          writeStdoutLog(batch.currentStdoutFile, `\n=== 標準エラー出力終了 ===\n\n`);
          batch._remotestderrStarted = false;
        }
      }
      
      // リモート実行の累積サイズをリセット
      batch._remotestdoutSize = 0;
      batch._remotestdoutLines = 0;
      batch._remotestderrSize = 0;
      batch._remotestderrLines = 0;
      
      // ログファイルに完了情報を記録
      if (isSuccess) {
        writeBatchLog(batch.currentLogFile, `\n[SUCCESS]`);
        writeBatchLog(batch.currentLogFile, `正常終了 (終了コード: ${payload.exitCode})`);
      } else {
        writeBatchLog(batch.currentLogFile, `\n[ERROR]`);
        writeBatchLog(batch.currentLogFile, `異常終了 (終了コード: ${payload.exitCode})`);
      }
      writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
      
      // 空の標準出力ログファイルをクリーンアップ
      if (batch.currentStdoutFile) {
        cleanupEmptyLogFile(batch.currentStdoutFile);
      }
      
      clearRemoteProcessTimeout(batch.id);
      runningProcesses.delete(batch.id);
      rotateBatchLogs(batch.id);
      handleBatchCompletion(batch, isSuccess);
      break;

    case 'job_error':
      batch.status = 'error';
      const jobErrorMsg = `リモート実行エラー: ${payload.error}`;
      const agentErrorMsg = `エージェント側でジョブ実行中にエラーが発生しました`;
      addLog(batch, jobErrorMsg);
      addLog(batch, agentErrorMsg);
      
      // リモート実行の標準出力ログにフッターを追加
      if (batch.currentStdoutFile) {
        if (batch._remotestdoutStarted) {
          writeStdoutLog(batch.currentStdoutFile, `\n=== 標準出力終了（エラー） ===\n\n`);
          batch._remotestdoutStarted = false;
        }
        if (batch._remotestderrStarted) {
          writeStdoutLog(batch.currentStdoutFile, `\n=== 標準エラー出力終了（エラー） ===\n\n`);
          batch._remotestderrStarted = false;
        }
      }
      
      // リモート実行の累積サイズをリセット
      batch._remotestdoutSize = 0;
      batch._remotestdoutLines = 0;
      batch._remotestderrSize = 0;
      batch._remotestderrLines = 0;
      
      writeBatchLog(batch.currentLogFile, `\n[JOB ERROR]`);
      writeBatchLog(batch.currentLogFile, jobErrorMsg);
      writeBatchLog(batch.currentLogFile, agentErrorMsg);
      writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
      // 空の標準出力ログファイルをクリーンアップ
      if (batch.currentStdoutFile) {
        cleanupEmptyLogFile(batch.currentStdoutFile);
      }
      clearRemoteProcessTimeout(batch.id);
      runningProcesses.delete(batch.id);
      rotateBatchLogs(batch.id);
      handleBatchCompletion(batch, false);
      break;

    case 'job_timeout':
      batch.status = 'error';
      const timeoutMsg = `リモート実行タイムアウト`;
      const agentTimeoutMsg = `エージェント側でジョブがタイムアウトしました`;
      addLog(batch, timeoutMsg);
      addLog(batch, agentTimeoutMsg);
      
      // リモート実行の標準出力ログにフッターを追加
      if (batch.currentStdoutFile) {
        if (batch._remotestdoutStarted) {
          writeStdoutLog(batch.currentStdoutFile, `\n=== 標準出力終了（タイムアウト） ===\n\n`);
          batch._remotestdoutStarted = false;
        }
        if (batch._remotestderrStarted) {
          writeStdoutLog(batch.currentStdoutFile, `\n=== 標準エラー出力終了（タイムアウト） ===\n\n`);
          batch._remotestderrStarted = false;
        }
      }
      
      // リモート実行の累積サイズをリセット
      batch._remotestdoutSize = 0;
      batch._remotestdoutLines = 0;
      batch._remotestderrSize = 0;
      batch._remotestderrLines = 0;
      
      writeBatchLog(batch.currentLogFile, `\n[TIMEOUT]`);
      writeBatchLog(batch.currentLogFile, timeoutMsg);
      writeBatchLog(batch.currentLogFile, agentTimeoutMsg);
      writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
      // 空の標準出力ログファイルをクリーンアップ
      if (batch.currentStdoutFile) {
        cleanupEmptyLogFile(batch.currentStdoutFile);
      }
      clearRemoteProcessTimeout(batch.id);
      runningProcesses.delete(batch.id);
      rotateBatchLogs(batch.id);
      handleBatchCompletion(batch, false);
      break;

    case 'execute_error':
      batch.status = 'error';
      const execErrorMsg = `リモート実行開始エラー: ${payload.error}`;
      const startFailMsg = `エージェント側でジョブ開始に失敗しました`;
      addLog(batch, execErrorMsg);
      addLog(batch, startFailMsg);
      
      // リモート実行の標準出力ログにフッターを追加（開始前エラーの場合）
      if (batch.currentStdoutFile) {
        if (batch._remotestdoutStarted) {
          writeStdoutLog(batch.currentStdoutFile, `\n=== 標準出力終了（実行エラー） ===\n\n`);
          batch._remotestdoutStarted = false;
        }
        if (batch._remotestderrStarted) {
          writeStdoutLog(batch.currentStdoutFile, `\n=== 標準エラー出力終了（実行エラー） ===\n\n`);
          batch._remotestderrStarted = false;
        }
      }
      
      // リモート実行の累積サイズをリセット
      batch._remotestdoutSize = 0;
      batch._remotestdoutLines = 0;
      batch._remotestderrSize = 0;
      batch._remotestderrLines = 0;
      
      writeBatchLog(batch.currentLogFile, `\n[EXECUTE ERROR]`);
      writeBatchLog(batch.currentLogFile, execErrorMsg);
      writeBatchLog(batch.currentLogFile, startFailMsg);
      writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
      // 空の標準出力ログファイルをクリーンアップ
      if (batch.currentStdoutFile) {
        cleanupEmptyLogFile(batch.currentStdoutFile);
      }
      clearRemoteProcessTimeout(batch.id);
      rotateBatchLogs(batch.id);
      break;
  }
}

// jobIdからバッチを特定する関数
function findBatchByJobId(jobId) {
  console.log('findBatchByJobId開始:', jobId);
  console.log('実行中プロセス一覧:', Array.from(runningProcesses.entries()));
  
  for (const batch of batchJobs) {
    const process = runningProcesses.get(batch.id);
    console.log(`バッチ${batch.id}のプロセス:`, process);
    if (process && process.type === 'remote' && process.jobId === jobId) {
      console.log('一致するバッチが見つかりました:', batch.id);
      return batch;
    }
  }
  console.log('一致するバッチが見つかりませんでした');
  return null;
}

// リモートプロセスのタイムアウトをクリアする関数
function clearRemoteProcessTimeout(batchId) {
  const process = runningProcesses.get(batchId);
  if (process && process.timeoutId) {
    clearTimeout(process.timeoutId);
    process.timeoutId = null;
  }
}

// バッチ完了時の連続実行処理
function handleBatchCompletion(completedBatch, isSuccess) {
  try {
    const action = isSuccess ? completedBatch.onSuccessAction : completedBatch.onErrorAction;
    
    addLog(completedBatch, `バッチ完了 - 成功: ${isSuccess}, アクション: ${action}`);
    
    if (action === 'run_next' && completedBatch.nextBatchId) {
      const nextBatch = batchJobs.find(b => b.id === completedBatch.nextBatchId);
      
      if (!nextBatch) {
        addLog(completedBatch, `連続実行エラー: 次のバッチ ${completedBatch.nextBatchId} が見つかりません`);
        return;
      }
      
      if (nextBatch.status === 'running') {
        addLog(completedBatch, `連続実行スキップ: 次のバッチ「${nextBatch.name}」は既に実行中です`);
        return;
      }
      
      // 連続実行フラグを追加（無限ループ防止のため）
      if (isInBatchChain(completedBatch.id, nextBatch)) {
        addLog(completedBatch, `連続実行エラー: 循環参照が検出されました (${completedBatch.id} -> ${nextBatch.id})`);
        return;
      }
      
      // 待ち時間を取得（デフォルト1秒）
      const waitTime = (completedBatch.waitBeforeNext || 1) * 1000; // 秒をミリ秒に変換
      
      // 次のバッチを実行
      if (completedBatch.waitBeforeNext > 0) {
        addLog(completedBatch, `連続実行開始: ${completedBatch.waitBeforeNext}秒後に次のバッチ「${nextBatch.name}」を実行します`);
      } else {
        addLog(completedBatch, `連続実行開始: 次のバッチ「${nextBatch.name}」を実行します`);
      }
      addLog(nextBatch, `連続実行: バッチ「${completedBatch.name}」からの連続実行`);
      
      // 指定された時間待機してから実行
      setTimeout(() => {
        if (completedBatch.waitBeforeNext > 0) {
          addLog(nextBatch, `連続実行: ${completedBatch.waitBeforeNext}秒の待機後、実行開始`);
        }
        executeBatch(nextBatch);
      }, waitTime);
      
    } else if (action === 'run_next' && !completedBatch.nextBatchId) {
      addLog(completedBatch, `連続実行設定エラー: 次のバッチが指定されていません`);
    }
    
  } catch (error) {
    console.error('連続実行処理エラー:', error);
    addLog(completedBatch, `連続実行処理でエラーが発生しました: ${error.message}`);
  }
}

// 無限ループ防止: バッチチェーンの循環参照チェック
function isInBatchChain(startBatchId, targetBatch, visited = new Set()) {
  if (visited.has(targetBatch.id)) {
    return true; // 循環参照検出
  }
  
  if (targetBatch.onSuccessAction !== 'run_next' || !targetBatch.nextBatchId) {
    return false; // チェーン終了
  }
  
  if (targetBatch.nextBatchId === startBatchId) {
    return true; // 開始バッチに戻る循環参照
  }
  
  visited.add(targetBatch.id);
  const nextBatch = batchJobs.find(b => b.id === targetBatch.nextBatchId);
  
  if (!nextBatch) {
    return false; // 次のバッチが見つからない
  }
  
  return isInBatchChain(startBatchId, nextBatch, visited);
}

// エージェント切断時の処理
function handleAgentDisconnection(agentId, agent) {
  const disconnectedBatches = [];
  
  // 切断されたエージェントで実行中のバッチを検索
  for (const [batchId, process] of runningProcesses) {
    if (process.type === 'remote' && process.agentId === agentId) {
      const batch = batchJobs.find(b => b.id === batchId);
      if (batch && batch.status === 'running') {
        disconnectedBatches.push({ batch, process });
      }
    }
  }
  
  // 見つかったバッチをエラー状態にする
  disconnectedBatches.forEach(({ batch, process }) => {
    batch.status = 'error';
    const agentName = agent.displayName || agent.name || agent.hostname;
    const elapsedTime = Math.round((Date.now() - process.startTime) / 1000);
    
    addLog(batch, `エラー: エージェント ${agentName} が予期せず切断されました`);
    addLog(batch, `実行時間: ${elapsedTime}秒経過後に切断`);
    addLog(batch, `ジョブID: ${process.jobId}`);
    addLog(batch, `エージェントとの通信が失われたため、バッチ実行を中断しました`);
    
    // タイムアウトをクリアして実行中プロセスを削除
    clearRemoteProcessTimeout(batch.id);
    runningProcesses.delete(batch.id);
    
    console.log(`バッチ ${batch.id} (${batch.name}) - エージェント切断によりエラー状態に変更`);
  });
  
  if (disconnectedBatches.length > 0) {
    console.log(`エージェント ${agentId} の切断により ${disconnectedBatches.length} 件のバッチがエラー状態になりました`);
  }
}

// エージェント登録
function registerAgent(ws, agentId, agentInfo) {
  // 同じDisplayNameの既存エージェントをチェック
  if (agentInfo.displayName) {
    for (const [existingId, existingAgent] of connectedAgents) {
      if (existingId !== agentId && 
          existingAgent.displayName === agentInfo.displayName && 
          existingAgent.hostname === agentInfo.hostname) {
        console.log(`重複エージェント検出: ${agentInfo.displayName} (${agentInfo.hostname}) - 既存エージェントを切断`);
        // 既存エージェントを切断
        if (existingAgent.ws && existingAgent.ws.readyState === WebSocket.OPEN) {
          existingAgent.ws.close();
        }
        connectedAgents.delete(existingId);
      }
    }
  }

  const agent = {
    id: agentId,
    ws: ws,
    ...agentInfo,
    registeredAt: new Date().toISOString(),
    lastHeartbeat: new Date().toISOString()
  };

  connectedAgents.set(agentId, agent);
  console.log(`エージェント登録: ${agentId} (${agentInfo.hostname})`);

  // 登録確認を送信
  sendToAgent(agentId, {
    type: 'registered',
    success: true
  });

  // フロントエンドに通知
  broadcastToClients({
    type: 'agent_connected',
    agent: {
      id: agentId,
      name: agentInfo.name,
      displayName: agentInfo.displayName,
      description: agentInfo.description,
      hostname: agentInfo.hostname,
      platform: agentInfo.platform,
      status: 'online',
      registeredAt: agent.registeredAt
    }
  });
}

// エージェントハートビート更新
function updateAgentHeartbeat(agentId, agentInfo) {
  const agent = connectedAgents.get(agentId);
  if (agent) {
    agent.lastHeartbeat = new Date().toISOString();
    agent.uptime = agentInfo.uptime;
    agent.memory = agentInfo.memory;
    agent.runningJobs = agentInfo.runningJobs;
    // 名称情報も更新
    if (agentInfo.name) agent.name = agentInfo.name;
    if (agentInfo.displayName) agent.displayName = agentInfo.displayName;
    if (agentInfo.description) agent.description = agentInfo.description;
  }
}

// 特定のエージェントにメッセージ送信
function sendToAgent(agentId, message) {
  const agent = connectedAgents.get(agentId);
  if (agent && agent.ws.readyState === WebSocket.OPEN) {
    try {
      agent.ws.send(JSON.stringify(message));
      return true;
    } catch (error) {
      console.error(`エージェント ${agentId} へのメッセージ送信エラー:`, error);
      return false;
    }
  }
  return false;
}

// 全クライアントに通知（将来的にWebSocketクライアント接続用）
function broadcastToClients(message) {
  // 現在は単純にコンソール出力
  console.log('Client broadcast:', message);
}

// バッチジョブの管理用データ
let batchJobs = [
  {
    id: '1',
    name: 'データバックアップ',
    command: 'echo "バックアップ処理を実行中..."',
    schedule: '0 2 * * *',
    scheduleType: 'daily',
    scheduleSettings: { minute: 0, hour: 2 },
    scheduleEnabled: true,
    executionAgent: '', // ローカル実行
    nextBatchId: '2', // 成功時に次に実行するバッチ
    onSuccessAction: 'run_next', // success時のアクション: 'none', 'run_next'
    onErrorAction: 'stop', // error時のアクション: 'stop', 'run_next', 'ignore'
    waitBeforeNext: 5, // 連続実行前の待ち時間（秒）
    status: 'stopped',
    lastRun: null,
    logs: []
  },
  {
    id: '2',
    name: 'ログクリーンアップ',
    command: 'echo "ログクリーンアップを実行中..."',
    schedule: '0 0 * * 0',
    scheduleType: 'weekly',
    scheduleSettings: { minute: 0, hour: 0, dayOfWeek: 0 },
    scheduleEnabled: true,
    executionAgent: '', // ローカル実行
    nextBatchId: '', // 次のバッチなし
    onSuccessAction: 'none',
    onErrorAction: 'stop',
    waitBeforeNext: 0, // 連続実行前の待ち時間（秒）
    status: 'stopped',
    lastRun: null,
    logs: []
  }
];

// 実行中のプロセス管理
const runningProcesses = new Map();

// バッチ一覧取得
app.get('/api/batches', (req, res) => {
  // レスポンス用にクリーンなバッチオブジェクトの配列を作成
  const cleanBatches = batchJobs.map(batch => ({
    id: batch.id,
    name: batch.name,
    command: batch.command,
    status: batch.status,
    lastRun: batch.lastRun,
    schedule: batch.schedule,
    scheduleType: batch.scheduleType,
    scheduleEnabled: batch.scheduleEnabled,
    executionAgent: batch.executionAgent,
    onSuccessAction: batch.onSuccessAction,
    onErrorAction: batch.onErrorAction,
    nextBatchId: batch.nextBatchId,
    waitBeforeNext: batch.waitBeforeNext || 0,
    logs: batch.logs
  }));
  
  res.json(cleanBatches);
});

// バッチ手動実行
app.post('/api/batches/:id/run', (req, res) => {
  const batchId = req.params.id;
  const batch = batchJobs.find(b => b.id === batchId);
  
  if (!batch) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  if (batch.status === 'running') {
    return res.status(400).json({ error: 'バッチは既に実行中です' });
  }

  executeBatch(batch);
  
  // レスポンス用にクリーンなバッチオブジェクトを作成
  const cleanBatch = {
    id: batch.id,
    name: batch.name,
    command: batch.command,
    status: batch.status,
    lastRun: batch.lastRun,
    schedule: batch.schedule,
    scheduleType: batch.scheduleType,
    scheduleEnabled: batch.scheduleEnabled,
    executionAgent: batch.executionAgent,
    onSuccessAction: batch.onSuccessAction,
    onErrorAction: batch.onErrorAction,
    nextBatchId: batch.nextBatchId,
    waitBeforeNext: batch.waitBeforeNext || 0
  };
  
  res.json({ message: 'バッチの実行を開始しました', batch: cleanBatch });
});

// バッチスケジュール切り替え
app.post('/api/batches/:id/toggle-schedule', (req, res) => {
  const batchId = req.params.id;
  const batch = batchJobs.find(b => b.id === batchId);
  
  if (!batch) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  if (batch.scheduleType === 'manual') {
    return res.status(400).json({ error: '手動実行バッチはスケジュール切り替えできません' });
  }

  batch.scheduleEnabled = !batch.scheduleEnabled;
  
  const status = batch.scheduleEnabled ? '有効' : '無効';
  addLog(batch, `スケジュールを${status}に変更しました`);

  res.json({ 
    message: `スケジュールを${status}にしました`, 
    batch,
    scheduleEnabled: batch.scheduleEnabled 
  });
});

// バッチ強制停止
app.post('/api/batches/:id/kill', (req, res) => {
  const batchId = req.params.id;
  const batch = batchJobs.find(b => b.id === batchId);
  
  if (!batch) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  if (batch.status !== 'running') {
    return res.status(400).json({ error: 'バッチは実行中ではありません' });
  }

  const process = runningProcesses.get(batchId);
  if (process) {
    if (process.type === 'remote') {
      // リモートエージェントでの実行を停止
      const success = sendToAgent(process.agentId, {
        type: 'kill',
        jobId: process.jobId
      });
      
      if (success) {
        addLog(batch, `リモートジョブ停止指示を送信: ${process.jobId}`);
      } else {
        addLog(batch, 'リモートジョブ停止指示の送信に失敗しました');
      }
    } else {
      // ローカル実行を停止
      process.kill();
    }
    
    runningProcesses.delete(batchId);
    batch.status = 'stopped';
    addLog(batch, '強制停止されました');
  }

  res.json({ message: 'バッチを強制停止しました', batch });
});

// バッチログ取得
app.get('/api/batches/:id/logs', (req, res) => {
  const batchId = req.params.id;
  const batch = batchJobs.find(b => b.id === batchId);
  
  if (!batch) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  res.json({ logs: batch.logs });
});

// バッチログCSVダウンロード
app.get('/api/batches/:id/logs/csv', (req, res) => {
  const batchId = req.params.id;
  const batch = batchJobs.find(b => b.id === batchId);
  
  if (!batch) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  // CSVヘッダー
  let csv = 'タイムスタンプ,メッセージ\n';
  
  // ログデータをCSV形式に変換
  batch.logs.forEach(log => {
    const timestamp = new Date(log.timestamp).toLocaleString('ja-JP');
    const message = log.message.replace(/"/g, '""'); // CSVエスケープ
    csv += `"${timestamp}","${message}"\n`;
  });

  // CSVファイルとしてダウンロード
  const filename = `${batch.name}_logs_${new Date().toISOString().split('T')[0]}.csv`;
  res.setHeader('Content-Type', 'text/csv; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="${encodeURIComponent(filename)}"`);
  res.setHeader('Content-Length', Buffer.byteLength(csv, 'utf8'));
  
  // BOM付きUTF-8で出力（Excelで文字化けを防ぐ）
  res.write('\ufeff');
  res.end(csv);
});

// バッチログファイルダウンロード
app.get('/api/batches/:id/logfiles', (req, res) => {
  const batchId = req.params.id;
  const batch = batchJobs.find(b => b.id === batchId);
  
  if (!batch) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  // バッチのログディレクトリを取得
  const batchLogDir = path.join(BATCH_LOGS_DIR, batchId);
  
  if (!fs.existsSync(batchLogDir)) {
    return res.json({ files: [] });
  }

  try {
    // ログファイル一覧を取得
    const logFiles = fs.readdirSync(batchLogDir)
      .filter(file => file.endsWith('.log'))
      .map(file => {
        const filePath = path.join(batchLogDir, file);
        const stats = fs.statSync(filePath);
        
        // ファイルタイプを判定
        let fileType = 'unknown';
        if (file.startsWith('batch_')) {
          fileType = 'batch';
        } else if (file.startsWith('stdout_')) {
          fileType = 'stdout';
        }
        
        return {
          filename: file,
          type: fileType,
          size: stats.size,
          created: stats.birthtime.toISOString(),
          modified: stats.mtime.toISOString()
        };
      })
      .sort((a, b) => new Date(b.created) - new Date(a.created)); // 新しい順にソート

    res.json({ files: logFiles });
  } catch (error) {
    console.error('ログファイル一覧取得エラー:', error);
    res.status(500).json({ error: 'ログファイル一覧の取得に失敗しました' });
  }
});

// ログファイル内容取得（プレビュー用）
app.get('/api/batches/:id/logfiles/:filename/content', (req, res) => {
  const batchId = req.params.id;
  const filename = req.params.filename;
  const batch = batchJobs.find(b => b.id === batchId);
  
  if (!batch) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  // セキュリティチェック: ファイル名がログファイルの命名規則に従っているか
  if (!filename.match(/^(batch_|stdout_)\d+_.+\.log$/)) {
    return res.status(400).json({ error: '無効なファイル名です' });
  }

  const filePath = path.join(BATCH_LOGS_DIR, batchId, filename);
  
  // ファイルの存在確認
  if (!fs.existsSync(filePath)) {
    return res.status(404).json({ error: 'ログファイルが見つかりません' });
  }

  try {
    const stats = fs.statSync(filePath);
    
    // ファイルサイズが大きすぎる場合は制限
    const MAX_PREVIEW_SIZE = 1024 * 1024; // 1MB
    if (stats.size > MAX_PREVIEW_SIZE) {
      return res.status(413).json({ 
        error: 'ファイルサイズが大きすぎます',
        message: `ファイルサイズ: ${Math.round(stats.size / 1024)}KB (制限: ${Math.round(MAX_PREVIEW_SIZE / 1024)}KB)`
      });
    }
    
    const content = fs.readFileSync(filePath, 'utf8');
    res.json({ 
      content,
      filename,
      size: stats.size,
      created: stats.birthtime.toISOString(),
      modified: stats.mtime.toISOString()
    });
  } catch (error) {
    console.error('ログファイル読み取りエラー:', error);
    res.status(500).json({ error: 'ファイルの読み取りに失敗しました' });
  }
});

// 個別ログファイルダウンロード
app.get('/api/batches/:id/logfiles/:filename', (req, res) => {
  const batchId = req.params.id;
  const filename = req.params.filename;
  const batch = batchJobs.find(b => b.id === batchId);
  
  if (!batch) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  // セキュリティチェック: ファイル名がログファイルの命名規則に従っているか
  if (!filename.match(/^(batch_|stdout_)\d+_.+\.log$/)) {
    return res.status(400).json({ error: '無効なファイル名です' });
  }

  const filePath = path.join(BATCH_LOGS_DIR, batchId, filename);
  
  // ファイルの存在確認
  if (!fs.existsSync(filePath)) {
    return res.status(404).json({ error: 'ログファイルが見つかりません' });
  }

  try {
    const stats = fs.statSync(filePath);
    const downloadFilename = `${batch.name}_${filename}`;
    
    // ダウンロード用ヘッダーを設定
    res.setHeader('Content-Type', 'text/plain; charset=utf-8');
    res.setHeader('Content-Disposition', `attachment; filename="${encodeURIComponent(downloadFilename)}"`);
    res.setHeader('Content-Length', stats.size);
    
    // ファイルストリームを作成してレスポンスに送信
    const fileStream = fs.createReadStream(filePath);
    fileStream.pipe(res);
    
    fileStream.on('error', (error) => {
      console.error('ログファイル送信エラー:', error);
      if (!res.headersSent) {
        res.status(500).json({ error: 'ファイルの送信に失敗しました' });
      }
    });
  } catch (error) {
    console.error('ログファイルダウンロードエラー:', error);
    res.status(500).json({ error: 'ファイルのダウンロードに失敗しました' });
  }
});

// バッチ新規作成
app.post('/api/batches', (req, res) => {
  const { name, command, scheduleType, scheduleSettings, executionAgent, nextBatchId, onSuccessAction, onErrorAction, waitBeforeNext } = req.body;
  
  if (!name || !command) {
    return res.status(400).json({ error: '名前とコマンドは必須です' });
  }

  const newId = (Math.max(...batchJobs.map(b => parseInt(b.id))) + 1).toString();
  const schedule = convertToGUIToCron(scheduleType, scheduleSettings);
  
  const newBatch = {
    id: newId,
    name,
    command,
    schedule,
    scheduleType,
    scheduleSettings,
    executionAgent: executionAgent || '',
    nextBatchId: nextBatchId || '',
    onSuccessAction: onSuccessAction || 'none',
    onErrorAction: onErrorAction || 'stop',
    waitBeforeNext: parseInt(waitBeforeNext) || 0, // 待ち時間（秒）
    scheduleEnabled: scheduleType !== 'manual',
    status: 'stopped',
    lastRun: null,
    logs: []
  };

  batchJobs.push(newBatch);
  res.json({ message: 'バッチが作成されました', batch: newBatch });
});

// ファイル存在確認API
app.post('/api/batches/check-file', async (req, res) => {
  console.log('ファイル確認API呼び出し:', req.body);
  
  const { filePath, agentId } = req.body;
  
  if (!filePath || !agentId) {
    console.log('パラメータエラー:', { filePath, agentId });
    return res.status(400).json({ error: 'ファイルパスとエージェントIDが必要です' });
  }
  
  const agent = connectedAgents.get(agentId);
  if (!agent) {
    console.log('エージェントが見つからない:', agentId);
    console.log('利用可能なエージェント:', Array.from(connectedAgents.keys()));
    return res.status(404).json({ error: '指定されたエージェントが見つかりません' });
  }
  
  if (!isAgentOnline(agent)) {
    console.log('エージェントがオフライン:', agentId);
    return res.status(503).json({ error: 'エージェントがオフラインです' });
  }
  
  const requestId = `check-${Date.now()}`;
  console.log('ファイル確認リクエスト送信:', { requestId, filePath, agentId });
  
  // エージェントにファイル確認リクエストを送信
  const success = sendToAgent(agentId, {
    type: 'check_file',
    requestId,
    filePath
  });
  
  if (!success) {
    console.log('エージェント通信失敗:', agentId);
    return res.status(500).json({ error: 'エージェントとの通信に失敗しました' });
  }
  
  // 応答を待つためのPromise
  const fileCheckPromise = new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      console.log('ファイル確認タイムアウト:', requestId);
      reject(new Error('ファイル確認がタイムアウトしました'));
    }, 30000); // 30秒でタイムアウト
    
    // 一時的なメッセージハンドラーを追加
    const originalHandler = handleFileCheckResultForAPI;
    handleFileCheckResultForAPI = (receivedRequestId, result) => {
      if (receivedRequestId === requestId) {
        console.log('ファイル確認結果受信:', { requestId, result });
        clearTimeout(timeout);
        handleFileCheckResultForAPI = originalHandler;
        resolve(result);
      }
    };
  });
  
  try {
    const result = await fileCheckPromise;
    console.log('ファイル確認API応答:', result);
    res.json(result);
  } catch (error) {
    console.log('ファイル確認APIエラー:', error.message);
    res.status(500).json({ error: error.message });
  }
});

// ファイル確認結果をAPIリクエスト用に処理する関数
let handleFileCheckResultForAPI = () => {};

// バッチ更新
app.put('/api/batches/:id', (req, res) => {
  const batchId = req.params.id;
  const batch = batchJobs.find(b => b.id === batchId);
  
  if (!batch) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  if (batch.status === 'running') {
    return res.status(400).json({ error: '実行中のバッチは編集できません' });
  }

  const { name, command, scheduleType, scheduleSettings, executionAgent, nextBatchId, onSuccessAction, onErrorAction, waitBeforeNext } = req.body;
  
  if (name) batch.name = name;
  if (command) batch.command = command;
  if (executionAgent !== undefined) batch.executionAgent = executionAgent;
  if (nextBatchId !== undefined) batch.nextBatchId = nextBatchId;
  if (onSuccessAction !== undefined) batch.onSuccessAction = onSuccessAction;
  if (onErrorAction !== undefined) batch.onErrorAction = onErrorAction;
  if (waitBeforeNext !== undefined) batch.waitBeforeNext = parseInt(waitBeforeNext) || 0;
  if (scheduleType !== undefined) {
    batch.scheduleType = scheduleType;
    batch.scheduleSettings = scheduleSettings || {};
    batch.schedule = convertToGUIToCron(scheduleType, scheduleSettings);
  }

  res.json({ message: 'バッチが更新されました', batch });
});

// バッチ削除
app.delete('/api/batches/:id', (req, res) => {
  const batchId = req.params.id;
  const batchIndex = batchJobs.findIndex(b => b.id === batchId);
  
  if (batchIndex === -1) {
    return res.status(404).json({ error: 'バッチが見つかりません' });
  }

  const batch = batchJobs[batchIndex];
  if (batch.status === 'running') {
    return res.status(400).json({ error: '実行中のバッチは削除できません' });
  }

  batchJobs.splice(batchIndex, 1);
  res.json({ message: 'バッチが削除されました' });
});

// エージェント一覧取得
app.get('/api/agents', (req, res) => {
  const agents = Array.from(connectedAgents.values()).map(agent => ({
    id: agent.id,
    name: agent.name,
    displayName: agent.displayName,
    description: agent.description,
    hostname: agent.hostname,
    platform: agent.platform,
    uptime: agent.uptime,
    memory: agent.memory,
    runningJobs: agent.runningJobs,
    registeredAt: agent.registeredAt,
    lastHeartbeat: agent.lastHeartbeat,
    status: isAgentOnline(agent) ? 'online' : 'offline'
  }));
  
  res.json({ agents });
});

// エージェントにバッチ実行を依頼
app.post('/api/agents/:agentId/execute', (req, res) => {
  const { agentId } = req.params;
  const { jobId, command, workingDir, timeout } = req.body;
  
  const agent = connectedAgents.get(agentId);
  if (!agent) {
    return res.status(404).json({ error: 'エージェントが見つかりません' });
  }

  if (!isAgentOnline(agent)) {
    return res.status(503).json({ error: 'エージェントがオフラインです' });
  }

  const success = sendToAgent(agentId, {
    type: 'execute',
    jobId,
    command,
    workingDir,
    timeout
  });

  if (success) {
    res.json({ message: 'エージェントにバッチ実行を依頼しました', agentId, jobId });
  } else {
    res.status(500).json({ error: 'エージェントへのメッセージ送信に失敗しました' });
  }
});

// エージェントのジョブ停止
app.post('/api/agents/:agentId/kill/:jobId', (req, res) => {
  const { agentId, jobId } = req.params;
  
  const agent = connectedAgents.get(agentId);
  if (!agent) {
    return res.status(404).json({ error: 'エージェントが見つかりません' });
  }

  const success = sendToAgent(agentId, {
    type: 'kill',
    jobId
  });

  if (success) {
    res.json({ message: 'エージェントにジョブ停止を依頼しました', agentId, jobId });
  } else {
    res.status(500).json({ error: 'エージェントへのメッセージ送信に失敗しました' });
  }
});

// エージェントのオンライン状態チェック
function isAgentOnline(agent) {
  const now = new Date();
  const lastHeartbeat = new Date(agent.lastHeartbeat);
  const timeDiff = now - lastHeartbeat;
  
  // 60秒以内にハートビートがあればオンライン
  return timeDiff < 60000;
}

// バッチ実行関数
function executeBatch(batch) {
  batch.status = 'running';
  batch.lastRun = new Date().toISOString();
  
  // 実行IDとログファイルを生成
  batch.currentExecutionId = Date.now().toString();
  batch.currentLogFile = getBatchLogFilePath(batch.id, batch.currentExecutionId);
  batch.currentStdoutFile = getStdoutLogFilePath(batch.id, batch.currentExecutionId);
  
  // ログファイルに実行開始を記録
  writeBatchLog(batch.currentLogFile, `=== バッチ実行開始 ===`);
  writeBatchLog(batch.currentLogFile, `バッチ名: ${batch.name}`);
  writeBatchLog(batch.currentLogFile, `バッチID: ${batch.id}`);
  writeBatchLog(batch.currentLogFile, `実行時刻: ${batch.lastRun}`);
  writeBatchLog(batch.currentLogFile, `コマンド: ${batch.command}`);
  writeBatchLog(batch.currentLogFile, `実行場所: ${batch.executionAgent ? 'リモート' : 'ローカル'}`);
  writeBatchLog(batch.currentLogFile, `=====================================`);
  
  // エージェントが指定されている場合はリモート実行
  if (batch.executionAgent) {
    executeOnAgent(batch);
  } else {
    executeLocally(batch);
  }
}

// ローカル実行
function executeLocally(batch) {
  addLog(batch, `ローカル実行開始: ${batch.command}`);
  writeBatchLog(batch.currentLogFile, `\n--- ローカル実行開始 ---`);

  // Windows環境では文字化け対策のためchcp 65001（UTF-8）を設定
  let command = batch.command;
  if (process.platform === 'win32') {
    command = `chcp 65001 > nul && ${batch.command}`;
  }

  // Windows環境でのエンコーディング設定
  const execOptions = { encoding: 'buffer' }; // bufferで受け取って後で変換
  if (process.platform === 'win32') {
    execOptions.env = { 
      ...process.env, 
      'CHCP': '65001' 
    };
  }

  const childProcess = exec(command, execOptions, (error, stdout, stderr) => {
    runningProcesses.delete(batch.id);
    
    // Windows環境でのエンコーディング変換
    let stdoutText = '';
    let stderrText = '';
    
    if (process.platform === 'win32') {
      // Windowsでの文字エンコーディング処理
      if (stdout) {
        try {
          stdoutText = stdout.toString('utf8');
          if (stdoutText.includes('�') || stdoutText.includes('\ufffd')) {
            const { TextDecoder } = require('util');
            try {
              const decoder = new TextDecoder('shift_jis');
              stdoutText = decoder.decode(stdout);
            } catch (e) {
              stdoutText = stdout.toString('utf8');
            }
          }
        } catch (e) {
          stdoutText = stdout.toString('utf8');
        }
      }
      
      if (stderr) {
        try {
          stderrText = stderr.toString('utf8');
          if (stderrText.includes('�') || stderrText.includes('\ufffd')) {
            const { TextDecoder } = require('util');
            try {
              const decoder = new TextDecoder('shift_jis');
              stderrText = decoder.decode(stderr);
            } catch (e) {
              stderrText = stderr.toString('utf8');
            }
          }
        } catch (e) {
          stderrText = stderr.toString('utf8');
        }
      }
    } else {
      stdoutText = stdout ? stdout.toString('utf8') : '';
      stderrText = stderr ? stderr.toString('utf8') : '';
    }
    
    // 標準出力を専用ファイルに記録
    if (stdoutText) {
      writeStdoutLog(batch.currentStdoutFile, `=== 標準出力 (${new Date().toISOString()}) ===\n`);
      writeStdoutLog(batch.currentStdoutFile, stdoutText);
      writeStdoutLog(batch.currentStdoutFile, `\n=== 標準出力終了 ===\n\n`);
      
      // UIログには要約のみ表示
      const lines = stdoutText.trim().split('\n').length;
      const size = Buffer.byteLength(stdoutText, 'utf8');
      addLog(batch, `標準出力: ${lines}行 (${size}バイト) - 詳細はログファイルを参照`, batch.currentStdoutFile);
      writeBatchLog(batch.currentLogFile, `\n[STDOUT] ${lines}行 (${size}バイト) - ファイル: ${path.basename(batch.currentStdoutFile)}`);
    }
    
    // 標準エラー出力を専用ファイルに記録
    if (stderrText) {
      writeStdoutLog(batch.currentStdoutFile, `=== 標準エラー出力 (${new Date().toISOString()}) ===\n`);
      writeStdoutLog(batch.currentStdoutFile, stderrText);
      writeStdoutLog(batch.currentStdoutFile, `\n=== 標準エラー出力終了 ===\n\n`);
      
      // UIログには要約のみ表示
      const lines = stderrText.trim().split('\n').length;
      const size = Buffer.byteLength(stderrText, 'utf8');
      addLog(batch, `標準エラー: ${lines}行 (${size}バイト) - 詳細はログファイルを参照`, batch.currentStdoutFile);
      writeBatchLog(batch.currentLogFile, `\n[STDERR] ${lines}行 (${size}バイト) - ファイル: ${path.basename(batch.currentStdoutFile)}`);
    }
    
    // 実行結果をログファイルに記録
    if (error) {
      batch.status = 'error';
      writeBatchLog(batch.currentLogFile, `\n[ERROR]`);
      writeBatchLog(batch.currentLogFile, `終了コード: ${error.code || 'unknown'}`);
      writeBatchLog(batch.currentLogFile, `エラーメッセージ: ${error.message}`);
      addLog(batch, `エラー: ${error.message}`);
      handleBatchCompletion(batch, false); // エラー完了
    } else {
      batch.status = 'completed';
      writeBatchLog(batch.currentLogFile, `\n[SUCCESS]`);
      writeBatchLog(batch.currentLogFile, `正常終了 (終了コード: 0)`);
      addLog(batch, `実行完了`);
      handleBatchCompletion(batch, true); // 正常完了
    }
    
    // ログファイル終了マーク
    writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
    
    // 空の標準出力ログファイルをクリーンアップ
    if (batch.currentStdoutFile) {
      cleanupEmptyLogFile(batch.currentStdoutFile);
    }
    
    // ログファイルローテーション
    rotateBatchLogs(batch.id);
  });

  runningProcesses.set(batch.id, childProcess);
}

// エージェントでのリモート実行
function executeOnAgent(batch) {
  const agent = connectedAgents.get(batch.executionAgent);
  
  if (!agent) {
    batch.status = 'error';
    const errorMsg = `エラー: 指定されたエージェント ${batch.executionAgent} が見つかりません`;
    addLog(batch, errorMsg);
    writeBatchLog(batch.currentLogFile, `\n[ERROR] ${errorMsg}`);
    writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
    return;
  }

  if (!isAgentOnline(agent)) {
    batch.status = 'error';
    const errorMsg = `エラー: エージェント ${agent.displayName || agent.name || agent.hostname} がオフラインです`;
    addLog(batch, errorMsg);
    writeBatchLog(batch.currentLogFile, `\n[ERROR] ${errorMsg}`);
    writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
    return;
  }

  // バッチファイルの存在確認を先に実行
  const commandParts = batch.command.trim().split(/\s+/);
  const batchFilePath = commandParts[0];
  
  // ファイル系のコマンドかどうかを判定
  if (batchFilePath && (batchFilePath.includes('.') || batchFilePath.includes('/') || batchFilePath.includes('\\'))) {
    addLog(batch, `ファイル存在確認中: ${batchFilePath}`);
    writeBatchLog(batch.currentLogFile, `\n--- ファイル存在確認 ---`);
    writeBatchLog(batch.currentLogFile, `対象ファイル: ${batchFilePath}`);
    
    const checkRequestId = `check-${batch.id}-${Date.now()}`;
    
    // ファイル存在確認のリクエストを送信
    const checkSuccess = sendToAgent(batch.executionAgent, {
      type: 'check_file',
      requestId: checkRequestId,
      filePath: batchFilePath
    });
    
    if (!checkSuccess) {
      batch.status = 'error';
      const errorMsg = `エラー: エージェントとの通信に失敗しました`;
      addLog(batch, errorMsg);
      writeBatchLog(batch.currentLogFile, `\n[ERROR] ${errorMsg}`);
      writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
      return;
    }
    
    // ファイル存在確認の応答を待つためのタイマー
    const fileCheckTimeout = setTimeout(() => {
      batch.status = 'error';
      const errorMsg = `エラー: ファイル存在確認がタイムアウトしました`;
      addLog(batch, errorMsg);
      writeBatchLog(batch.currentLogFile, `\n[ERROR] ${errorMsg}`);
      writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
    }, 30000); // 30秒でタイムアウト
    
    // 一時的にファイル確認リクエストを保存
    batch._fileCheckRequestId = checkRequestId;
    batch._fileCheckTimeout = fileCheckTimeout;
    batch._fileCheckFilePath = batchFilePath;
    
    return; // ファイル確認の応答を待つため、ここで一旦終了
  }

  // ファイル確認不要の場合、直接実行開始
  executeOnAgentAfterFileCheck(batch);
}

// ファイル確認後のリモート実行
function executeOnAgentAfterFileCheck(batch) {
  const agent = connectedAgents.get(batch.executionAgent);
  
  const jobId = `batch-${batch.id}-${Date.now()}`;
  const startMsg = `リモート実行開始: ${agent.displayName || agent.name || agent.hostname} で実行`;
  addLog(batch, startMsg);
  addLog(batch, `コマンド: ${batch.command}`);
  
  // 標準出力ログファイルを作成
  if (!batch.currentStdoutFile) {
    batch.currentStdoutFile = getStdoutLogFilePath(batch.id, batch.currentExecutionId);
    console.log(`[DEBUG] リモート実行用stdout ログファイル作成: ${batch.currentStdoutFile}`);
  }
  
  // ログファイルにリモート実行開始を記録
  writeBatchLog(batch.currentLogFile, `\n--- リモート実行開始 ---`);
  writeBatchLog(batch.currentLogFile, `エージェント: ${agent.displayName || agent.name || agent.hostname}`);
  writeBatchLog(batch.currentLogFile, `ジョブID: ${jobId}`);

  const success = sendToAgent(batch.executionAgent, {
    type: 'execute',
    jobId,
    command: batch.command,
    timeout: 3600000 // 1時間
  });

  if (success) {
    // リモート実行の場合、jobIdを保存してエージェントからの応答を待つ
    const remoteProcess = { 
      type: 'remote', 
      jobId, 
      agentId: batch.executionAgent,
      startTime: Date.now(),
      timeoutId: null
    };
    
    // 通信タイムアウト設定（5分間実行開始の応答がない場合）
    remoteProcess.timeoutId = setTimeout(() => {
      const process = runningProcesses.get(batch.id);
      if (process && process.jobId === jobId) {
        batch.status = 'error';
        const timeoutMsg = `エラー: エージェントからの応答がタイムアウトしました（5分間応答なし）`;
        const connectionMsg = `エージェント ${agent.displayName || agent.name || agent.hostname} との通信に問題が発生している可能性があります`;
        addLog(batch, timeoutMsg);
        addLog(batch, connectionMsg);
        writeBatchLog(batch.currentLogFile, `\n[TIMEOUT ERROR]`);
        writeBatchLog(batch.currentLogFile, timeoutMsg);
        writeBatchLog(batch.currentLogFile, connectionMsg);
        writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
        // 空の標準出力ログファイルをクリーンアップ
        if (batch.currentStdoutFile) {
          cleanupEmptyLogFile(batch.currentStdoutFile);
        }
        runningProcesses.delete(batch.id);
        rotateBatchLogs(batch.id);
      }
    }, 300000); // 5分
    
    runningProcesses.set(batch.id, remoteProcess);
    addLog(batch, `リモートジョブID: ${jobId}`);
    addLog(batch, `エージェント応答待機中... (タイムアウト: 5分)`);
  } else {
    batch.status = 'error';
    const sendErrorMsg = `エラー: エージェントにコマンド送信できませんでした`;
    const wsErrorMsg = `エージェント ${agent.displayName || agent.name || agent.hostname} のWebSocket接続に問題がある可能性があります`;
    addLog(batch, sendErrorMsg);
    addLog(batch, wsErrorMsg);
    writeBatchLog(batch.currentLogFile, `\n[SEND ERROR]`);
    writeBatchLog(batch.currentLogFile, sendErrorMsg);
    writeBatchLog(batch.currentLogFile, wsErrorMsg);
    
    // エージェントのオンライン状態を再確認
    if (!isAgentOnline(agent)) {
      const offlineMsg = `エージェントがオフラインになっています（最終ハートビート: ${agent.lastHeartbeat}）`;
      addLog(batch, offlineMsg);
      writeBatchLog(batch.currentLogFile, offlineMsg);
    }
    
    writeBatchLog(batch.currentLogFile, `\n=== バッチ実行終了 (${new Date().toISOString()}) ===`);
    // 空の標準出力ログファイルをクリーンアップ
    if (batch.currentStdoutFile) {
      cleanupEmptyLogFile(batch.currentStdoutFile);
    }
    rotateBatchLogs(batch.id);
  }
}

// ログ追加関数
function addLog(batch, message, logFilePath = null) {
  const logEntry = {
    timestamp: new Date().toISOString(),
    message: message,
    logFile: logFilePath ? path.basename(logFilePath) : null
  };
  batch.logs.push(logEntry);
  
  // ログを最新100件に制限
  if (batch.logs.length > 100) {
    batch.logs = batch.logs.slice(-100);
  }
}

// GUIスケジュール設定をcron形式に変換
function convertToGUIToCron(scheduleType, settings) {
  if (!scheduleType || scheduleType === 'manual') {
    return null;
  }

  const { minute = 0, hour = 0, dayOfMonth = '*', month = '*', dayOfWeek = '*' } = settings || {};

  switch (scheduleType) {
    case 'daily':
      return `${minute} ${hour} * * *`;
    
    case 'weekly':
      const weekDay = settings.dayOfWeek || 0;
      return `${minute} ${hour} * * ${weekDay}`;
    
    case 'monthly':
      const monthDay = settings.dayOfMonth || 1;
      return `${minute} ${hour} ${monthDay} * *`;
    
    case 'hourly':
      return `${minute} * * * *`;
    
    case 'interval':
      const intervalMinutes = settings.intervalMinutes || 60;
      return `*/${intervalMinutes} * * * *`;
    
    case 'custom':
      return settings.cronExpression || null;
    
    default:
      return null;
  }
}

// cron形式をGUIスケジュール設定に変換（編集時用）
function convertCronToGUI(cronExpression) {
  if (!cronExpression) {
    return { scheduleType: 'manual', scheduleSettings: {} };
  }

  const parts = cronExpression.split(' ');
  if (parts.length !== 5) {
    return { scheduleType: 'custom', scheduleSettings: { cronExpression } };
  }

  const [minute, hour, dayOfMonth, month, dayOfWeek] = parts;

  // 毎時実行
  if (hour === '*' && dayOfMonth === '*' && month === '*' && dayOfWeek === '*') {
    if (minute.startsWith('*/')) {
      return {
        scheduleType: 'interval',
        scheduleSettings: { intervalMinutes: parseInt(minute.substring(2)) }
      };
    } else {
      return {
        scheduleType: 'hourly',
        scheduleSettings: { minute: parseInt(minute) }
      };
    }
  }

  // 毎日実行
  if (dayOfMonth === '*' && month === '*' && dayOfWeek === '*') {
    return {
      scheduleType: 'daily',
      scheduleSettings: { minute: parseInt(minute), hour: parseInt(hour) }
    };
  }

  // 毎週実行
  if (dayOfMonth === '*' && month === '*' && dayOfWeek !== '*') {
    return {
      scheduleType: 'weekly',
      scheduleSettings: { 
        minute: parseInt(minute), 
        hour: parseInt(hour), 
        dayOfWeek: parseInt(dayOfWeek) 
      }
    };
  }

  // 毎月実行
  if (dayOfMonth !== '*' && month === '*' && dayOfWeek === '*') {
    return {
      scheduleType: 'monthly',
      scheduleSettings: { 
        minute: parseInt(minute), 
        hour: parseInt(hour), 
        dayOfMonth: parseInt(dayOfMonth) 
      }
    };
  }

  // その他はカスタムとして扱う
  return { scheduleType: 'custom', scheduleSettings: { cronExpression } };
}

// スケジュール設定
function setupSchedules() {
  batchJobs.forEach(batch => {
    if (batch.schedule && batch.scheduleEnabled) {
      cron.schedule(batch.schedule, () => {
        if (batch.status !== 'running' && batch.scheduleEnabled) {
          console.log(`スケジュール実行: ${batch.name}`);
          executeBatch(batch);
        }
      });
    }
  });
}

// メインページ
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

// サーバー起動
server.listen(PORT, () => {
  console.log(`バッチ管理サーバーが起動しました: http://localhost:${PORT}`);
  console.log(`WebSocketエンドポイント: ws://localhost:${PORT}/ws/agent`);
  setupSchedules();
  startAgentHealthCheck();
});

// エージェント状態の定期チェック
function startAgentHealthCheck() {
  setInterval(() => {
    checkRunningBatchesWithOfflineAgents();
  }, 60000); // 1分間隔でチェック
}

// オフラインエージェントで実行中のバッチをチェック
function checkRunningBatchesWithOfflineAgents() {
  const currentTime = Date.now();
  const problemBatches = [];
  
  for (const [batchId, process] of runningProcesses) {
    if (process.type === 'remote') {
      const agent = connectedAgents.get(process.agentId);
      const batch = batchJobs.find(b => b.id === batchId);
      
      if (!batch || batch.status !== 'running') continue;
      
      if (!agent) {
        // エージェントが見つからない場合
        problemBatches.push({
          batch,
          process,
          issue: 'agent_not_found',
          agentId: process.agentId
        });
      } else if (!isAgentOnline(agent)) {
        // エージェントがオフラインの場合
        const offlineTime = currentTime - new Date(agent.lastHeartbeat).getTime();
        if (offlineTime > 300000) { // 5分以上オフライン
          problemBatches.push({
            batch,
            process,
            issue: 'agent_offline',
            agent,
            offlineTime: Math.round(offlineTime / 1000)
          });
        }
      }
    }
  }
  
  // 問題のあるバッチをエラー状態にする
  problemBatches.forEach(({ batch, process, issue, agent, agentId, offlineTime }) => {
    batch.status = 'error';
    const elapsedTime = Math.round((currentTime - process.startTime) / 1000);
    
    if (issue === 'agent_not_found') {
      addLog(batch, `エラー: エージェント ${agentId} が見つかりません（削除された可能性があります）`);
    } else if (issue === 'agent_offline') {
      const agentName = agent.displayName || agent.name || agent.hostname;
      addLog(batch, `エラー: エージェント ${agentName} が長時間オフラインです（${offlineTime}秒間応答なし）`);
      addLog(batch, `最終ハートビート: ${agent.lastHeartbeat}`);
    }
    
    addLog(batch, `実行時間: ${elapsedTime}秒経過後にエラー検出`);
    addLog(batch, `ジョブID: ${process.jobId}`);
    addLog(batch, `エージェント通信問題により、バッチ実行を中断しました`);
    
    clearRemoteProcessTimeout(batch.id);
    runningProcesses.delete(batch.id);
    
    console.log(`バッチ ${batch.id} (${batch.name}) - エージェント通信問題によりエラー状態に変更: ${issue}`);
  });
  
  if (problemBatches.length > 0) {
    console.log(`エージェント通信問題により ${problemBatches.length} 件のバッチがエラー状態になりました`);
  }
}