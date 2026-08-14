/**
 * 工作台同步引擎 v3
 * 功能：SSE 实时接收 + 命令轮询执行 + 本地变更自动上报 + 同步状态指示器
 *
 * 使用方式（注入工作台 HTML）：
 *   <script src="workbench-sync-engine.js"></script>
 *   <script>WorkbenchSync.init('https://your-server.com');</script>
 *
 * 或内联使用：
 *   <script>
 *     // ... 下面的全部代码 ...
 *     WorkbenchSync.init('https://your-server.com');
 *   </script>
 */
(function (global) {
  'use strict';

  const WORKBENCH_DATA_KEY = 'workbench-data'; // localStorage 中工作台数据的 key
  const SYNC_CONFIG_KEY = 'workbench-sync-config';

  // 默认配置
  const DEFAULT_CONFIG = {
    serverUrl: '',              // REST 服务器地址
    syncInterval: 30000,        // 全量同步间隔（毫秒）
    commandPollInterval: 10000, // 命令轮询间隔（毫秒）
    autoSync: true,             // 是否自动同步
    sseEnabled: true,           // 是否启用 SSE
    debug: false,               // 调试模式
  };

  let config = { ...DEFAULT_CONFIG };
  let sseSource = null;
  let syncTimer = null;
  let commandTimer = null;
  let isSyncing = false;
  let lastSyncTime = 0;
  let localChangeQueue = [];
  let connected = false;

  // ==================== 工具函数 ====================

  function log(...args) {
    if (config.debug) console.log('[SyncEngine]', ...args);
  }

  function getWorkbenchData() {
    try {
      const raw = localStorage.getItem(WORKBENCH_DATA_KEY);
      if (raw) return JSON.parse(raw);
    } catch (e) { }
    return null;
  }

  function setWorkbenchData(data) {
    localStorage.setItem(WORKBENCH_DATA_KEY, JSON.stringify(data));
    // 触发页面更新（如果工作台有监听 storage 事件或自定义事件）
    window.dispatchEvent(new CustomEvent('workbench-data-updated', { detail: data }));
    window.dispatchEvent(new Event('storage'));
  }

  function getEntityList(data, entity) {
    if (!data) return [];
    return data[entity] || [];
  }

  function setEntityList(data, entity, list) {
    if (!data) data = {};
    data[entity] = list;
    return data;
  }

  function mergeByIds(existing, incoming, idFields = ['id', 'note_id', 'url']) {
    const result = [...existing];
    const indexMap = new Map();
    result.forEach((item, i) => {
      for (const field of idFields) {
        if (item[field]) {
          indexMap.set(`${field}:${item[field]}`, i);
          break;
        }
      }
    });
    let added = 0;
    let updated = 0;
    for (const item of incoming) {
      let found = false;
      for (const field of idFields) {
        if (item[field]) {
          const key = `${field}:${item[field]}`;
          if (indexMap.has(key)) {
            const idx = indexMap.get(key);
            result[idx] = { ...result[idx], ...item, updatedAt: new Date().toISOString() };
            updated++;
            found = true;
            break;
          }
        }
      }
      if (!found) {
        result.push({ ...item, importedAt: new Date().toISOString() });
        added++;
      }
    }
    return { list: result, added, updated };
  }

  // ==================== SSE 实时推送 ====================

  function connectSSE() {
    if (!config.sseEnabled || !config.serverUrl) return;
    try {
      if (sseSource) sseSource.close();
      sseSource = new EventSource(`${config.serverUrl}/api/sse`);

      sseSource.onopen = () => {
        connected = true;
        log('SSE 已连接');
        updateIndicator('connected');
      };

      sseSource.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          handleSSEMessage(msg);
        } catch (e) {
          log('SSE 消息解析失败', e);
        }
      };

      sseSource.onerror = () => {
        connected = false;
        log('SSE 连接断开，5 秒后重连');
        updateIndicator('disconnected');
        sseSource.close();
        setTimeout(connectSSE, 5000);
      };
    } catch (e) {
      log('SSE 连接失败', e);
      setTimeout(connectSSE, 10000);
    }
  }

  function handleSSEMessage(msg) {
    log('SSE 消息:', msg.type, msg.data);
    switch (msg.type) {
      case 'connected':
        updateIndicator('connected');
        break;
      case 'heartbeat':
        break;
      case 'entity_update':
        handleEntityUpdate(msg.data);
        break;
      case 'command':
        // 有新命令，立即拉取
        pollCommands();
        break;
      case 'sync':
        // 服务端数据更新，拉取最新
        pullSync();
        break;
      case 'merge':
        pullSync();
        break;
      case 'task_progress':
        showNotification(`任务进度: ${msg.data?.message || ''}`, msg.data?.step);
        break;
      case 'trigger':
        showNotification(`触发任务: ${msg.data?.action || ''}`);
        break;
      case 'notification':
        showNotification(msg.data?.message || '通知');
        break;
      case 'webhook':
        showNotification(`Webhook: ${msg.data?.source} / ${msg.data?.event}`);
        break;
      case 'batch':
        pullSync();
        break;
    }
  }

  function handleEntityUpdate(data) {
    if (!data || !data.entity) return;
    const wbData = getWorkbenchData();
    if (!wbData) return;

    if (data.action === 'add') {
      // 从服务端拉取该实体最新数据
      fetch(`${config.serverUrl}/api/${data.entity}`)
        .then(r => r.json())
        .then(res => {
          if (res.ok !== false && res.data) {
            wbData[data.entity] = res.data;
            wbData.lastSync = new Date().toISOString();
            setWorkbenchData(wbData);
            showNotification(`${data.entity}: 新增 ${data.added || ''} 条数据`);
          }
        })
        .catch(e => log('拉取实体失败', e));
    } else if (data.action === 'update' || data.action === 'delete' || data.action === 'clear') {
      pullSync();
    }
  }

  // ==================== 命令轮询与执行 ====================

  function pollCommands() {
    if (!config.serverUrl) return;
    fetch(`${config.serverUrl}/api/commands`)
      .then(r => r.json())
      .then(res => {
        if (res.commands && res.commands.length > 0) {
          res.commands.forEach(cmd => executeCommand(cmd));
        }
      })
      .catch(e => log('命令轮询失败', e));
  }

  async function executeCommand(cmd) {
    log('执行命令:', cmd.action, cmd.entity, cmd.id);
    let result = { ok: true };
    try {
      const wbData = getWorkbenchData() || {};
      const entity = cmd.entity;
      const data = cmd.data || {};

      switch (cmd.action) {
        case 'add':
        case 'add_topic':
        case 'add_task':
        case 'add_viral': {
          if (entity && entity !== 'viralLibrary') {
            const list = getEntityList(wbData, entity);
            const merged = mergeByIds(list, Array.isArray(data) ? data : [data]);
            setEntityList(wbData, entity, merged.list);
            result.added = merged.added;
          } else {
            const list = getEntityList(wbData, 'viralLibrary');
            const merged = mergeByIds(list, Array.isArray(data) ? data : [data]);
            setEntityList(wbData, 'viralLibrary', merged.list);
            result.added = merged.added;
          }
          break;
        }
        case 'update':
        case 'update_topic':
        case 'update_task': {
          const list = getEntityList(wbData, entity || 'topics');
          const updated = list.map(item => {
            const itemId = item.id || item.note_id;
            if (itemId === cmd.id || itemId === data.id) {
              return { ...item, ...data, updatedAt: new Date().toISOString() };
            }
            return item;
          });
          setEntityList(wbData, entity || 'topics', updated);
          result.updated = true;
          break;
        }
        case 'delete':
        case 'delete_topic':
        case 'delete_task': {
          const list = getEntityList(wbData, entity || 'topics');
          const filtered = list.filter(item => {
            const itemId = item.id || item.note_id;
            return itemId !== cmd.id && itemId !== data.id;
          });
          setEntityList(wbData, entity || 'topics', filtered);
          result.removed = list.length - filtered.length;
          break;
        }
        case 'clear': {
          setEntityList(wbData, entity, []);
          result.cleared = true;
          break;
        }
        case 'reload':
        case 'pull': {
          await pullSync();
          result.pulled = true;
          break;
        }
        case 'push': {
          await pushSync();
          result.pushed = true;
          break;
        }
        case 'set_data': {
          // 直接替换整个工作台数据
          const newData = cmd.data;
          setWorkbenchData(newData);
          result.replaced = true;
          break;
        }
        case 'merge_data': {
          const current = getWorkbenchData() || {};
          for (const [key, value] of Object.entries(cmd.data)) {
            if (Array.isArray(value) && Array.isArray(current[key])) {
              const merged = mergeByIds(current[key], value);
              current[key] = merged.list;
            } else {
              current[key] = value;
            }
          }
          setWorkbenchData(current);
          result.merged = true;
          break;
        }
        case 'trigger_collect': {
          // 通知服务端触发采集
          fetch(`${config.serverUrl}/api/trigger/collect`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(data)
          });
          result.triggered = true;
          break;
        }
        case 'trigger_report': {
          fetch(`${config.serverUrl}/api/trigger/report`, {
            method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}'
          });
          result.triggered = true;
          break;
        }
        case 'show_notification': {
          showNotification(data.message || '通知', data.type);
          break;
        }
        case 'refresh': {
          window.location.reload();
          break;
        }
        default: {
          log('未知命令:', cmd.action);
          result.ok = false;
          result.error = `未知命令: ${cmd.action}`;
        }
      }

      // 保存数据
      if (cmd.action !== 'pull' && cmd.action !== 'reload' && cmd.action !== 'refresh') {
        wbData.lastSync = new Date().toISOString();
        setWorkbenchData(wbData);
      }

    } catch (e) {
      result = { ok: false, error: e.message };
      log('命令执行失败:', e);
    }

    // 报告执行结果
    try {
      await fetch(`${config.serverUrl}/api/commands/${cmd.id}/done`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(result)
      });
    } catch (e) {
      log('报告命令结果失败', e);
    }

    showNotification(`命令已执行: ${cmd.action}${result.added ? ` (+${result.added})` : ''}`);
  }

  // ==================== 同步逻辑 ====================

  async function pullSync() {
    if (!config.serverUrl || isSyncing) return;
    isSyncing = true;
    try {
      const res = await fetch(`${config.serverUrl}/api/sync`);
      const serverData = await res.json();

      const localData = getWorkbenchData() || {};
      // 智能合并：服务端有的覆盖本地，本地有的上报
      const merged = { ...localData };
      for (const key of Object.keys(serverData)) {
        if (Array.isArray(serverData[key]) && Array.isArray(merged[key])) {
          const result = mergeByIds(merged[key], serverData[key]);
          merged[key] = result.list;
        } else if (key !== 'lastSync' && key !== 'metadata') {
          if (JSON.stringify(serverData[key]) !== JSON.stringify(merged[key])) {
            merged[key] = serverData[key];
          }
        }
      }
      merged.lastSync = new Date().toISOString();
      setWorkbenchData(merged);
      lastSyncTime = Date.now();
      updateIndicator('synced');
      log('拉取同步完成');
    } catch (e) {
      log('拉取同步失败', e);
      updateIndicator('error');
    } finally {
      isSyncing = false;
    }
  }

  async function pushSync() {
    if (!config.serverUrl || isSyncing) return;
    isSyncing = true;
    try {
      const localData = getWorkbenchData();
      if (!localData) return;
      localData.lastSync = new Date().toISOString();
      const res = await fetch(`${config.serverUrl}/api/sync`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(localData)
      });
      const result = await res.json();
      lastSyncTime = Date.now();
      updateIndicator('synced');
      log('推送同步完成', result.message);
    } catch (e) {
      log('推送同步失败', e);
      updateIndicator('error');
    } finally {
      isSyncing = false;
    }
  }

  async function mergeSync() {
    if (!config.serverUrl || isSyncing) return;
    isSyncing = true;
    try {
      const localData = getWorkbenchData();
      if (!localData) return;
      const res = await fetch(`${config.serverUrl}/api/sync/merge`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(localData)
      });
      const result = await res.json();
      log('合并同步完成, merged:', result.merged);
      // 合并后再拉取一次
      await pullSync();
    } catch (e) {
      log('合并同步失败', e);
    } finally {
      isSyncing = false;
    }
  }

  function reportLocalChange(entity, items) {
    if (!config.serverUrl) return;
    localChangeQueue.push({ entity, items, timestamp: Date.now() });
  }

  async function flushLocalChanges() {
    if (!config.serverUrl || localChangeQueue.length === 0) return;
    const changes = [...localChangeQueue];
    localChangeQueue = [];
    for (const change of changes) {
      try {
        await fetch(`${config.serverUrl}/api/events/push`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            type: 'local_change',
            entity: change.entity,
            items: change.items
          })
        });
      } catch (e) {
        log('上报本地变更失败', e);
        // 重新放回队列
        localChangeQueue.push(change);
      }
    }
  }

  // ==================== 定时任务 ====================

  function startTimers() {
    stopTimers();
    // 全量同步定时器
    if (config.autoSync) {
      syncTimer = setInterval(async () => {
        await mergeSync();
        await flushLocalChanges();
      }, config.syncInterval);
    }
    // 命令轮询定时器
    commandTimer = setInterval(pollCommands, config.commandPollInterval);
    log('定时器已启动: sync=%dms, command=%dms', config.syncInterval, config.commandPollInterval);
  }

  function stopTimers() {
    if (syncTimer) { clearInterval(syncTimer); syncTimer = null; }
    if (commandTimer) { clearInterval(commandTimer); commandTimer = null; }
  }

  // ==================== UI 指示器 ====================

  function createIndicator() {
    if (document.getElementById('sync-indicator')) return;
    const indicator = document.createElement('div');
    indicator.id = 'sync-indicator';
    indicator.style.cssText = `
      position: fixed; bottom: 16px; right: 16px; z-index: 99999;
      display: flex; align-items: center; gap: 6px;
      padding: 6px 14px; border-radius: 20px;
      font-size: 12px; font-family: -apple-system, sans-serif;
      background: rgba(100, 116, 139, 0.9); color: white;
      box-shadow: 0 2px 12px rgba(0,0,0,0.15);
      cursor: pointer; transition: all 0.3s;
      backdrop-filter: blur(8px);
    `;
    indicator.innerHTML = '<span class="sync-dot" style="width:8px;height:8px;border-radius:50%;background:#fbbf24;display:inline-block;"></span><span class="sync-text">未连接</span>';
    indicator.onclick = () => {
      const cfg = getSyncConfig();
      const url = prompt('REST 服务器地址:', cfg.serverUrl || 'https://your-app.onrender.com');
      if (url !== null) {
        saveSyncConfig({ serverUrl: url });
        config.serverUrl = url;
        connectSSE();
        startTimers();
        mergeSync();
      }
    };
    document.body.appendChild(indicator);
  }

  function updateIndicator(state) {
    const indicator = document.getElementById('sync-indicator');
    if (!indicator) return;
    const dot = indicator.querySelector('.sync-dot');
    const text = indicator.querySelector('.sync-text');
    const states = {
      connected: { color: '#22c55e', text: '已连接' },
      synced: { color: '#22c55e', text: '已同步' },
      syncing: { color: '#3b82f6', text: '同步中...' },
      disconnected: { color: '#ef4444', text: '已断开' },
      error: { color: '#ef4444', text: '同步错误' },
      pending: { color: '#fbbf24', text: '未连接' }
    };
    const s = states[state] || states.pending;
    if (dot) dot.style.background = s.color;
    if (text) text.textContent = s.text;
    indicator.style.background = `rgba(${state === 'connected' || state === 'synced' ? '34, 197, 94' : state === 'error' || state === 'disconnected' ? '239, 68, 68' : '100, 116, 139'}, 0.9)`;
  }

  function showNotification(message, type) {
    const notif = document.createElement('div');
    notif.style.cssText = `
      position: fixed; top: 16px; right: 16px; z-index: 99999;
      padding: 10px 18px; border-radius: 8px;
      font-size: 13px; font-family: -apple-system, sans-serif;
      background: ${type === 'error' ? '#ef4444' : type === 'done' ? '#22c55e' : '#3b82f6'};
      color: white; box-shadow: 0 4px 16px rgba(0,0,0,0.2);
      animation: slideIn 0.3s ease; max-width: 360px; word-break: break-word;
    `;
    notif.textContent = message;
    document.body.appendChild(notif);
    setTimeout(() => {
      notif.style.opacity = '0';
      notif.style.transition = 'opacity 0.3s';
      setTimeout(() => notif.remove(), 300);
    }, 4000);
  }

  // 添加动画样式
  function injectStyles() {
    if (document.getElementById('sync-engine-styles')) return;
    const style = document.createElement('style');
    style.id = 'sync-engine-styles';
    style.textContent = `
      @keyframes slideIn { from { transform: translateX(100%); opacity: 0; } to { transform: translateX(0); opacity: 1; } }
    `;
    document.head.appendChild(style);
  }

  // ==================== 配置管理 ====================

  function getSyncConfig() {
    try {
      const raw = localStorage.getItem(SYNC_CONFIG_KEY);
      if (raw) return { ...DEFAULT_CONFIG, ...JSON.parse(raw) };
    } catch (e) { }
    return { ...DEFAULT_CONFIG };
  }

  function saveSyncConfig(cfg) {
    const current = getSyncConfig();
    const merged = { ...current, ...cfg };
    localStorage.setItem(SYNC_CONFIG_KEY, JSON.stringify(merged));
    config = merged;
  }

  // ==================== 监听本地变更 ====================

  function watchLocalChanges() {
    // 监听 localStorage 变更
    window.addEventListener('storage', (e) => {
      if (e.key === WORKBENCH_DATA_KEY && e.newValue) {
        log('检测到本地数据变更');
        // 延迟上报，避免频繁请求
        clearTimeout(window._syncChangeTimer);
        window._syncChangeTimer = setTimeout(() => {
          flushLocalChanges();
        }, 2000);
      }
    });

    // 监听自定义事件（工作台内部代码触发）
    window.addEventListener('workbench-data-updated', (e) => {
      log('工作台数据已更新');
      clearTimeout(window._syncChangeTimer);
      window._syncChangeTimer = setTimeout(() => {
        mergeSync();
      }, 2000);
    });
  }

  // ==================== 公开 API ====================

  const WorkbenchSync = {
    /**
     * 初始化同步引擎
     * @param {string} serverUrl - REST 服务器地址
     * @param {object} options - 可选配置
     */
    init(serverUrl, options = {}) {
      config = { ...DEFAULT_CONFIG, ...options };
      if (serverUrl) config.serverUrl = serverUrl;
      // 从 localStorage 恢复配置
      const saved = getSyncConfig();
      if (saved.serverUrl && !serverUrl) config.serverUrl = saved.serverUrl;
      saveSyncConfig(config);

      injectStyles();
      createIndicator();
      watchLocalChanges();

      if (config.serverUrl) {
        updateIndicator('pending');
        connectSSE();
        startTimers();
        // 初始同步
        setTimeout(() => mergeSync(), 1000);
        log('同步引擎已启动，服务器:', config.serverUrl);
      } else {
        updateIndicator('pending');
        log('未配置服务器地址，点击右下角指示器配置');
      }
    },

    // 手动操作
    pull: pullSync,
    push: pushSync,
    merge: mergeSync,
    pollCommands,
    connectSSE,
    disconnectSSE: () => { if (sseSource) sseSource.close(); },

    // 配置
    config: (cfg) => { saveSyncConfig(cfg); },
    getConfig: getSyncConfig,

    // 状态
    isConnected: () => connected,
    getLastSync: () => lastSyncTime,

    // 发送命令到服务端（让其他客户端执行）
    sendCommand: async (action, entity, data) => {
      if (!config.serverUrl) return;
      return fetch(`${config.serverUrl}/api/commands`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ action, entity, data })
      }).then(r => r.json());
    },

    // 触发自动化
    triggerCollect: (platform, keywords, threshold) => {
      return fetch(`${config.serverUrl}/api/trigger/collect`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ platform, keywords, threshold })
      }).then(r => r.json());
    },
    triggerReport: () => {
      return fetch(`${config.serverUrl}/api/trigger/report`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}'
      }).then(r => r.json());
    },

    // 停止
    destroy() {
      stopTimers();
      if (sseSource) sseSource.close();
      const indicator = document.getElementById('sync-indicator');
      if (indicator) indicator.remove();
    }
  };

  global.WorkbenchSync = WorkbenchSync;
})(window);
