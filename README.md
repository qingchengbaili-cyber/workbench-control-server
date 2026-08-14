# 工作台全权掌控系统 — 部署与注入指南

## 系统概览

本系统由三个核心组件构成，实现 AI Agent 对工作台的**全权实时掌控**：

| 组件 | 文件 | 运行位置 | 作用 |
|------|------|----------|------|
| REST 控制服务器 | `server.py` | 云端 (Render) | 数据中枢、命令队列、SSE 推送、定时调度 |
| 工作台同步引擎 | `workbench-sync-engine.js` | 工作台 HTML 内 | SSE 监听、命令执行、自动上报 |
| 自动化编排器 | `automation-orchestrator.py` | 沙箱环境 | 定时采集/日报/巡检、管道执行 |

---

## 第一步：部署 REST 控制服务器到 Render

### 方式 A：通过 GitHub 部署（推荐）

1. 将 `/workspace/workbench-enhanced/` 目录下的所有文件推送到 GitHub 仓库
2. 登录 [render.com](https://render.com)，创建新 Web Service
3. 连接 GitHub 仓库，Render 会自动检测 `render.yaml`
4. 选择 Free 计划，点击创建
5. 等待部署完成，获得公网地址（如 `https://workbench-control-server.onrender.com`）

### 方式 B：通过 Docker 部署

```bash
cd /workspace/workbench-enhanced
docker build -t workbench-server .
docker run -p 8787:8787 -v $(pwd)/data:/data workbench-server
```

### 方式 C：本地部署（仅测试用）

```bash
cd /workspace/workbench-enhanced
pip install flask flask-cors gunicorn requests
python server.py
# 访问 http://localhost:8787/api/health
```

### 验证部署

```bash
curl https://your-app.onrender.com/api/health
# 应返回 {"ok": true, "service": "workbench-control-server-v3", ...}
```

---

## 第二步：将同步引擎注入工作台 HTML

### 方法 A：在 Trae 中编辑工作台 HTML

1. 在 Trae 中打开你的工作台 Artifact
2. 在 HTML 的 `</body>` 标签之前，添加以下代码：

```html
<!-- 工作台同步引擎 -->
<script>
// ====== 将 workbench-sync-engine.js 的全部内容粘贴到这里 ======
// (复制 workbench-sync-engine.js 文件的全部内容)
</script>

<!-- 初始化同步引擎 -->
<script>
WorkbenchSync.init('https://your-app.onrender.com', {
  syncInterval: 30000,        // 30秒全量同步
  commandPollInterval: 10000, // 10秒命令轮询
  autoSync: true,
  debug: false
});
</script>
```

3. 将 `https://your-app.onrender.com` 替换为你的实际 Render 地址
4. 保存工作台

### 方法 B：通过浏览器控制台临时注入（测试用）

1. 打开工作台页面
2. 按 F12 打开开发者工具
3. 在 Console 中粘贴 `workbench-sync-engine.js` 的全部内容并回车
4. 执行 `WorkbenchSync.init('https://your-app.onrender.com')`

### 方法 C：通过自动化脚本注入

```bash
python3 /data/user/work/workbench_bridge.py config-sync --url https://your-app.onrender.com
```

---

## 第三步：在沙箱中启动自动化编排器

```bash
# 设置环境变量
export REST_SERVER=https://your-app.onrender.com
export MC_PATH=/data/user/work/MediaCrawler

# 前台运行（测试）
python3 /data/user/work/automation-orchestrator.py

# 后台运行（常驻）
nohup python3 /data/user/work/automation-orchestrator.py > /data/user/work/orchestrator.log 2>&1 &
```

---

## 第四步：验证全链路

### 1. 验证 SSE 连接
打开工作台页面，右下角应显示绿色"已连接"指示器。

### 2. 验证命令推送
在终端执行：
```bash
curl -X POST https://your-app.onrender.com/api/commands \
  -H "Content-Type: application/json" \
  -d '{"action":"show_notification","data":{"message":"测试命令推送成功！"}}'
```
工作台页面应弹出通知。

### 3. 验证数据推送
```bash
curl -X POST https://your-app.onrender.com/api/viralLibrary \
  -H "Content-Type: application/json" \
  -d '[{"id":"test1","title":"测试爆款","url":"https://test.com/1","likeCount":50000,"platform":"小红书"}]'
```
工作台的公域爆款库应自动出现新数据。

### 4. 验证采集触发
```bash
curl -X POST https://your-app.onrender.com/api/trigger/collect \
  -H "Content-Type: application/json" \
  -d '{"platform":"xhs","keywords":"认知成长","threshold":20000}'
```

---

## API 速查表

| 端点 | 方法 | 用途 |
|------|------|------|
| `/api/sync` | GET/PUT | 全量数据同步 |
| `/api/sync/merge` | POST | 增量合并同步 |
| `/api/<entity>` | GET/POST | 实体列表/新增 |
| `/api/<entity>/<id>` | PUT/DELETE | 更新/删除单条 |
| `/api/<entity>/clear` | DELETE | 清空实体 |
| `/api/batch` | POST | 批量操作 |
| `/api/sse` | GET | SSE 实时推送 |
| `/api/commands` | GET/POST | 命令队列 |
| `/api/commands/<id>/done` | POST | 命令完成报告 |
| `/api/events/push` | POST | 工作台事件上报 |
| `/api/events` | GET | 事件日志 |
| `/api/trigger/collect` | POST | 触发采集 |
| `/api/trigger/report` | POST | 触发日报 |
| `/api/trigger/inspect` | POST | 触发巡检 |
| `/api/trigger/feishu-doc` | POST | 触发飞书文档 |
| `/api/webhook` | POST | Webhook 接收 |
| `/api/schedule` | GET/PUT | 定时任务管理 |
| `/api/schedule/<name>/run` | POST | 手动触发定时任务 |
| `/api/logs` | GET | 操作日志 |
| `/api/health` | GET | 健康检查 |
| `/api/status` | GET | 系统状态概览 |

---

## 可操作空间说明

### AI Agent 可以做的事情：

**数据层面：**
- 读取/写入/修改/删除工作台任何实体的任何数据
- 批量操作（一次执行多个 CRUD）
- 合并同步（智能去重，不覆盖历史）
- 实时推送数据到工作台（SSE，毫秒级延迟）

**自动化层面：**
- 触发爆款采集管道（MediaCrawler → 筛选 → 推送工作台 + 飞书）
- 触发日报/周报生成
- 触发仓库巡检
- 定时任务管理（开启/关闭/手动触发）
- 执行任意沙箱命令

**命令层面：**
- 推送命令到队列，工作台自动执行
- 支持命令类型：add/update/delete/clear/reload/push/merge/trigger_collect/trigger_report/show_notification/refresh
- 命令有 TTL（自动过期）
- 命令执行结果可追踪

**监控层面：**
- 查看 SSE 连接客户端数
- 查看待执行命令数
- 查看各实体数据量
- 查看操作日志和事件日志
- 查看系统健康状态

---

## 文件清单

```
/workspace/workbench-enhanced/
├── server.py                      # REST 控制服务器 v3
├── workbench-sync-engine.js       # 工作台同步引擎 JS
├── requirements.txt               # Python 依赖
├── Dockerfile                     # Docker 部署
├── render.yaml                    # Render 部署配置
├── gunicorn.conf.py               # Gunicorn 配置
└── README.md                      # 本文件

/data/user/work/
├── workbench-control-server-v3.py # 服务器源码（沙箱版）
├── automation-orchestrator.py     # 自动化编排器
├── workbench_bridge.py            # 浏览器自动化桥接
├── workbench-sync-server.py       # 旧版同步服务器（v1）
└── workbench-control-server.py    # 旧版控制服务器（v2）
```
