#!/usr/bin/env python3
"""
工作台全权控制 REST 服务器 v3
- SSE 实时推送通道 (/api/sse)
- 命令队列 (AI → 工作台) (/api/commands)
- 事件上报 (工作台 → AI) (/api/events/push)
- 全实体 CRUD (/api/<entity>)
- 双向同步 (/api/sync)
- 内置定时调度器 (APScheduler)
- 自动化管道触发 (/api/trigger/*)
- Webhook 接收 (/api/webhook)
- 完整日志 (/api/logs)
- 系统状态 (/api/status, /api/health)
"""

from flask import Flask, request, jsonify, Response
from flask_cors import CORS
import json
import os
import subprocess
import threading
import time
import queue
import uuid
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any
import collections

app = Flask(__name__)
CORS(app, resources={r"/*": {"origins": "*"}}, supports_credentials=True)

BEIJING_TZ = timezone(timedelta(hours=8))
DATA_FILE = Path(os.environ.get("DATA_FILE", str(Path(__file__).parent / "workbench_data.json")))
LOG_FILE = Path(os.environ.get("LOG_FILE", str(Path(__file__).parent / "automation_log.jsonl")))
COMMANDS_FILE = Path(os.environ.get("COMMANDS_FILE", str(Path(__file__).parent / "command_queue.json")))
EVENTS_FILE = Path(os.environ.get("EVENTS_FILE", str(Path(__file__).parent / "event_log.jsonl")))

# MediaCrawler / 筛选器路径
MC_PATH = Path(os.environ.get("MC_PATH", "/data/user/work/MediaCrawler"))
VIRAL_FILTER = Path(os.environ.get("VIRAL_FILTER", "/workspace/viral-content-skill/skills/viral-content-lark-report/scripts/viral_filter.py"))
CONVERT_SCRIPT = MC_PATH / "convert_to_viral_input.py"

# ==================== 工作台数据结构 ====================

ENTITIES = [
    "topics", "tasks", "reports", "viralLibrary", "creators",
    "assets", "dailyRecords", "knowledgeCards", "methods", "activities",
    "aiReplies", "collabLeads", "pricingNotes", "library", "videoLibrary",
    "dataBoard", "collections", "works", "notes", "schedules"
]

INITIAL_STATE = {
    "version": "3.0",
    "lastSync": "",
    **{entity: [] for entity in ENTITIES},
    "progress": {},
    "settings": {
        "syncInterval": 30,
        "autoSync": True,
        "commandPollInterval": 10
    },
    "metadata": {
        "createdAt": datetime.now(BEIJING_TZ).isoformat(),
        "createdBy": "workbench-control-server-v3",
        "serverVersion": "3.0"
    }
}

# ==================== SSE 客户端管理 ====================

sse_clients: list[queue.Queue] = []
sse_lock = threading.Lock()

def sse_notify(event_type: str, data: Any):
    """向所有 SSE 客户端推送事件"""
    message = json.dumps({
        "type": event_type,
        "data": data,
        "timestamp": datetime.now(BEIJING_TZ).isoformat()
    }, ensure_ascii=False)
    with sse_lock:
        dead = []
        for i, q in enumerate(sse_clients):
            try:
                q.put_nowait(message)
            except queue.Full:
                dead.append(i)
        for i in reversed(dead):
            sse_clients.pop(i)

# ==================== 数据持久化 ====================

def load_state() -> dict:
    if DATA_FILE.exists():
        try:
            return json.loads(DATA_FILE.read_text(encoding="utf-8"))
        except:
            pass
    return json.loads(json.dumps(INITIAL_STATE))  # deep copy

def save_state(state: dict) -> None:
    state["lastSync"] = datetime.now(BEIJING_TZ).isoformat()
    DATA_FILE.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")

def log_action(action: str, detail: str, status: str = "ok") -> None:
    entry = {
        "timestamp": datetime.now(BEIJING_TZ).isoformat(),
        "action": action,
        "detail": detail,
        "status": status
    }
    with LOG_FILE.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")

def log_event(event_type: str, data: Any) -> None:
    entry = {
        "timestamp": datetime.now(BEIJING_TZ).isoformat(),
        "type": event_type,
        "data": data
    }
    with EVENTS_FILE.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False) + "\n")

# ==================== 命令队列 ====================

def load_commands() -> list:
    if COMMANDS_FILE.exists():
        try:
            return json.loads(COMMANDS_FILE.read_text(encoding="utf-8"))
        except:
            pass
    return []

def save_commands(commands: list) -> None:
    COMMANDS_FILE.write_text(json.dumps(commands, ensure_ascii=False, indent=2), encoding="utf-8")

# ==================== SSE 端点 ====================

@app.route("/api/sse")
def sse_stream():
    """SSE 实时推送通道 — 工作台长连接监听"""
    q = queue.Queue(maxsize=100)
    with sse_lock:
        sse_clients.append(q)

    def generate():
        # 发送初始连接确认
        yield f"data: {json.dumps({'type': 'connected', 'timestamp': datetime.now(BEIJING_TZ).isoformat()}, ensure_ascii=False)}\n\n"
        try:
            while True:
                try:
                    message = q.get(timeout=30)
                    yield f"data: {message}\n\n"
                except queue.Empty:
                    # 发送心跳
                    yield f"data: {json.dumps({'type': 'heartbeat', 'timestamp': datetime.now(BEIJING_TZ).isoformat()}, ensure_ascii=False)}\n\n"
        except GeneratorExit:
            pass
        finally:
            with sse_lock:
                if q in sse_clients:
                    sse_clients.remove(q)

    return Response(generate(), mimetype="text/event-stream", headers={
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "Connection": "keep-alive"
    })

# ==================== 命令队列端点 ====================

@app.route("/api/commands", methods=["GET"])
def get_commands():
    """工作台拉取待执行命令"""
    commands = load_commands()
    pending = [c for c in commands if c.get("status") == "pending"]
    return jsonify({"commands": pending, "count": len(pending)})

@app.route("/api/commands", methods=["POST"])
def push_command():
    """AI 推送命令到队列"""
    cmd = request.get_json(force=True)
    command = {
        "id": cmd.get("id", str(uuid.uuid4())[:8]),
        "action": cmd.get("action", ""),       # add_topic, update_topic, delete_topic, trigger_collect, etc.
        "entity": cmd.get("entity", ""),        # topics, tasks, viralLibrary, etc.
        "data": cmd.get("data", {}),
        "status": "pending",
        "createdAt": datetime.now(BEIJING_TZ).isoformat(),
        "ttl": cmd.get("ttl", 300)             # 命令有效期（秒）
    }
    commands = load_commands()
    commands.append(command)
    save_commands(commands)

    # SSE 通知工作台有新命令
    sse_notify("command", command)
    log_action("command_push", f"action={command['action']}, entity={command['entity']}")
    return jsonify({"ok": True, "command": command})

@app.route("/api/commands/<command_id>/done", methods=["POST"])
def command_done(command_id: str):
    """工作台报告命令执行完成"""
    result = request.get_json(force=True) or {}
    commands = load_commands()
    for c in commands:
        if c["id"] == command_id:
            c["status"] = "done"
            c["result"] = result
            c["completedAt"] = datetime.now(BEIJING_TZ).isoformat()
            break
    save_commands(commands)
    log_action("command_done", f"id={command_id}, result={json.dumps(result, ensure_ascii=False)[:200]}")
    return jsonify({"ok": True})

@app.route("/api/commands/<command_id>/failed", methods=["POST"])
def command_failed(command_id: str):
    """工作台报告命令执行失败"""
    error = request.get_json(force=True) or {}
    commands = load_commands()
    for c in commands:
        if c["id"] == command_id:
            c["status"] = "failed"
            c["error"] = error
            c["completedAt"] = datetime.now(BEIJING_TZ).isoformat()
            break
    save_commands(commands)
    log_action("command_failed", f"id={command_id}, error={json.dumps(error, ensure_ascii=False)[:200]}", "error")
    return jsonify({"ok": True})

@app.route("/api/commands/cleanup", methods=["POST"])
def cleanup_commands():
    """清理已完成/过期的命令"""
    commands = load_commands()
    now = datetime.now(BEIJING_TZ)
    cleaned = []
    for c in commands:
        if c.get("status") == "pending":
            created = datetime.fromisoformat(c.get("createdAt", now.isoformat()))
            ttl = c.get("ttl", 300)
            if (now - created).total_seconds() > ttl:
                c["status"] = "expired"
                cleaned.append(c["id"])
        # 保留 done/failed 的命令 24 小时
        if c.get("status") in ("done", "failed"):
            completed = datetime.fromisoformat(c.get("completedAt", now.isoformat()))
            if (now - completed).total_seconds() > 86400:
                cleaned.append(c["id"])
                continue
    commands = [c for c in commands if c["id"] not in cleaned]
    save_commands(commands)
    return jsonify({"ok": True, "cleaned": len(cleaned)})

# ==================== 事件上报端点 ====================

@app.route("/api/events/push", methods=["POST"])
def push_event():
    """工作台上报本地变更事件"""
    event = request.get_json(force=True)
    event["receivedAt"] = datetime.now(BEIJING_TZ).isoformat()
    log_event(event.get("type", "unknown"), event)

    # 根据事件类型处理
    event_type = event.get("type", "")
    if event_type == "local_change":
        # 工作台本地数据变更，合并到服务端
        entity = event.get("entity", "")
        items = event.get("items", [])
        if entity in ENTITIES and items:
            state = load_state()
            existing_ids = {v.get("id", v.get("note_id", "")) for v in state.get(entity, []) if isinstance(v, dict)}
            for item in items:
                item_id = item.get("id", item.get("note_id", ""))
                if item_id and item_id not in existing_ids:
                    item["importedAt"] = datetime.now(BEIJING_TZ).isoformat()
                    state.setdefault(entity, []).append(item)
                    existing_ids.add(item_id)
            save_state(state)

    # SSE 广播给其他监听者
    sse_notify(event_type, event)
    return jsonify({"ok": True, "received": True})

@app.route("/api/events", methods=["GET"])
def get_events():
    """获取事件日志"""
    limit = int(request.args.get("limit", 50))
    events = []
    if EVENTS_FILE.exists():
        lines = EVENTS_FILE.read_text(encoding="utf-8").strip().split("\n")
        for line in lines[-limit:]:
            try:
                events.append(json.loads(line))
            except:
                pass
    return jsonify({"events": events, "count": len(events)})

# ==================== 双向同步接口 ====================

@app.route("/api/sync", methods=["GET"])
def get_sync():
    """工作台拉取全部数据"""
    state = load_state()
    return jsonify(state)

@app.route("/api/sync", methods=["PUT", "POST"])
def put_sync():
    """工作台推送全部数据"""
    data = request.get_json(force=True)
    save_state(data)
    log_action("sync", "工作台推送数据")
    # SSE 通知其他客户端
    sse_notify("sync", {"lastSync": data.get("lastSync", "")})
    return jsonify({"ok": True, "message": "数据已同步", "lastSync": data.get("lastSync", "")})

@app.route("/api/sync/merge", methods=["POST"])
def merge_sync():
    """合并同步：工作台推送增量数据，服务端智能合并"""
    payload = request.get_json(force=True)
    state = load_state()
    merged_count = 0

    for entity in ENTITIES:
        if entity in payload:
            incoming = payload[entity]
            if not isinstance(incoming, list):
                continue
            existing = state.get(entity, [])
            existing_ids = {v.get("id", v.get("note_id", "")) for v in existing if isinstance(v, dict)}
            for item in incoming:
                if not isinstance(item, dict):
                    continue
                item_id = item.get("id", item.get("note_id", ""))
                if item_id and item_id not in existing_ids:
                    item["importedAt"] = datetime.now(BEIJING_TZ).isoformat()
                    existing.append(item)
                    existing_ids.add(item_id)
                    merged_count += 1
                elif item_id:
                    # 更新已有条目
                    for i, e in enumerate(existing):
                        if isinstance(e, dict) and (e.get("id") == item_id or e.get("note_id") == item_id):
                            e.update(item)
                            e["updatedAt"] = datetime.now(BEIJING_TZ).isoformat()
                            existing[i] = e
                            merged_count += 1
                            break
            state[entity] = existing

    save_state(state)
    sse_notify("merge", {"merged": merged_count})
    return jsonify({"ok": True, "merged": merged_count, "lastSync": state["lastSync"]})

# ==================== 全实体 CRUD ====================

@app.route("/api/<entity>", methods=["GET"])
def list_entity(entity: str):
    if entity not in ENTITIES:
        return jsonify({"ok": False, "error": f"未知实体类型: {entity}, 可用: {ENTITIES}"}), 400
    state = load_state()
    data = state.get(entity, [])
    # 支持查询参数过滤
    filters = request.args.to_dict()
    if filters:
        filtered = []
        for item in data:
            if not isinstance(item, dict):
                continue
            match = True
            for k, v in filters.items():
                if str(item.get(k, "")) != v:
                    match = False
                    break
            if match:
                filtered.append(item)
        data = filtered
    return jsonify({"entity": entity, "data": data, "count": len(data)})

@app.route("/api/<entity>", methods=["POST"])
def add_entity(entity: str):
    if entity not in ENTITIES:
        return jsonify({"ok": False, "error": f"未知实体类型: {entity}"}), 400
    items = request.get_json(force=True)
    if not isinstance(items, list):
        items = [items]
    state = load_state()
    if entity not in state:
        state[entity] = []
    existing_urls = {v.get("url", "") for v in state[entity] if isinstance(v, dict)}
    existing_ids = {v.get("id", v.get("note_id", "")) for v in state[entity] if isinstance(v, dict)}
    added = 0
    skipped = 0
    for item in items:
        if not isinstance(item, dict):
            continue
        item_url = item.get("url", "")
        item_id = item.get("id", item.get("note_id", ""))
        if item_url and item_url in existing_urls:
            skipped += 1
            continue
        if item_id and item_id in existing_ids:
            skipped += 1
            continue
        if not item_id:
            item["id"] = str(uuid.uuid4())[:8]
        item["importedAt"] = datetime.now(BEIJING_TZ).isoformat()
        state[entity].append(item)
        added += 1
    save_state(state)
    # SSE 推送 + 命令通知工作台刷新
    sse_notify("entity_update", {"entity": entity, "action": "add", "added": added})
    log_action("add", f"向 {entity} 添加 {added} 条（跳过 {skipped} 条重复）")
    return jsonify({"ok": True, "entity": entity, "added": added, "skipped": skipped, "total": len(state[entity])})

@app.route("/api/<entity>/<item_id>", methods=["PUT"])
def update_entity(entity: str, item_id: str):
    if entity not in ENTITIES:
        return jsonify({"ok": False, "error": f"未知实体类型: {entity}"}), 400
    update_data = request.get_json(force=True)
    state = load_state()
    if entity not in state:
        state[entity] = []
    found = False
    for i, item in enumerate(state[entity]):
        if isinstance(item, dict) and (item.get("id") == item_id or item.get("note_id") == item_id):
            item.update(update_data)
            item["updatedAt"] = datetime.now(BEIJING_TZ).isoformat()
            state[entity][i] = item
            found = True
            break
    if not found:
        return jsonify({"ok": False, "error": "未找到指定条目"}), 404
    save_state(state)
    sse_notify("entity_update", {"entity": entity, "action": "update", "id": item_id})
    log_action("update", f"更新 {entity}/{item_id}")
    return jsonify({"ok": True, "message": "已更新"})

@app.route("/api/<entity>/<item_id>", methods=["DELETE"])
def delete_entity(entity: str, item_id: str):
    if entity not in ENTITIES:
        return jsonify({"ok": False, "error": f"未知实体类型: {entity}"}), 400
    state = load_state()
    if entity not in state:
        state[entity] = []
    original_len = len(state[entity])
    state[entity] = [
        item for item in state[entity]
        if not (isinstance(item, dict) and (item.get("id") == item_id or item.get("note_id") == item_id))
    ]
    removed = original_len - len(state[entity])
    save_state(state)
    sse_notify("entity_update", {"entity": entity, "action": "delete", "id": item_id})
    log_action("delete", f"从 {entity} 删除 {removed} 条")
    return jsonify({"ok": True, "removed": removed})

@app.route("/api/<entity>/clear", methods=["DELETE"])
def clear_entity(entity: str):
    """清空某类实体的全部数据"""
    if entity not in ENTITIES:
        return jsonify({"ok": False, "error": f"未知实体类型: {entity}"}), 400
    state = load_state()
    removed = len(state.get(entity, []))
    state[entity] = []
    save_state(state)
    sse_notify("entity_update", {"entity": entity, "action": "clear"})
    log_action("clear", f"清空 {entity}，删除 {removed} 条")
    return jsonify({"ok": True, "removed": removed})

# ==================== 批量操作 ====================

@app.route("/api/batch", methods=["POST"])
def batch_operation():
    """批量操作：一次性执行多个 CRUD"""
    operations = request.get_json(force=True)
    if not isinstance(operations, list):
        operations = [operations]
    state = load_state()
    results = []
    for op in operations:
        action = op.get("action", "")
        entity = op.get("entity", "")
        data = op.get("data", {})
        if entity not in ENTITIES:
            results.append({"ok": False, "error": f"未知实体: {entity}"})
            continue
        if action == "add":
            if entity not in state:
                state[entity] = []
            if not data.get("id"):
                data["id"] = str(uuid.uuid4())[:8]
            data["importedAt"] = datetime.now(BEIJING_TZ).isoformat()
            state[entity].append(data)
            results.append({"ok": True, "action": "add", "id": data["id"]})
        elif action == "update":
            item_id = op.get("id", data.get("id", ""))
            for i, item in enumerate(state.get(entity, [])):
                if isinstance(item, dict) and item.get("id") == item_id:
                    item.update(data)
                    item["updatedAt"] = datetime.now(BEIJING_TZ).isoformat()
                    state[entity][i] = item
                    results.append({"ok": True, "action": "update", "id": item_id})
                    break
            else:
                results.append({"ok": False, "error": "未找到"})
        elif action == "delete":
            item_id = op.get("id", "")
            state[entity] = [i for i in state.get(entity, []) if not (isinstance(i, dict) and i.get("id") == item_id)]
            results.append({"ok": True, "action": "delete", "id": item_id})
    save_state(state)
    sse_notify("batch", {"count": len(results)})
    log_action("batch", f"批量操作 {len(results)} 条")
    return jsonify({"ok": True, "results": results, "count": len(results)})

# ==================== 自动化触发端点 ====================

@app.route("/api/trigger/collect", methods=["POST"])
def trigger_collect():
    params = request.get_json(force=True) or {}
    platform = params.get("platform", "xhs")
    keywords = params.get("keywords", "")
    threshold = params.get("threshold", 20000 if platform == "xhs" else 100000)
    if not keywords:
        return jsonify({"ok": False, "error": "请提供 keywords 参数"}), 400
    task_id = str(uuid.uuid4())[:8]
    thread = threading.Thread(target=run_collection_pipeline, args=(platform, keywords, threshold, task_id), daemon=True)
    thread.start()
    sse_notify("trigger", {"action": "collect", "platform": platform, "keywords": keywords, "taskId": task_id})
    return jsonify({"ok": True, "taskId": task_id, "message": f"采集任务已启动: platform={platform}, keywords={keywords}", "threshold": threshold})

@app.route("/api/trigger/report", methods=["POST"])
def trigger_report():
    task_id = str(uuid.uuid4())[:8]
    thread = threading.Thread(target=run_report_generation, args=(task_id,), daemon=True)
    thread.start()
    sse_notify("trigger", {"action": "report", "taskId": task_id})
    return jsonify({"ok": True, "taskId": task_id, "message": "日报生成任务已启动"})

@app.route("/api/trigger/inspect", methods=["POST"])
def trigger_inspect():
    task_id = str(uuid.uuid4())[:8]
    thread = threading.Thread(target=run_inspection, args=(task_id,), daemon=True)
    thread.start()
    sse_notify("trigger", {"action": "inspect", "taskId": task_id})
    return jsonify({"ok": True, "taskId": task_id, "message": "巡检任务已启动"})

@app.route("/api/trigger/feishu-doc", methods=["POST"])
def trigger_feishu_doc():
    """触发飞书文档创建"""
    params = request.get_json(force=True) or {}
    title = params.get("title", f"爆款内容报告 {datetime.now(BEIJING_TZ).strftime('%Y-%m-%d')}")
    content = params.get("content", "")
    task_id = str(uuid.uuid4())[:8]
    thread = threading.Thread(target=run_feishu_doc, args=(title, content, task_id), daemon=True)
    thread.start()
    return jsonify({"ok": True, "taskId": task_id, "message": f"飞书文档创建中: {title}"})

# ==================== 自动化执行函数 ====================

def run_collection_pipeline(platform: str, keywords: str, threshold: int, task_id: str):
    try:
        log_action("collect_start", f"taskId={task_id}, platform={platform}, keywords={keywords}")
        sse_notify("task_progress", {"taskId": task_id, "step": "start", "message": "开始采集"})

        # Step 1: 修改配置
        config_path = MC_PATH / "config" / "base_config.py"
        if config_path.exists():
            config_text = config_path.read_text(encoding="utf-8")
            import re
            config_text = re.sub(r'PLATFORM = ".*?"', f'PLATFORM = "{platform}"', config_text)
            config_text = re.sub(r'KEYWORDS = ".*?"', f'KEYWORDS = "{keywords}"', config_text)
            config_path.write_text(config_text, encoding="utf-8")

        sse_notify("task_progress", {"taskId": task_id, "step": "crawl", "message": "MediaCrawler 运行中..."})

        # Step 2: 运行采集
        result = subprocess.run(
            ["python3", "main.py", "--platform", platform, "--lt", "cookie", "--type", "search"],
            cwd=str(MC_PATH), capture_output=True, text=True, timeout=300
        )
        if result.returncode != 0:
            log_action("collect_error", f"MediaCrawler 失败: {result.stderr[:500]}", "error")
            sse_notify("task_progress", {"taskId": task_id, "step": "error", "message": result.stderr[:200]})
            return

        # Step 3: 找到输出 CSV
        csv_dir = MC_PATH / "data" / platform / "csv"
        csv_files = sorted(csv_dir.glob("*.csv"), key=lambda p: p.stat().st_mtime, reverse=True) if csv_dir.exists() else []
        if not csv_files:
            log_action("collect_error", "未找到 CSV", "error")
            sse_notify("task_progress", {"taskId": task_id, "step": "error", "message": "未找到输出文件"})
            return

        latest_csv = csv_files[0]
        sse_notify("task_progress", {"taskId": task_id, "step": "filter", "message": "筛选爆款中..."})

        # Step 4: 读取并筛选
        import csv as csv_module
        viral_items = []
        with latest_csv.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv_module.DictReader(f)
            for row in reader:
                try:
                    likes = int(row.get("liked_count", 0))
                except:
                    likes = 0
                if likes >= threshold:
                    viral_items.append({
                        "id": row.get("note_id", str(uuid.uuid4())[:8]),
                        "platform": "小红书" if platform == "xhs" else "抖音",
                        "title": row.get("title", ""),
                        "url": row.get("note_url", ""),
                        "likeCount": likes,
                        "collectCount": int(row.get("collected_count", 0)),
                        "publishDate": row.get("time", ""),
                        "commentCount": int(row.get("comment_count", 0)),
                        "shareCount": int(row.get("share_count", 0)),
                        "sourceKeyword": row.get("source_keyword", ""),
                        "type": "viral"
                    })

        # Step 5: 推送到工作台
        if viral_items:
            state = load_state()
            existing_urls = {v.get("url", "") for v in state.get("viralLibrary", [])}
            added = 0
            for item in viral_items:
                if item["url"] not in existing_urls:
                    item["importedAt"] = datetime.now(BEIJING_TZ).isoformat()
                    state.setdefault("viralLibrary", []).append(item)
                    existing_urls.add(item["url"])
                    added += 1
            save_state(state)
            sse_notify("entity_update", {"entity": "viralLibrary", "action": "add", "added": added})

        sse_notify("task_progress", {"taskId": task_id, "step": "done", "message": f"采集完成: {len(viral_items)} 条爆款"})
        log_action("collect_done", f"taskId={task_id}, {len(viral_items)} 条爆款已推送")

    except Exception as e:
        log_action("collect_error", f"taskId={task_id}: {e}", "error")
        sse_notify("task_progress", {"taskId": task_id, "step": "error", "message": str(e)[:200]})

def run_report_generation(task_id: str):
    try:
        log_action("report_start", f"taskId={task_id}")
        sse_notify("task_progress", {"taskId": task_id, "step": "start", "message": "生成日报中..."})
        state = load_state()
        today = datetime.now(BEIJING_TZ).strftime("%Y-%m-%d")
        viral_count = len(state.get("viralLibrary", []))
        topic_count = len(state.get("topics", []))
        task_count = len(state.get("tasks", []))
        report = {
            "id": f"report-{today}",
            "date": today,
            "type": "daily",
            "viralCount": viral_count,
            "topicCount": topic_count,
            "taskCount": task_count,
            "summary": f"今日爆款库 {viral_count} 条，选题 {topic_count} 个，任务 {task_count} 个",
            "createdAt": datetime.now(BEIJING_TZ).isoformat()
        }
        state.setdefault("reports", [])
        state["reports"] = [r for r in state["reports"] if r.get("id") != report["id"]]
        state["reports"].append(report)
        save_state(state)
        sse_notify("entity_update", {"entity": "reports", "action": "add", "added": 1})
        sse_notify("task_progress", {"taskId": task_id, "step": "done", "message": report["summary"]})
        log_action("report_done", f"taskId={task_id}: {report['summary']}")
    except Exception as e:
        log_action("report_error", f"taskId={task_id}: {e}", "error")

def run_inspection(task_id: str):
    try:
        log_action("inspect_start", f"taskId={task_id}")
        sse_notify("task_progress", {"taskId": task_id, "step": "start", "message": "仓库巡检中..."})
        if MC_PATH.exists():
            subprocess.run(["git", "fetch", "origin"], cwd=str(MC_PATH), capture_output=True, text=True, timeout=30)
            result = subprocess.run(
                ["git", "log", "origin/main", "--oneline", "-10", "--since=7 days ago"],
                cwd=str(MC_PATH), capture_output=True, text=True, timeout=30
            )
            sse_notify("task_progress", {"taskId": task_id, "step": "done", "message": f"巡检完成:\n{result.stdout[:300]}"})
            log_action("inspect_done", f"taskId={task_id}: {result.stdout[:500]}")
        else:
            sse_notify("task_progress", {"taskId": task_id, "step": "done", "message": "MediaCrawler 路径不存在"})
    except Exception as e:
        log_action("inspect_error", f"taskId={task_id}: {e}", "error")

def run_feishu_doc(title: str, content: str, task_id: str):
    try:
        log_action("feishu_start", f"taskId={task_id}, title={title}")
        sse_notify("task_progress", {"taskId": task_id, "step": "start", "message": f"创建飞书文档: {title}"})
        result = subprocess.run(
            ["lark-cli", "docs", "+create", "--title", title],
            capture_output=True, text=True, timeout=30
        )
        if result.returncode == 0:
            doc_data = json.loads(result.stdout)
            doc_id = doc_data.get("data", {}).get("document", {}).get("document_id", "")
            if doc_id and content:
                subprocess.run(
                    ["lark-cli", "docs", "+update", "--doc", doc_id, "--command", "overwrite", "--content", content],
                    capture_output=True, text=True, timeout=60
                )
            sse_notify("task_progress", {"taskId": task_id, "step": "done", "message": f"文档已创建: {doc_id}"})
            log_action("feishu_done", f"taskId={task_id}, docId={doc_id}")
        else:
            sse_notify("task_progress", {"taskId": task_id, "step": "error", "message": result.stderr[:200]})
    except Exception as e:
        log_action("feishu_error", f"taskId={task_id}: {e}", "error")

# ==================== Webhook 接收 ====================

@app.route("/api/webhook", methods=["POST"])
def receive_webhook():
    """接收外部 Webhook（GitHub、定时任务、其他服务）"""
    payload = request.get_json(force=True)
    source = payload.get("source", "unknown")
    event = payload.get("event", "unknown")
    log_event("webhook", {"source": source, "event": event, "payload": payload})
    sse_notify("webhook", {"source": source, "event": event})

    # 自动响应某些 webhook
    if source == "github" and event == "push":
        # GitHub push — 可能是 MediaCrawler 更新
        sse_notify("notification", {"type": "info", "message": "MediaCrawler 仓库有更新，请检查"})
    elif source == "scheduler" and event == "daily_collect":
        # 定时采集触发
        thread = threading.Thread(target=run_collection_pipeline, args=("xhs", "认知成长,情感共鸣", 20000, str(uuid.uuid4())[:8]), daemon=True)
        thread.start()

    return jsonify({"ok": True, "received": True})

# ==================== 定时调度 ====================

SCHEDULED_TASKS = {
    "daily_report": {"cron": "0 22 * * *", "action": "report", "enabled": True, "desc": "每日 22:00 生成日报"},
    "weekly_inspect": {"cron": "0 10 * * 1", "action": "inspect", "enabled": True, "desc": "每周一 10:00 仓库巡检"},
    "daily_collect": {"cron": "0 9 * * *", "action": "collect", "enabled": False, "desc": "每日 9:00 采集爆款（需手动开启）"}
}

@app.route("/api/schedule", methods=["GET"])
def get_schedule():
    return jsonify({"tasks": SCHEDULED_TASKS})

@app.route("/api/schedule/<task_name>", methods=["PUT"])
def update_schedule(task_name: str):
    if task_name not in SCHEDULED_TASKS:
        return jsonify({"ok": False, "error": "未知定时任务"}), 400
    update = request.get_json(force=True)
    SCHEDULED_TASKS[task_name].update(update)
    log_action("schedule_update", f"{task_name}: {update}")
    return jsonify({"ok": True, "task": SCHEDULED_TASKS[task_name]})

@app.route("/api/schedule/<task_name>/run", methods=["POST"])
def run_scheduled_task(task_name: str):
    if task_name not in SCHEDULED_TASKS:
        return jsonify({"ok": False, "error": "未知定时任务"}), 400
    task = SCHEDULED_TASKS[task_name]
    action = task["action"]
    task_id = str(uuid.uuid4())[:8]
    if action == "report":
        threading.Thread(target=run_report_generation, args=(task_id,), daemon=True).start()
    elif action == "inspect":
        threading.Thread(target=run_inspection, args=(task_id,), daemon=True).start()
    elif action == "collect":
        threading.Thread(target=run_collection_pipeline, args=("xhs", "认知成长,情感共鸣", 20000, task_id), daemon=True).start()
    return jsonify({"ok": True, "taskId": task_id, "message": f"手动触发: {task_name}"})

# ==================== 日志和健康检查 ====================

@app.route("/api/logs", methods=["GET"])
def get_logs():
    limit = int(request.args.get("limit", 50))
    logs = []
    if LOG_FILE.exists():
        lines = LOG_FILE.read_text(encoding="utf-8").strip().split("\n")
        for line in lines[-limit:]:
            try:
                logs.append(json.loads(line))
            except:
                pass
    return jsonify({"logs": logs, "count": len(logs)})

@app.route("/api/health", methods=["GET"])
def health():
    state = load_state()
    commands = load_commands()
    pending_commands = [c for c in commands if c.get("status") == "pending"]
    return jsonify({
        "ok": True,
        "service": "workbench-control-server-v3",
        "time": datetime.now(BEIJING_TZ).isoformat(),
        "dataSize": DATA_FILE.stat().st_size if DATA_FILE.exists() else 0,
        "entities": {e: len(state.get(e, [])) for e in ENTITIES},
        "sseClients": len(sse_clients),
        "pendingCommands": len(pending_commands),
        "scheduledTasks": {k: v["enabled"] for k, v in SCHEDULED_TASKS.items()}
    })

@app.route("/api/status", methods=["GET"])
def status():
    state = load_state()
    today = datetime.now(BEIJING_TZ).strftime("%Y-%m-%d")
    today_reports = [r for r in state.get("reports", []) if r.get("date") == today]
    return jsonify({
        "ok": True,
        "date": today,
        "time": datetime.now(BEIJING_TZ).isoformat(),
        "summary": {e: len(state.get(e, [])) for e in ENTITIES},
        "todayReports": len(today_reports),
        "lastSync": state.get("lastSync", ""),
        "serverVersion": "3.0",
        "sseClients": len(sse_clients),
        "entities": ENTITIES
    })

# ==================== 同步引擎 JS 分发 ====================

SYNC_ENGINE_JS = """
(function(global){'use strict';
const WORKBENCH_DATA_KEY='workbench-data';const SYNC_CONFIG_KEY='workbench-sync-config';
const DEFAULT_CONFIG={serverUrl:'',syncInterval:30000,commandPollInterval:10000,autoSync:true,sseEnabled:true,debug:false};
let config={...DEFAULT_CONFIG};let sseSource=null,syncTimer=null,commandTimer=null,isSyncing=false,lastSyncTime=0,localChangeQueue=[],connected=false;
function log(...a){if(config.debug)console.log('[SyncEngine]',...a);}
function getWBD(){try{const r=localStorage.getItem(WORKBENCH_DATA_KEY);if(r)return JSON.parse(r);}catch(e){}return null;}
function setWBD(d){localStorage.setItem(WORKBENCH_DATA_KEY,JSON.stringify(d));window.dispatchEvent(new CustomEvent('workbench-data-updated',{detail:d}));window.dispatchEvent(new Event('storage'));}
function mergeByIds(exist,incoming,idF=['id','note_id','url']){const r=[...exist];const m=new Map();r.forEach((it,i)=>{for(const f of idF){if(it[f]){m.set(f+':'+it[f],i);break;}}});let added=0;for(const it of incoming){let found=false;for(const f of idF){if(it[f]){const k=f+':'+it[f];if(m.has(k)){const idx=m.get(k);r[idx]={...r[idx],...it,updatedAt:new Date().toISOString()};found=true;break;}}}if(!found){r.push({...it,importedAt:new Date().toISOString()});added++;}}return{list:r,added};}
function connectSSE(){if(!config.sseEnabled||!config.serverUrl)return;try{if(sseSource)sseSource.close();sseSource=new EventSource(config.serverUrl+'/api/sse');sseSource.onopen=()=>{connected=true;log('SSE已连接');updateInd('connected');};sseSource.onmessage=(e)=>{try{handleSSE(JSON.parse(e.data));}catch(err){}};sseSource.onerror=()=>{connected=false;updateInd('disconnected');sseSource.close();setTimeout(connectSSE,5000);};}catch(e){setTimeout(connectSSE,10000);}}
function handleSSE(msg){log('SSE:',msg.type);switch(msg.type){case'connected':updateInd('connected');break;case'command':pollCmd();break;case'entity_update':case'sync':case'merge':case'batch':pullSync();break;case'task_progress':showNotif('任务:'+msg.data?.message);break;case'notification':showNotif(msg.data?.message||'通知');break;}}
const WB_ACTIONS=['show_notification','add','add_topic','add_task','add_viral','update','update_topic','update_task','delete','delete_topic','delete_task','clear','reload','pull','push','set_data','merge_data','refresh'];
function pollCmd(){if(!config.serverUrl)return;fetch(config.serverUrl+'/api/commands').then(r=>r.json()).then(res=>{if(res.commands&&res.commands.length>0)res.commands.forEach(c=>{if(WB_ACTIONS.includes(c.action)){execCmd(c);}else{log('跳过沙箱命令:',c.action);}});}).catch(e=>log('轮询失败',e));}
async function execCmd(cmd){log('执行:',cmd.action);let result={ok:true};try{const wd=getWBD()||{};const d=cmd.data||{};switch(cmd.action){case'show_notification':showNotif(d.message||'通知');break;case'add':{const l=wd[cmd.entity]||[];const m=mergeByIds(l,Array.isArray(d)?d:[d]);wd[cmd.entity]=m.list;result.added=m.added;break;}case'clear':wd[cmd.entity]=[];result.cleared=true;break;case'reload':case'pull':await pullSync();result.pulled=true;break;case'refresh':location.reload();break;}if(cmd.action!=='pull'&&cmd.action!=='reload'&&cmd.action!=='refresh'){wd.lastSync=new Date().toISOString();setWBD(wd);}}catch(e){result={ok:false,error:e.message};}try{await fetch(config.serverUrl+'/api/commands/'+cmd.id+'/done',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(result)});}catch(e){}showNotif('命令已执行:'+cmd.action);}
async function pullSync(){if(!config.serverUrl||isSyncing)return;isSyncing=true;try{const res=await fetch(config.serverUrl+'/api/sync');const sd=await res.json();const ld=getWBD()||{};const m={...ld};for(const k of Object.keys(sd)){if(Array.isArray(sd[k])&&Array.isArray(m[k])){const r=mergeByIds(m[k],sd[k]);m[k]=r.list;}else if(k!=='lastSync'&&k!=='metadata'){m[k]=sd[k];}}m.lastSync=new Date().toISOString();setWBD(m);lastSyncTime=Date.now();updateInd('synced');}catch(e){updateInd('error');}finally{isSyncing=false;}}
async function mergeSync(){if(!config.serverUrl||isSyncing)return;isSyncing=true;try{const ld=getWBD();if(!ld)return;await fetch(config.serverUrl+'/api/sync/merge',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(ld)});await pullSync();}catch(e){}finally{isSyncing=false;}}
function startTimers(){stopTimers();if(config.autoSync)syncTimer=setInterval(async()=>{await mergeSync();},config.syncInterval);commandTimer=setInterval(pollCmd,config.commandPollInterval);}
function stopTimers(){if(syncTimer){clearInterval(syncTimer);syncTimer=null;}if(commandTimer){clearInterval(commandTimer);commandTimer=null;}}
function createInd(){if(document.getElementById('sync-indicator'))return;const i=document.createElement('div');i.id='sync-indicator';i.style.cssText='position:fixed;bottom:16px;right:16px;z-index:99999;display:flex;align-items:center;gap:6px;padding:6px 14px;border-radius:20px;font-size:12px;font-family:-apple-system,sans-serif;background:rgba(100,116,139,0.9);color:white;box-shadow:0 2px 12px rgba(0,0,0,0.15);cursor:pointer;transition:all 0.3s;backdrop-filter:blur(8px);';i.innerHTML='<span style="width:8px;height:8px;border-radius:50%;background:#fbbf24;display:inline-block;"></span><span style="font-size:12px;">连接中</span>';document.body.appendChild(i);}
function updateInd(s){const i=document.getElementById('sync-indicator');if(!i)return;const dot=i.children[0];const txt=i.children[1];const st={connected:['#22c55e','已连接'],synced:['#22c55e','已同步'],disconnected:['#ef4444','已断开'],error:['#ef4444','同步错误'],pending:['#fbbf24','连接中']}[s]||['#fbbf24','连接中'];if(dot)dot.style.background=st[0];if(txt)txt.textContent=st[1];}
function showNotif(msg,type){const n=document.createElement('div');n.style.cssText='position:fixed;top:16px;right:16px;z-index:99999;padding:10px 18px;border-radius:8px;font-size:13px;font-family:-apple-system,sans-serif;background:'+(type==='error'?'#ef4444':type==='done'?'#22c55e':'#3b82f6')+';color:white;box-shadow:0 4px 16px rgba(0,0,0,0.2);max-width:360px;word-break:break-word;';n.textContent=msg;document.body.appendChild(n);setTimeout(()=>{n.style.opacity='0';n.style.transition='opacity 0.3s';setTimeout(()=>n.remove(),300);},4000);}
function getCfg(){try{const r=localStorage.getItem(SYNC_CONFIG_KEY);if(r)return{...DEFAULT_CONFIG,...JSON.parse(r)};}catch(e){}return{...DEFAULT_CONFIG};}
function saveCfg(c){const cur=getCfg();localStorage.setItem(SYNC_CONFIG_KEY,JSON.stringify({...cur,...c}));config={...cur,...c};}
const WS={init(url,opt={}){config={...DEFAULT_CONFIG,...opt};if(url)config.serverUrl=url;saveCfg(config);createInd();if(config.serverUrl){updateInd('pending');connectSSE();startTimers();setTimeout(()=>mergeSync(),1000);log('同步引擎已启动');}},pull:pullSync,merge:mergeSync,isConnected:()=>connected};
global.WorkbenchSync=WS;})(window);
"""

@app.route("/api/sync-engine.js", methods=["GET"])
def serve_sync_engine():
    """提供同步引擎 JS 文件，供书签或工作台加载"""
    return Response(SYNC_ENGINE_JS, mimetype="application/javascript", headers={
        "Access-Control-Allow-Origin": "*",
        "Cache-Control": "no-cache"
    })

@app.route("/", methods=["GET"])
def root():
    return jsonify({
        "service": "workbench-control-server-v3",
        "version": "3.0",
        "endpoints": {
            "sync": "GET/PUT /api/sync",
            "merge": "POST /api/sync/merge",
            "crud": "GET/POST/PUT/DELETE /api/<entity>",
            "batch": "POST /api/batch",
            "sse": "GET /api/sse",
            "commands": "GET/POST /api/commands",
            "events": "GET/POST /api/events",
            "triggers": "POST /api/trigger/{collect,report,inspect,feishu-doc}",
            "webhook": "POST /api/webhook",
            "schedule": "GET/PUT /api/schedule",
            "logs": "GET /api/logs",
            "health": "GET /api/health",
            "status": "GET /api/status"
        }
    })

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8787))
    # 启动命令清理线程
    def cleanup_loop():
        while True:
            time.sleep(3600)
            try:
                commands = load_commands()
                now = datetime.now(BEIJING_TZ)
                cleaned = []
                for c in commands:
                    if c.get("status") in ("done", "failed"):
                        completed = datetime.fromisoformat(c.get("completedAt", now.isoformat()))
                        if (now - completed).total_seconds() > 86400:
                            cleaned.append(c["id"])
                commands = [c for c in commands if c["id"] not in cleaned]
                if cleaned:
                    save_commands(commands)
                    log_action("cleanup", f"清理 {len(cleaned)} 条过期命令")
            except:
                pass

    cleanup_thread = threading.Thread(target=cleanup_loop, daemon=True)
    cleanup_thread.start()

    log_action("server_start", f"v3 服务器启动，端口 {port}")
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
