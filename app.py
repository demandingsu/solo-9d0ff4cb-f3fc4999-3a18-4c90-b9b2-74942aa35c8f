"""双屏台词场控系统。

- 场控页（/）：粘贴台词、翻页、查看两块屏的确认状态、停用/复接副屏、
  查看当前和上一份稿每句的观众待阅票数并标记已阅。
- 主屏（/screen/main）与副屏（/screen/sub）：SSE 长连接接收当前句，换句后自动回报。
- 观众页（/audience）：独立 SSE 接收字幕，可点「这句太快」；票记到点击时看到的
  那一稿、那一句，同一浏览器对同一稿同一句只计一票。
- 所有状态保存在单进程内存中，依赖线程锁保护；Docker 中以单 worker 运行。
"""

import queue
import threading
import uuid
from datetime import datetime

from flask import Flask, jsonify, render_template, request, Response

app = Flask(__name__)

# ---------------------------------------------------------------------------
# 全局状态
# ---------------------------------------------------------------------------

SCREEN_NAMES = ("main", "sub")

_lock = threading.RLock()
_state = {
    "lines": [],          # 台词列表，一行一句
    "index": -1,          # 当前句下标，-1 表示尚未开始
    "log": [],            # 操作/事件日志
    "advance_tokens": {}, # 翻页幂等令牌 -> 生效后的 index
    "draft_id": 0,        # 当前稿号，每次加载台词 +1
}
_screens = {
    name: {
        "enabled": True,
        "conn": None,             # 当前有效连接 id，None 表示离线
        "queue": None,            # SSE 推送队列
        "acked_index": None,      # 已确认显示的句下标
        "awaiting_catchup": None, # 复接后待确认追上的句下标
    }
    for name in SCREEN_NAMES
}

# 观众反馈：只保留当前稿和上一份稿。
# draft_id -> {"lines": [...], "votes": {句下标: {"voters": {观众id...}, "read": 已阅水位}}}
# 待阅票数 = len(voters) - read；「已阅」把 read 提到当前票数，
# 之后新到的票（含翻句/换稿后才到的迟到票）仍是待阅。
_drafts = {}

# 观众 SSE 连接：conn -> 推送队列。观众数量不限，纯接收字幕，
# 不参与主副屏的确认/翻句规则。
_audience = {}


def _log(message):
    with _lock:
        _state["log"].append({
            "time": datetime.now().strftime("%H:%M:%S"),
            "message": message,
        })
        if len(_state["log"]) > 100:
            del _state["log"][:-100]


def _push(screen_name, event):
    """向某块屏的 SSE 队列推送事件。"""
    with _lock:
        q = _screens[screen_name]["queue"]
    if q is not None:
        q.put(event)


def _push_audience(event):
    """向所有在线观众的 SSE 队列广播事件。"""
    with _lock:
        queues = list(_audience.values())
    for q in queues:
        q.put(event)


def _draft_payload(draft_id):
    """组装一稿的观众反馈（每句待阅/总票数），供场控页展示。须在锁内调用。"""
    draft = _drafts.get(draft_id)
    if draft is None:
        return None
    items = []
    for i, text in enumerate(draft["lines"]):
        votes = draft["votes"].get(i)
        total = len(votes["voters"]) if votes else 0
        read = votes["read"] if votes else 0
        items.append({"index": i, "text": text, "total": total, "pending": total - read})
    return {"draft_id": draft_id, "items": items}


def _screen_payload(name, sc):
    """组装单块屏对外可见的状态。"""
    index = _state["index"]
    if not sc["enabled"]:
        status = "disabled"          # 已停用
    elif sc["conn"] is None:
        status = "offline"           # 离线
    elif sc["awaiting_catchup"] == index and index >= 0:
        status = "catching_up"       # 复接中，等待确认追上
    elif sc["acked_index"] == index and index >= 0:
        status = "synced"            # 已确认当前句
    else:
        status = "waiting"           # 在线但尚未确认当前句
    return {
        "name": name,
        "enabled": sc["enabled"],
        "online": sc["conn"] is not None,
        "conn": sc["conn"],
        "acked_index": sc["acked_index"],
        "awaiting_catchup": sc["awaiting_catchup"],
        "status": status,
    }


def _public_state():
    """场控页轮询用的完整状态。"""
    with _lock:
        lines = list(_state["lines"])
        index = _state["index"]
        screens = [_screen_payload(name, _screens[name]) for name in SCREEN_NAMES]

        enabled_screens = [s for s in screens if s["enabled"]]
        unconfirmed = [
            s["name"] for s in enabled_screens
            if not (index >= 0 and s["acked_index"] == index)
        ]
        reasons = []
        if not lines:
            reasons.append("尚未加载台词")
        elif index >= len(lines) - 1 and index >= 0:
            reasons.append("已是最后一句")
        elif index >= 0 and unconfirmed:
            labels = {"main": "主屏", "sub": "副屏"}
            reasons.append("等待确认：" + "、".join(labels[n] for n in unconfirmed))

        can_next = bool(lines) and (index < len(lines) - 1) and not (
            index >= 0 and unconfirmed
        )
        return {
            "lines": lines,
            "index": index,
            "current": lines[index] if 0 <= index < len(lines) else "",
            "total": len(lines),
            "screens": screens,
            "can_next": can_next,
            "block_reason": "；".join(reasons),
            "unconfirmed": unconfirmed,
            "log": list(_state["log"]),
            "draft_id": _state["draft_id"],
            "audience_count": len(_audience),
            "feedback": {
                "current": _draft_payload(_state["draft_id"]),
                "previous": _draft_payload(_state["draft_id"] - 1),
            },
        }


# ---------------------------------------------------------------------------
# 页面
# ---------------------------------------------------------------------------

@app.get("/")
def controller_page():
    return render_template("controller.html")


@app.get("/screen/<name>")
def screen_page(name):
    if name not in SCREEN_NAMES:
        return Response("未知屏幕", status=404)
    title = "主屏" if name == "main" else "副屏"
    return render_template("screen.html", name=name, title=title)


@app.get("/audience")
def audience_page():
    return render_template("audience.html")


# ---------------------------------------------------------------------------
# 场控接口
# ---------------------------------------------------------------------------

@app.get("/api/state")
def api_state():
    return jsonify(_public_state())


@app.post("/api/lines")
def api_load_lines():
    """加载台词：文本域按行切分，空行忽略；加载后回到未开播状态。

    每次加载稿号 +1；只保留当前稿和上一份稿的反馈，更早的稿停止收票。
    """
    payload = request.get_json(silent=True) or {}
    raw = payload.get("lines", "")
    if not isinstance(raw, str):
        return jsonify({"ok": False, "error": "lines 必须是字符串"}), 400
    lines = [line.strip() for line in raw.splitlines() if line.strip()]
    if not lines:
        return jsonify({"ok": False, "error": "台词为空"}), 400
    with _lock:
        _state["lines"] = lines
        _state["index"] = -1
        _state["advance_tokens"].clear()
        _state["draft_id"] += 1
        draft_id = _state["draft_id"]
        _drafts[draft_id] = {"lines": list(lines), "votes": {}}
        # 更早的稿停止收票：清理其数据，之后的提交会被拒并提示
        for old_draft in [d for d in _drafts if d < draft_id - 1]:
            del _drafts[old_draft]
        for sc in _screens.values():
            sc["acked_index"] = None
            sc["awaiting_catchup"] = None
    _log(f"加载台词 {len(lines)} 句（第 {draft_id} 稿）")
    for name in SCREEN_NAMES:
        _push(name, {"type": "lines", "total": len(lines)})
    _push_audience({"type": "lines", "draft_id": draft_id, "total": len(lines)})
    return jsonify({"ok": True, "total": len(lines), "draft_id": draft_id})


@app.post("/api/advance")
def api_advance():
    """翻到下一句。

    1. 所有启用的屏都确认当前句后才允许翻页；
    2. 同一 token 的请求只生效一次（幂等），重复请求直接返回当前状态。
    """
    payload = request.get_json(silent=True) or {}
    token = payload.get("token")
    if not token:
        return jsonify({"ok": False, "error": "缺少翻页令牌 token"}), 400

    with _lock:
        # 幂等：同一句的重复翻页请求不再次生效
        if token in _state["advance_tokens"]:
            _log(f"重复翻页请求（token {str(token)[:8]}）已忽略")
            result = _public_state()
            result["ok"] = True
            result["duplicate"] = True
            return jsonify(result)

        if not _state["lines"]:
            return jsonify({"ok": False, "error": "尚未加载台词"}), 409
        if _state["index"] >= len(_state["lines"]) - 1:
            return jsonify({"ok": False, "error": "已是最后一句"}), 409

        unconfirmed = []
        if _state["index"] >= 0:
            for name, sc in _screens.items():
                if sc["enabled"] and sc["acked_index"] != _state["index"]:
                    unconfirmed.append(name)
        if unconfirmed:
            labels = {"main": "主屏", "sub": "副屏"}
            return jsonify({
                "ok": False,
                "error": "仍有屏幕未确认当前句：" + "、".join(labels[n] for n in unconfirmed),
                "unconfirmed": unconfirmed,
            }), 409

        _state["index"] += 1
        new_index = _state["index"]
        text = _state["lines"][new_index]
        draft_id = _state["draft_id"]
        _state["advance_tokens"][token] = new_index
        # 令牌表只保留最近 50 个，防止无限增长
        if len(_state["advance_tokens"]) > 50:
            for old_token in list(_state["advance_tokens"])[:-50]:
                _state["advance_tokens"].pop(old_token, None)

        for sc in _screens.values():
            sc["acked_index"] = None
            sc["awaiting_catchup"] = None

    _log(f"翻到第 {new_index + 1} 句")
    for name in SCREEN_NAMES:
        _push(name, {"type": "line", "index": new_index, "text": text})
    _push_audience({"type": "line", "draft_id": draft_id,
                    "index": new_index, "text": text})

    result = _public_state()
    result["ok"] = True
    result["duplicate"] = False
    return jsonify(result)


@app.post("/api/screen/<name>/disable")
def api_disable(name):
    """停用副屏（主屏不可停用），停用后主屏可继续单屏播放。"""
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    if name == "main":
        return jsonify({"ok": False, "error": "主屏不可停用"}), 400
    with _lock:
        sc = _screens[name]
        if not sc["enabled"]:
            return jsonify({"ok": True, "note": "副屏本已停用"})
        sc["enabled"] = False
        sc["awaiting_catchup"] = None
        sc["acked_index"] = None
    _log("副屏已停用，进入单屏模式")
    _push(name, {"type": "disabled"})
    return jsonify({"ok": True})


@app.post("/api/screen/<name>/enable")
def api_enable(name):
    """重新启用副屏：若在线则进入复接确认，确认追上后才恢复双屏。"""
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    if name == "main":
        return jsonify({"ok": False, "error": "主屏始终启用"}), 400
    with _lock:
        sc = _screens[name]
        if sc["enabled"]:
            return jsonify({"ok": True, "note": "副屏本已启用"})
        sc["enabled"] = True
        sc["acked_index"] = None
        if sc["conn"] is not None and _state["index"] >= 0:
            # 连接已在线（含停用期间保持着的连接）：补推当前句并等待追上确认
            sc["awaiting_catchup"] = _state["index"]
            event = {
                "type": "line",
                "index": _state["index"],
                "text": _state["lines"][_state["index"]],
            }
        else:
            event = None
    _log("副屏重新启用，等待复接确认" if event else "副屏重新启用，等待上线")
    if event is not None:
        _push(name, event)
    return jsonify({"ok": True})


@app.post("/api/screen/<name>/cancel-reconnect")
def api_cancel_reconnect(name):
    """取消复接：复接未确认时，停用该屏并断开其当前连接，继续单屏播放。"""
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    payload = request.get_json(silent=True) or {}
    conn = payload.get("conn")
    with _lock:
        sc = _screens[name]
        if conn != sc["conn"]:
            return jsonify({"ok": False, "error": "连接已过期，取消无效"}), 409
        if sc["awaiting_catchup"] is None:
            return jsonify({"ok": False, "error": "当前没有待确认的复接"}), 409
        sc["enabled"] = False
        sc["awaiting_catchup"] = None
        sc["acked_index"] = None
        q = sc["queue"]
    _log("副屏复接已取消，继续单屏播放")
    if q is not None:
        q.put({"type": "close"})
    return jsonify({"ok": True})


# ---------------------------------------------------------------------------
# 屏幕接口：SSE 流、回报、断开
# ---------------------------------------------------------------------------

@app.get("/api/stream/<name>")
def api_stream(name):
    if name not in SCREEN_NAMES:
        return Response("未知屏幕", status=404)

    conn = uuid.uuid4().hex
    q = queue.Queue()

    with _lock:
        sc = _screens[name]
        old_q = sc["queue"]
        sc["conn"] = conn
        sc["queue"] = q
        sc["acked_index"] = None
        # 已有正在播放的句子时，新连接（即便处于停用态）都先拿到当前句，
        # 启用后由 enable 接口再补推并进入复接确认
        sc["awaiting_catchup"] = _state["index"] if _state["index"] >= 0 else None
        hello = {
            "type": "hello",
            "conn": conn,
            "index": _state["index"],
            "lines": list(_state["lines"]),
            "enabled": sc["enabled"],
        }
    if old_q is not None:
        old_q.put({"type": "close"})  # 顶替旧连接
    q.put(hello)
    _log(f"{'主屏' if name == 'main' else '副屏'}已连接（{conn[:8]}）"
         + ("，进入复接确认" if hello["index"] >= 0 else ""))

    def generate():
        try:
            while True:
                try:
                    event = q.get(timeout=5)
                except queue.Empty:
                    yield ": ping\n\n"  # 心跳：维持代理/浏览器连接，并及时暴露断连
                    continue
                if event.get("type") == "close":
                    return
                import json
                yield f"event: {event['type']}\ndata: {json.dumps(event)}\n\n"
        finally:
            with _lock:
                cur = _screens[name]
                if cur["conn"] == conn:  # 旧连接的清理不影响新连接
                    cur["conn"] = None
                    cur["queue"] = None
                    cur["acked_index"] = None
                    cur["awaiting_catchup"] = None
            _log(f"{'主屏' if name == 'main' else '副屏'}连接断开（{conn[:8]}）")

    return Response(
        generate(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/api/screen/<name>/ack")
def api_ack(name):
    """屏幕回报“已显示某句”。

    仅当连接 id 与当前有效连接一致、且回报的句下标等于当前句时才计入；
    旧连接或旧句的回报一律拒绝。
    """
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    payload = request.get_json(silent=True) or {}
    conn = payload.get("conn")
    index = payload.get("index")
    if not isinstance(index, int):
        return jsonify({"ok": False, "error": "index 必须是整数"}), 400

    with _lock:
        sc = _screens[name]
        if not sc["enabled"]:
            return jsonify({"ok": False, "error": "该屏幕已停用"}), 409
        if conn != sc["conn"] or sc["conn"] is None:
            return jsonify({"ok": False, "error": "回报来自旧连接，不计入"}), 409
        if index != _state["index"]:
            return jsonify({"ok": False, "error": "回报的是旧句，不计入"}), 409

        catching_up = sc["awaiting_catchup"] == index
        sc["acked_index"] = index
        sc["awaiting_catchup"] = None
    label = "主屏" if name == "main" else "副屏"
    if catching_up:
        _log(f"{label}已确认追上第 {index + 1} 句，恢复双屏同步")
    else:
        _log(f"{label}已显示第 {index + 1} 句")
    return jsonify({"ok": True, "catching_up": catching_up})


@app.post("/api/screen/<name>/disconnect")
def api_disconnect(name):
    """页面关闭时用 sendBeacon 主动告知下线。"""
    if name not in SCREEN_NAMES:
        return jsonify({"ok": False, "error": "未知屏幕"}), 404
    payload = request.get_json(silent=True) or {}
    conn = payload.get("conn")
    with _lock:
        sc = _screens[name]
        if conn != sc["conn"]:
            return jsonify({"ok": True, "note": "旧连接，忽略"})
        q = sc["queue"]
        sc["conn"] = None
        sc["queue"] = None
        sc["acked_index"] = None
        sc["awaiting_catchup"] = None
    if q is not None:
        q.put({"type": "close"})
    _log(f"{'主屏' if name == 'main' else '副屏'}主动下线（{str(conn)[:8]}）")
    return jsonify({"ok": True})


# ---------------------------------------------------------------------------
# 观众接口：字幕流、「这句太快」投票、场控已阅
# ---------------------------------------------------------------------------

@app.get("/api/stream/audience")
def api_stream_audience():
    """观众字幕流：只接收字幕，不回报、不参与主副屏的确认规则；连接数不限。"""
    conn = uuid.uuid4().hex
    q = queue.Queue()
    with _lock:
        _audience[conn] = q
        index = _state["index"]
        hello = {
            "type": "hello",
            "conn": conn,
            "draft_id": _state["draft_id"],
            "index": index,
            "text": _state["lines"][index] if 0 <= index < len(_state["lines"]) else "",
            "total": len(_state["lines"]),
        }
    q.put(hello)

    def generate():
        try:
            while True:
                try:
                    event = q.get(timeout=5)
                except queue.Empty:
                    yield ": ping\n\n"  # 心跳：维持代理/浏览器连接，并及时暴露断连
                    continue
                import json
                yield f"event: {event['type']}\ndata: {json.dumps(event)}\n\n"
        finally:
            with _lock:
                if _audience.get(conn) is q:  # 只清理自己的队列
                    del _audience[conn]

    return Response(
        generate(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/api/feedback")
def api_feedback():
    """观众点「这句太快」。

    - 票按请求里的 draft_id/index 归属（即观众点击时看到的那一稿、那一句），
      即使场控已经翻句或换稿，迟到的票照样归到原句；
    - 同一观众（浏览器）对同一稿同一句只计一票，重复提交返回 duplicate；
    - 只收当前稿和上一份稿；更早的稿已停止收票，返回提示。
    """
    payload = request.get_json(silent=True) or {}
    audience_id = payload.get("audience_id")
    draft_id = payload.get("draft_id")
    index = payload.get("index")
    if not isinstance(audience_id, str) or not audience_id:
        return jsonify({"ok": False, "error": "缺少观众标识 audience_id"}), 400
    if not isinstance(draft_id, int) or not isinstance(index, int):
        return jsonify({"ok": False, "error": "draft_id 和 index 必须是整数"}), 400

    with _lock:
        current_draft = _state["draft_id"]
        if draft_id > current_draft:
            return jsonify({"ok": False, "error": "稿件编号无效"}), 400
        draft = _drafts.get(draft_id)
        if draft is None:
            return jsonify({
                "ok": False,
                "error": "这份稿子已停止收集意见（仅保留当前和上一份稿）",
                "stopped": True,
            }), 410
        if not 0 <= index < len(draft["lines"]):
            return jsonify({"ok": False, "error": "句下标超出该稿范围"}), 400

        votes = draft["votes"].setdefault(index, {"voters": set(), "read": 0})
        if audience_id in votes["voters"]:
            return jsonify({
                "ok": True,
                "duplicate": True,
                "message": "这句已经点过了，只计一票",
                "pending": len(votes["voters"]) - votes["read"],
            })
        votes["voters"].add(audience_id)
        pending = len(votes["voters"]) - votes["read"]
        # 迟到票：提交归属的稿/句已不是场控正在播的稿/句
        late = draft_id != current_draft or index != _state["index"]

    if late:
        _log(f"观众迟到意见：归到第 {draft_id} 稿第 {index + 1} 句（待阅 {pending} 票）")
    else:
        _log(f"观众意见：第 {draft_id} 稿第 {index + 1} 句「这句太快」（待阅 {pending} 票）")
    return jsonify({"ok": True, "duplicate": False, "pending": pending})


@app.post("/api/feedback/read")
def api_feedback_read():
    """场控把某句当前已计入的票标记为已阅。

    只标记到点击这一刻已算进去的票（已阅水位提到当前票数）；
    之后新收到的票（含迟到票）仍然是待阅。
    """
    payload = request.get_json(silent=True) or {}
    draft_id = payload.get("draft_id")
    index = payload.get("index")
    if not isinstance(draft_id, int) or not isinstance(index, int):
        return jsonify({"ok": False, "error": "draft_id 和 index 必须是整数"}), 400
    with _lock:
        draft = _drafts.get(draft_id)
        if draft is None:
            return jsonify({"ok": False, "error": "该稿已停止收集意见"}), 410
        if not 0 <= index < len(draft["lines"]):
            return jsonify({"ok": False, "error": "句下标超出该稿范围"}), 400
        votes = draft["votes"].get(index)
        marked = len(votes["voters"]) if votes else 0
        if votes:
            votes["read"] = marked
    _log(f"第 {draft_id} 稿第 {index + 1} 句反馈已阅（{marked} 票）")
    return jsonify({"ok": True, "marked": marked, "pending": 0})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, threaded=True)
