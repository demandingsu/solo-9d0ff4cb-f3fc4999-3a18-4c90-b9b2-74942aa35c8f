#!/usr/bin/env python3
"""演示脚本：迟到的意见 & 已阅时有新票（走真实 HTTP + SSE，与浏览器同源）。

用法：先启动服务（docker compose up 或 python app.py），再运行
    python tests/demo_feedback.py

脚本扮演三个角色：
  - 场控：加载台词、翻句、看待阅票、点「已阅」（HTTP，同场控页按钮）
  - 主屏：SSE 接收字幕并自动回报（确认规则与浏览器主屏页一致）
  - 观众甲/乙/丙：SSE 接收字幕，点「这句太快」（HTTP，同观众页按钮）

浏览器手动演示步骤见 README「观众反馈演示」。
"""
import json
import threading
import time
import urllib.request

BASE = "http://127.0.0.1:8000"


def http(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode())


class AudienceSSE(threading.Thread):
    """观众字幕连接：只收字幕（对应浏览器观众页的 EventSource）。"""

    def __init__(self):
        super().__init__(daemon=True)
        self.current = None  # 观众此刻屏幕上显示的 (draft_id, index, text)

    def run(self):
        req = urllib.request.Request(f"{BASE}/api/stream/audience")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                event_type = None
                for raw in resp:
                    line = raw.decode().strip()
                    if line.startswith("event:"):
                        event_type = line.split(":", 1)[1].strip()
                    elif line.startswith("data:"):
                        d = json.loads(line.split(":", 1)[1].strip())
                        if event_type == "hello" and d["index"] >= 0:
                            self.current = (d["draft_id"], d["index"], d["text"])
                        elif event_type == "line":
                            self.current = (d["draft_id"], d["index"], d["text"])
                        elif event_type == "lines":
                            self.current = None
                    elif line == "":
                        event_type = None
        except Exception:
            pass


class MainScreenSSE(threading.Thread):
    """主屏连接：收到句子自动回报（对应浏览器主屏页）。"""

    def __init__(self):
        super().__init__(daemon=True)
        self.conn = None

    def run(self):
        req = urllib.request.Request(f"{BASE}/api/stream/main")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                event_type = None
                for raw in resp:
                    line = raw.decode().strip()
                    if line.startswith("event:"):
                        event_type = line.split(":", 1)[1].strip()
                    elif line.startswith("data:"):
                        d = json.loads(line.split(":", 1)[1].strip())
                        if event_type == "hello":
                            self.conn = d["conn"]
                            if d["index"] >= 0:
                                self._ack(d["index"])
                        elif event_type == "line":
                            self._ack(d["index"])
                    elif line == "":
                        event_type = None
        except Exception:
            pass

    def _ack(self, index):
        http("POST", "/api/screen/main/ack", {"conn": self.conn, "index": index})


def show_feedback(title):
    state = http("GET", "/api/state")
    print(f"\n  👀 场控视角（{title}）：")
    for label, key in (("当前稿", "current"), ("上一份稿", "previous")):
        draft = state["feedback"][key]
        if not draft:
            continue
        rows = [f"第{it['index'] + 1}句 待阅{it['pending']}/共{it['total']}"
                for it in draft["items"] if it["total"] > 0]
        print(f"     {label}（第{draft['draft_id']}稿）："
              + ("；".join(rows) if rows else "暂无票"))


def vote(audience_id, draft_id, index, note):
    """观众点击「这句太快」：提交的是自己屏幕上正显示的那一稿、那一句。"""
    resp = http("POST", "/api/feedback",
                {"audience_id": audience_id, "draft_id": draft_id, "index": index})
    print(f"  🖱  观众{audience_id[-1]}点「这句太快」（{note}，归属第{draft_id}稿"
          f"第{index + 1}句）-> {resp.get('message') or ('待阅 ' + str(resp.get('pending')) + ' 票')}")


def advance(token):
    resp = http("POST", "/api/advance", {"token": token})
    print(f"  🎬 场控翻到下一句（当前第 {resp['index'] + 1} 句）")
    time.sleep(0.4)  # 等主屏自动回报


def main():
    print("=" * 66)
    print("演示：迟到的意见 & 已阅时有新票")
    print("=" * 66)

    print("\n【准备】副屏停用（单屏演示），主屏上线，场控加载第 1 份稿")
    http("POST", "/api/screen/sub/disable")
    main_scr = MainScreenSSE()
    main_scr.start()
    time.sleep(0.5)
    resp = http("POST", "/api/lines",
                {"lines": "第一句：夜空中最亮的星\n第二句：能否听清\n第三句：那仰望的人"})
    draft1 = resp["draft_id"]
    print(f"  🎬 场控加载台词 3 句（第 {draft1} 稿）")

    audience = AudienceSSE()  # 观众席（甲、乙、丙共用一块演示字幕屏）
    audience.start()
    time.sleep(0.5)

    print("\n【场景一】翻句后才收到的迟到意见，照样归到原句")
    advance("demo-1-1")  # 开播第 1 句
    seen = audience.current
    print(f"  📺 观众屏幕正显示：第{seen[0]}稿第{seen[1] + 1}句「{seen[2]}」")
    print("  …观众甲犹豫了一下，场控已经翻句，甲的点击才送达服务器…")
    advance("demo-1-2")  # 场控翻到第 2 句
    vote("观众甲", *seen[:2], note="点击时看到的是第 1 句，翻句后才送达")
    show_feedback("当前已播第 2 句，迟到票归到第 1 句")

    print("\n【场景二】标「已阅」时只标记已计入的票，后来到的仍待阅")
    vote("观众乙", draft1, 0, note="第 1 句")
    show_feedback("第 1 句待阅 2 票")
    resp = http("POST", "/api/feedback/read", {"draft_id": draft1, "index": 0})
    print(f"  ✅ 场控对第 1 句点「已阅」（标记 {resp['marked']} 票）")
    show_feedback("已阅后")
    print("  …已阅之后，观众丙对第 1 句的迟到票才送达…")
    vote("观众丙", draft1, 0, note="已阅之后才送达的迟到票")
    show_feedback("新票仍是待阅（待阅 1 / 共 3）")

    print("\n【场景三】换稿后才收到的意见，归到上一份稿；更早的稿停止收票")
    resp = http("POST", "/api/lines", {"lines": "新稿第一句：全新的开场\n新稿第二句：继续"})
    draft2 = resp["draft_id"]
    print(f"  🎬 场控换稿（第 {draft2} 稿），回到未开播状态")
    time.sleep(0.3)
    vote("观众甲", draft1, 2, note="换稿前看到的是旧稿第 3 句，换稿后才送达")
    show_feedback("迟到票归到上一份稿第 3 句")
    resp = http("POST", "/api/lines", {"lines": "第三稿唯一一句"})
    draft3 = resp["draft_id"]
    print(f"  🎬 场控再次换稿（第 {draft3} 稿）")
    try:
        http("POST", "/api/feedback",
             {"audience_id": "观众丁", "draft_id": draft1, "index": 0})
    except urllib.error.HTTPError as e:
        msg = json.loads(e.read().decode())["error"]
        print(f"  🖱  观众丁提交第 {draft1} 稿的票 -> 被拒（{e.code}）：{msg}")
    show_feedback("更早的稿已停止收票")

    print("\n【场景四】同一浏览器对同一稿同一句只计一票")
    vote("观众甲", draft2, 0, note="对上一份稿第 1 句第一次点击")
    vote("观众甲", draft2, 0, note="重复点击同一稿同一句")
    show_feedback("重复点击不重复计票")

    print("\n演示结束。场控页 http://localhost:8000/ 的「④ 观众反馈」可看到以上票数。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
