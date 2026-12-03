#!/usr/bin/env python3
"""观众反馈端到端测试：真实 HTTP + SSE 演练「这句太快」全部规则。

用法：先启动服务（python app.py），再运行 python tests/feedback_test.py
仅使用标准库。本测试会自行初始化（停用副屏、连接主屏、加载台词），
不依赖 smoke_test.py 的运行顺序。
"""
import json
import threading
import time
import urllib.request
import urllib.error

BASE = "http://127.0.0.1:8000"
PASS, FAIL = 0, 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def http(method, path, body=None, expect=200):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        payload = json.loads(e.read().decode())
        if e.code == expect:
            return e.code, payload
        raise AssertionError(f"{path} 期望 {expect} 实际 {e.code}: {payload}")


class SSEClient(threading.Thread):
    """最小 SSE 客户端：持续读取事件放入列表。"""

    def __init__(self, path):
        super().__init__(daemon=True)
        self.path = path
        self.events = []
        self.closed = threading.Event()
        self._resp = None

    def run(self):
        req = urllib.request.Request(f"{BASE}{self.path}")
        self._resp = urllib.request.urlopen(req, timeout=20)
        try:
            event_type = None
            for raw in self._resp:
                line = raw.decode().strip()
                if line.startswith("event:"):
                    event_type = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    data = json.loads(line.split(":", 1)[1].strip())
                    data["_event"] = event_type
                    self.events.append(data)
                elif line == "":
                    event_type = None
        except Exception:
            pass
        finally:
            self.closed.set()

    def hello(self):
        deadline = time.time() + 5
        while time.time() < deadline:
            for ev in self.events:
                if ev["_event"] == "hello":
                    return ev
            time.sleep(0.05)
        raise AssertionError("未收到 hello")

    def latest_line(self):
        lines = [ev for ev in self.events if ev["_event"] == "line"]
        return lines[-1] if lines else None

    def latest_lines_event(self):
        evs = [ev for ev in self.events if ev["_event"] == "lines"]
        return evs[-1] if evs else None

    def stop(self):
        try:
            self._resp.close()
        except Exception:
            pass
        self.closed.wait(timeout=3)


def wait_state(predicate, timeout=5):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, last = http("GET", "/api/state")
        if predicate(last):
            return last
        time.sleep(0.1)
    raise AssertionError(f"状态等待超时: {json.dumps(last, ensure_ascii=False)}")


def fb_item(state, which, index):
    draft = state["feedback"][which]
    assert draft is not None, f"feedback.{which} 为空"
    return draft["items"][index]


def advance_and_ack(token, main_conn, expect_index):
    """翻一句并让主屏确认，返回最新状态。"""
    status, data = http("POST", "/api/advance", {"token": token})
    assert status == 200 and data["index"] == expect_index, data
    http("POST", "/api/screen/main/ack", {"conn": main_conn, "index": expect_index})
    return wait_state(lambda s: s["index"] == expect_index and s["can_next"])


def main():
    print("⓪ 初始化：停用副屏、主屏上线、加载第 1 份稿")
    http("POST", "/api/screen/sub/disable")
    main_scr = SSEClient("/api/stream/main")
    main_scr.start()
    main_conn = main_scr.hello()["conn"]
    status, data = http("POST", "/api/lines",
                        {"lines": "第一句：开场\n第二句：推进\n第三句：高潮\n第四句：谢幕"})
    draft1 = data["draft_id"]
    check("加载台词返回稿号", status == 200 and isinstance(draft1, int), str(data))
    state = wait_state(lambda s: s["feedback"]["current"]
                       and s["feedback"]["current"]["draft_id"] == draft1)
    check("场控看到当前稿（每句 0 票）",
          len(state["feedback"]["current"]["items"]) == 4
          and all(it["total"] == 0 for it in state["feedback"]["current"]["items"]))

    print("① 观众页可访问，观众 SSE 独立接收字幕")
    with urllib.request.urlopen(BASE + "/audience", timeout=5) as resp:
        check("GET /audience -> 200", resp.status == 200)
    aud = SSEClient("/api/stream/audience")
    aud.start()
    hello = aud.hello()
    check("观众 hello 带稿号且未开播", hello["draft_id"] == draft1 and hello["index"] == -1,
          str(hello))
    state = wait_state(lambda s: s["audience_count"] >= 1)
    check("场控看到观众在线人数 >= 1", state["audience_count"] >= 1)

    print("② 开播第 1 句：观众收到字幕并投票")
    advance_and_ack("fb-token-1", main_conn, 0)
    time.sleep(0.4)
    line = aud.latest_line()
    check("观众收到第 1 句（带稿号）",
          line and line["index"] == 0 and line["draft_id"] == draft1, str(line))
    status, data = http("POST", "/api/feedback",
                        {"audience_id": "aud-A", "draft_id": draft1, "index": 0})
    check("观众 A 投票成功", status == 200 and data["ok"] and not data["duplicate"]
          and data["pending"] == 1, str(data))
    state = wait_state(lambda s: fb_item(s, "current", 0)["pending"] == 1)
    check("场控看到第 1 句待阅 1 票", fb_item(state, "current", 0)["total"] == 1)

    print("③ 同一浏览器对同一稿同一句只计一票")
    status, data = http("POST", "/api/feedback",
                        {"audience_id": "aud-A", "draft_id": draft1, "index": 0})
    check("重复投票返回 duplicate", status == 200 and data["duplicate"] is True, str(data))
    state = wait_state(lambda s: fb_item(s, "current", 0)["total"] == 1)
    check("票数仍为 1", fb_item(state, "current", 0)["pending"] == 1)
    http("POST", "/api/feedback", {"audience_id": "aud-B", "draft_id": draft1, "index": 0})
    state = wait_state(lambda s: fb_item(s, "current", 0)["pending"] == 2)
    check("另一位观众投票后待阅 2 票", fb_item(state, "current", 0)["total"] == 2)

    print("④ 翻句后才收到的迟到票，照样归到原句")
    advance_and_ack("fb-token-2", main_conn, 1)  # 场控已播第 2 句
    status, data = http("POST", "/api/feedback",
                        {"audience_id": "aud-C", "draft_id": draft1, "index": 0})
    check("迟到票仍归到第 1 句", status == 200 and data["ok"] and data["pending"] == 3,
          str(data))
    state = wait_state(lambda s: fb_item(s, "current", 0)["pending"] == 3)
    check("第 1 句待阅 3 票（当前已播第 2 句）",
          fb_item(state, "current", 0)["total"] == 3
          and fb_item(state, "current", 1)["total"] == 0
          and state["index"] == 1)

    print("⑤ 已阅只标记已计入的票，后来到的仍待阅")
    status, data = http("POST", "/api/feedback/read",
                        {"draft_id": draft1, "index": 0})
    check("已阅成功，标记 3 票", status == 200 and data["marked"] == 3
          and data["pending"] == 0, str(data))
    state = wait_state(lambda s: fb_item(s, "current", 0)["pending"] == 0)
    check("已阅后待阅清零、总票保留",
          fb_item(state, "current", 0)["total"] == 3)
    # 已阅之后又有迟到票到达
    status, data = http("POST", "/api/feedback",
                        {"audience_id": "aud-D", "draft_id": draft1, "index": 0})
    check("已阅后新票仍计入", status == 200 and data["ok"] and data["pending"] == 1,
          str(data))
    state = wait_state(lambda s: fb_item(s, "current", 0)["pending"] == 1)
    item = fb_item(state, "current", 0)
    check("新票保持待阅（待阅 1 / 共 4）",
          item["pending"] == 1 and item["total"] == 4, str(item))

    print("⑥ 换稿：迟到的票归到上一份稿；更早的稿停止收票")
    status, data = http("POST", "/api/lines", {"lines": "新稿第一句\n新稿第二句"})
    draft2 = data["draft_id"]
    check("换稿后稿号 +1", draft2 == draft1 + 1, str(data))
    time.sleep(0.3)
    check("观众收到换稿通知", aud.latest_lines_event()
          and aud.latest_lines_event()["draft_id"] == draft2)
    state = wait_state(lambda s: s["feedback"]["previous"]
                       and s["feedback"]["previous"]["draft_id"] == draft1)
    check("场控同时看到当前稿和上一份稿",
          state["feedback"]["current"]["draft_id"] == draft2
          and state["feedback"]["previous"]["items"][0]["pending"] == 1)
    # 换稿后才收到的票：归到上一份稿的原句
    status, data = http("POST", "/api/feedback",
                        {"audience_id": "aud-E", "draft_id": draft1, "index": 2})
    check("换稿后迟到票归到上一份稿第 3 句", status == 200 and data["ok"], str(data))
    state = wait_state(lambda s: fb_item(s, "previous", 2)["pending"] == 1)
    check("上一份稿第 3 句待阅 1 票", fb_item(state, "previous", 2)["total"] == 1)
    # 新稿开播，正常投票
    advance_and_ack("fb-token-3", main_conn, 0)
    http("POST", "/api/feedback", {"audience_id": "aud-A", "draft_id": draft2, "index": 0})
    state = wait_state(lambda s: fb_item(s, "current", 0)["pending"] == 1)
    check("新稿当前句正常收票", fb_item(state, "current", 0)["total"] == 1)
    # 再换一份稿：第 1 份稿停止收票
    status, data = http("POST", "/api/lines", {"lines": "第三稿第一句\n第三稿第二句"})
    draft3 = data["draft_id"]
    status, data = http("POST", "/api/feedback",
                        {"audience_id": "aud-F", "draft_id": draft1, "index": 0},
                        expect=410)
    check("更早的稿拒收并提示", status == 410 and data["stopped"] is True
          and "停止收集" in data["error"], str(data))
    state = wait_state(lambda s: s["feedback"]["current"]
                       and s["feedback"]["current"]["draft_id"] == draft3)
    check("场控只保留当前稿和上一份稿",
          state["feedback"]["previous"]["draft_id"] == draft2)
    status, data = http("POST", "/api/feedback",
                        {"audience_id": "aud-F", "draft_id": draft2, "index": 1})
    check("上一份稿仍可投票", status == 200 and data["ok"], str(data))

    print("⑦ 参数校验")
    status, data = http("POST", "/api/feedback",
                        {"draft_id": draft3, "index": 0}, expect=400)
    check("缺 audience_id 被拒", status == 400, str(data))
    status, data = http("POST", "/api/feedback",
                        {"audience_id": "aud-G", "draft_id": draft3, "index": 99},
                        expect=400)
    check("句下标越界被拒", status == 400, str(data))
    status, data = http("POST", "/api/feedback",
                        {"audience_id": "aud-G", "draft_id": draft3 + 5, "index": 0},
                        expect=400)
    check("未来稿号被拒", status == 400, str(data))

    print("⑧ 观众不干扰主副屏确认规则")
    status, data = http("POST", "/api/advance", {"token": "fb-token-4"})
    check("第三稿开播第 1 句", status == 200 and data["index"] == 0, str(data))
    status, data = http("POST", "/api/advance", {"token": "fb-token-5"}, expect=409)
    check("主屏未确认时翻页仍被拦（观众连接不算确认）",
          status == 409 and "主屏" in data["error"], str(data))
    http("POST", "/api/screen/main/ack", {"conn": main_conn, "index": 0})
    state = wait_state(lambda s: s["can_next"])
    check("主屏确认后恢复可翻页", state["can_next"])

    aud.stop()
    main_scr.stop()
    http("POST", "/api/screen/sub/enable")  # 还原副屏默认启用状态，不影响其他测试
    print(f"\n结果：通过 {PASS} 项，失败 {FAIL} 项")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
