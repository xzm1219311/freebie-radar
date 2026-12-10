#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
羊毛雷达站 + TG 管家机器人（合并版 v2）

功能：
  1. 每 30 分钟轮询一批公开来源（无需登录）：
     - node-pipeline 在用的订阅仓库（GitHub commits）
     - FlClash / mihomo 的 GitHub releases
     - Hax 免费 VPS 建机页（Data Center 下拉出现新机房 = 有库存信号）
     - 小何的博客 blog.imxiaohe.com（新文章）
  2. 新发现写入 findings.jsonl，并通过 Telegram 机器人主动推送。
  3. 机器人命令：/start 登记推送目标，/latest 看最近发现，/status 看各源状态。
  4. 附带产物：本地 digest.html（最近 30 天发现汇总，可有可无）。

v2 修订（针对 2026-12-10 首轮部署实测）：
  - 每个来源单独线程 + 45 秒硬截止：某个源慢/挂死只跳过它，不拖住整轮扫描。
  - http_get 读上限 1 MB、超时 15 秒，防止慢速滴流把 read() 无限拖住。
  - 全部日志 flush 输出，控制台能实时看到每个源的开始/完成/超时。
  - 扫描在独立线程里跑，与机器人长轮询互不阻塞。

凭据（都放在脚本同目录，绝不写进代码、绝不提交仓库）：
  - bot_token.txt : Telegram Bot Token（BotFather 给的）
  - chat_id.txt   : 推送目标 chat id（给 bot 发 /start 后自动写入）
  两个文件缺失时进入本地测试模式：照常扫描、写 findings.jsonl、
  在控制台打印“本应推送的内容”，不报错退出。

运行：
  python radar_bot.py          # 常驻（Altare 面板启动命令就填这个）
  python radar_bot.py --once   # 只跑一轮扫描就退出（本地测试用）

纯 Python 标准库，无第三方依赖。
"""

import html
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(BASE_DIR, "state.json")
FINDINGS_FILE = os.path.join(BASE_DIR, "findings.jsonl")
DIGEST_FILE = os.path.join(BASE_DIR, "digest.html")
BOT_TOKEN_FILE = os.path.join(BASE_DIR, "bot_token.txt")
CHAT_ID_FILE = os.path.join(BASE_DIR, "chat_id.txt")

SCAN_INTERVAL = 1800  # 30 分钟一轮
HTTP_TIMEOUT = 15
SOURCE_DEADLINE = 45  # 单个来源的硬截止（秒），超时跳过
MAX_BYTES = 1_000_000  # 单次响应读取上限
UA = "freebie-radar/1.0 (+personal watcher)"

# ---------------------------------------------------------------- 监控清单
# 内置名单只是兜底：每轮扫描前先从仓库拉 sources.json，拉不到才用这份。
# 扩源 = 改仓库里的 sources.json 并提交，机器人下一轮自动生效，不用重传脚本。
SOURCES_URL = "https://raw.githubusercontent.com/xzm1219311/freebie-radar/main/sources.json"
DEFAULT_REPOS = [
    "Au1rxx/free-vpn-subscriptions",
    "OgdenThomas/freesub",
    "oversizexl/FreeSubsCheck",
    "0xRadikal/Free-v2ray-Configs",
    "wzmwayne/proxy-node",
    "chenzhihan1751-cyber/node-sub-zixf",
    "Barabama/FreeNodes",
    "igareck/vpn-configs-for-russia",
    "aneek0/goida-vpn-configs",
    # 2026-12-10 扩源（X 帖 @hodu382759 的免费节点库清单，逐个核实当日仍在更新）
    "Pawdroid/Free-servers",
    "ermaozi/get_subscribe",
    "free18/v2ray",
    "ripaojiedian/freenode",
    "snakem982/proxypool",
    "zhuhaiuk/free-nodes",
    "haiwanai/free-nodes",
    "passionsu-su/free-nodes",
    "sunmiao4458/free-proxy-airport",
]
DEFAULT_RELEASES = [
    "chen08209/FlClash",
    "MetaCubeX/mihomo",
]
HAX_URL = "https://hax.co.id/create-vps/"
BLOG_URL = "https://blog.imxiaohe.com/"


def load_watchlist():
    """拉远程 sources.json 决定本轮监控名单；任何失败都回退内置名单。"""
    try:
        data = http_get_json(SOURCES_URL)
        repos = [r for r in data.get("repos", []) if isinstance(r, str) and "/" in r]
        releases = [r for r in data.get("releases", []) if isinstance(r, str) and "/" in r]
        if repos:
            return repos, releases
    except Exception as e:
        log("远程名单拉取失败（%s），用内置名单" % str(e)[:60])
    return list(DEFAULT_REPOS), list(DEFAULT_RELEASES)

STATE_LOCK = threading.Lock()


def log(msg):
    print(msg, flush=True)


# ---------------------------------------------------------------- 基础工具
def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def read_text_file(path):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


def load_state():
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {"sources": {}, "tg_offset": 0}


def save_state(state):
    with STATE_LOCK:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=1)
        os.replace(tmp, STATE_FILE)


def http_get(url, accept="*/*"):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
        data = resp.read(MAX_BYTES)
    return data.decode("utf-8", errors="replace")


def http_get_json(url):
    return json.loads(http_get(url, accept="application/vnd.github+json"))


def append_finding(finding):
    with open(FINDINGS_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(finding, ensure_ascii=False) + "\n")


def read_findings(limit=None):
    items = []
    try:
        with open(FINDINGS_FILE, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        items.append(json.loads(line))
                    except ValueError:
                        pass
    except OSError:
        pass
    if limit:
        items = items[-limit:]
    return items


# ---------------------------------------------------------------- 扫描逻辑
def mark(state, key, status, **fields):
    # 锁在 mark 内部获取：任何线程、任何调用点都安全，禁止在持锁时调用本函数
    with STATE_LOCK:
        src = state["sources"].setdefault(key, {})
        src["last_check"] = now_str()
        src["status"] = status
        src.update(fields)


def check_repo_commits(state, repo):
    """订阅仓库有新提交 -> 发现。首次见到只记基线，不报。
    用 github.com 的 commits.atom（网页通道），不用 api.github.com：
    未认证 API 每 IP 每小时只有 60 次，机房共享 IP 很容易被限流（403）。"""
    key = "repo:" + repo
    feed = http_get("https://github.com/%s/commits.atom" % repo, accept="application/atom+xml")
    m = re.search(r"<entry>(.*?)</entry>", feed, re.S)
    if not m:
        mark(state, key, "空响应")
        return []
    entry = m.group(1)
    idm = re.search(r"<id>[^<]*Commit/([0-9a-f]{40})</id>", entry)
    linkm = re.search(r'<link[^>]*href="([^"]+)"', entry)
    titlem = re.search(r"<title[^>]*>(.*?)</title>", entry, re.S)
    if not idm:
        mark(state, key, "解析失败")
        return []
    sha = idm.group(1)
    prev = state["sources"].get(key, {}).get("sha")
    mark(state, key, "OK", sha=sha)
    if prev is None or prev == sha:
        return []
    msg = html.unescape(titlem.group(1)).strip().splitlines()[0][:80] if titlem else ""
    return [{
        "ts": now_str(),
        "source": repo,
        "kind": "仓库更新",
        "title": "新提交：%s" % (msg or sha[:7]),
        "url": linkm.group(1) if linkm else ("https://github.com/" + repo),
    }]


def check_releases(state, repo):
    """新版本发布 -> 发现。同样走 releases.atom 网页通道，避开 API 限流。"""
    key = "release:" + repo
    feed = http_get("https://github.com/%s/releases.atom" % repo, accept="application/atom+xml")
    m = re.search(r"<entry>(.*?)</entry>", feed, re.S)
    if not m:
        mark(state, key, "暂无 release")
        return []
    entry = m.group(1)
    linkm = re.search(r'<link[^>]*href="([^"]+)"', entry)
    titlem = re.search(r"<title[^>]*>(.*?)</title>", entry, re.S)
    url = linkm.group(1) if linkm else ("https://github.com/%s/releases" % repo)
    tagm = re.search(r"/tag/(.+)$", url)
    tag = tagm.group(1) if tagm else (html.unescape(titlem.group(1)).strip() if titlem else url)
    prev = state["sources"].get(key, {}).get("tag")
    mark(state, key, "OK", tag=tag)
    if prev is None or prev == tag:
        return []
    return [{
        "ts": now_str(),
        "source": repo,
        "kind": "新版本",
        "title": "%s %s" % (repo.split("/")[-1], tag),
        "url": url,
    }]


def check_hax(state):
    """Hax 建机页：Data Center 下拉里出现基线之外的新机房 = 疑似放库存。
    注意：该页常有 Cloudflare 人机验证，静态抓取可能只拿到验证页，
    此时如实标记状态、不产生发现，下一轮再试。"""
    key = "page:hax"
    page = http_get(HAX_URL)
    if "<option" not in page.lower():
        mark(state, key, "被 Cloudflare 挡住，静态抓取看不到下拉（下轮重试）")
        return []
    # 优先只看 Data Center 那个下拉；认不出来时退回全页 option 集合
    dc_options = None
    for m in re.finditer(r"<select[^>]*>(.*?)</select>", page, re.I | re.S):
        tag = m.group(0)[:200]
        body = m.group(1)
        if re.search(r"data[-_ ]?center|location|dc\b", tag, re.I):
            dc_options = set()
            for om in re.finditer(r"<option[^>]*>(.*?)</option>", body, re.I | re.S):
                text = re.sub(r"<[^>]+>", "", om.group(1)).strip()
                if text and text.lower() not in ("-select-", "select", "请选择"):
                    dc_options.add(text)
            break
    options = dc_options if dc_options is not None else set()
    if dc_options is None:
        for m in re.finditer(r"<option[^>]*>(.*?)</option>", page, re.I | re.S):
            text = re.sub(r"<[^>]+>", "", m.group(1)).strip()
            if text and text.lower() not in ("-select-", "select", "请选择"):
                options.add(text)
    prev = state["sources"].get(key, {}).get("options")
    mark(state, key, "OK", options=sorted(options))
    if prev is None:
        return []
    new_opts = sorted(set(options) - set(prev))
    if not new_opts:
        return []
    return [{
        "ts": now_str(),
        "source": "Hax 免费 VPS",
        "kind": "库存信号",
        "title": "建机页出现新机房：%s" % "、".join(new_opts),
        "url": HAX_URL,
    }]


BLOG_FEED = "https://blog.imxiaohe.com/feeds/posts/default?alt=json&max-results=10"


def check_blog(state):
    """小何博客：用 Blogger 官方 JSON feed，新文章 = 没见过的文章链接。"""
    key = "page:blog"
    data = http_get_json(BLOG_FEED)
    posts = {}
    for entry in data.get("feed", {}).get("entry", []):
        title = (entry.get("title") or {}).get("$t", "").strip()
        for link in entry.get("link", []):
            if link.get("rel") == "alternate":
                posts[link["href"]] = title[:60]
                break
    prev = state["sources"].get(key, {}).get("seen")
    mark(state, key, "OK", seen=sorted(posts.keys())[-200:])
    if prev is None:
        return []
    prev_set = set(prev)
    return [{
        "ts": now_str(),
        "source": "小何的博客",
        "kind": "新文章",
        "title": posts[u],
        "url": u,
    } for u in sorted(posts.keys() - prev_set)]


def build_checks(repos, releases):
    checks = []
    for repo in repos:
        checks.append(("repo:" + repo, (lambda r: lambda st: check_repo_commits(st, r))(repo)))
    for repo in releases:
        checks.append(("release:" + repo, (lambda r: lambda st: check_releases(st, r))(repo)))
    checks.append(("page:hax", check_hax))
    checks.append(("page:blog", check_blog))
    return checks


def run_one_source(state, key, fn, box):
    """在工作线程里跑单个来源，结果放进 box。"""
    try:
        box["items"] = fn(state)
    except urllib.error.HTTPError as e:
        box["error"] = "HTTP %s" % e.code
    except Exception as e:
        box["error"] = "失败：%s" % str(e)[:60]


def run_scan(state, checks):
    """跑一轮全部来源，返回本轮新发现列表。
    全部来源并行起线程，每个来源 45 秒硬截止：
    单个源挂死只跳过它，一轮总时长不超过约一个截止时间。"""
    workers = []
    for key, fn in checks:
        box = {}
        t = threading.Thread(target=run_one_source, args=(state, key, fn, box), daemon=True)
        workers.append((key, t, box))
        t.start()
    new_items = []
    for key, t, box in workers:
        t.join(SOURCE_DEADLINE)
        if t.is_alive():
            mark(state, key, "超时（>%d 秒未响应，已跳过，下轮重试）" % SOURCE_DEADLINE)
            log("  · %s 超时，跳过" % key)
        elif "error" in box:
            mark(state, key, box["error"])
            log("  · %s %s" % (key, box["error"]))
        else:
            items = box.get("items") or []
            new_items.extend(items)
            log("  · %s 完成，新发现 %d 条" % (key, len(items)))
    for item in new_items:
        append_finding(item)
    return new_items


# ---------------------------------------------------------------- digest.html
def regenerate_digest():
    items = read_findings()
    cutoff = datetime.now() - timedelta(days=30)
    recent = []
    for it in reversed(items):
        try:
            t = datetime.strptime(it["ts"], "%Y-%m-%d %H:%M:%S")
        except (ValueError, KeyError):
            continue
        if t >= cutoff:
            recent.append(it)
    rows = "\n".join(
        '<li>[%s] <b>%s</b> · %s —— <a href="%s">%s</a></li>' % (
            html.escape(it.get("ts", "")), html.escape(it.get("kind", "")),
            html.escape(it.get("source", "")), html.escape(it.get("url", "")),
            html.escape(it.get("title", "")))
        for it in recent)
    doc = (
        "<!DOCTYPE html>\n<html lang=\"zh-CN\"><head><meta charset=\"utf-8\">"
        "<title>羊毛雷达站</title></head><body>"
        "<h1>羊毛雷达站 · 最近 30 天新发现</h1>"
        "<p>更新时间：%s，共 %d 条</p><ul>%s</ul></body></html>"
        % (now_str(), len(recent), rows or "<li>暂无</li>"))
    with open(DIGEST_FILE, "w", encoding="utf-8") as f:
        f.write(doc)


# ---------------------------------------------------------------- TG 机器人
BOT_TOKEN = read_text_file(BOT_TOKEN_FILE)
TG_API = "https://api.telegram.org/bot%s/" % BOT_TOKEN if BOT_TOKEN else ""


def tg_call(method, params, timeout=HTTP_TIMEOUT):
    data = urllib.parse.urlencode(params).encode("utf-8")
    req = urllib.request.Request(TG_API + method, data=data,
                                 headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", errors="replace"))


def get_chat_id():
    cid = read_text_file(CHAT_ID_FILE)
    return cid or None


def push_message(text):
    """把消息推给用户；无 token 或无 chat_id 时只打印（本地测试模式）。"""
    chat_id = get_chat_id()
    if not BOT_TOKEN or not chat_id:
        log("[本地测试模式] 本应推送给 %s 的内容：\n%s\n" % (chat_id or "(未登记 chat_id)", text))
        return
    try:
        tg_call("sendMessage", {"chat_id": chat_id, "text": text,
                                "disable_web_page_preview": "true"})
    except Exception as e:
        log("推送失败：%s" % e)


def format_findings(items):
    lines = ["🐑 羊毛雷达 · %d 条新发现" % len(items)]
    for it in items:
        lines.append("· [%s] %s：%s\n  %s" % (it["kind"], it["source"], it["title"], it["url"]))
    return "\n".join(lines)


def split_message(text, limit=3800):
    chunks, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > limit:
            chunks.append(cur)
            cur = line
        else:
            cur = cur + "\n" + line if cur else line
    if cur:
        chunks.append(cur)
    return chunks


def cmd_latest():
    items = read_findings(limit=10)
    if not items:
        return "还没有任何新发现。"
    lines = ["最近 %d 条新发现：" % len(items)]
    for it in reversed(items):
        lines.append("· %s [%s] %s：%s\n  %s" % (
            it["ts"], it["kind"], it["source"], it["title"], it["url"]))
    return "\n".join(lines)


def cmd_status(state):
    lines = ["各监控源状态（%s）：" % now_str()]
    with STATE_LOCK:
        sources = dict(state.get("sources", {}))
    if not sources:
        lines.append("尚未完成第一轮扫描。")
    for key in sorted(sources):
        s = sources[key]
        lines.append("· %s —— %s（最后检查 %s）" % (key, s.get("status", "?"), s.get("last_check", "?")))
    return "\n".join(lines)


def bot_loop(state):
    """长轮询 getUpdates，处理 /start /latest /status。"""
    log("机器人已启动（长轮询）。")
    while True:
        try:
            offset = state.get("tg_offset", 0)
            resp = tg_call("getUpdates", {"offset": offset, "timeout": 20}, timeout=30)
            for upd in resp.get("result", []):
                state["tg_offset"] = upd["update_id"] + 1
                msg = upd.get("message") or upd.get("edited_message") or {}
                text = (msg.get("text") or "").strip()
                chat = msg.get("chat") or {}
                chat_id = chat.get("id")
                if chat_id is None or not text.startswith("/"):
                    continue
                cmd = text.split()[0].split("@")[0].lower()
                if cmd == "/start":
                    with open(CHAT_ID_FILE, "w", encoding="utf-8") as f:
                        f.write(str(chat_id))
                    reply = ("已登记，这里就是羊毛雷达的推送目标。\n"
                             "有新发现我会主动发过来。\n"
                             "命令：/latest 最近发现，/status 各源状态")
                elif cmd == "/latest":
                    reply = cmd_latest()
                elif cmd == "/status":
                    reply = cmd_status(state)
                else:
                    reply = "可用命令：/latest 最近发现，/status 各源状态"
                for chunk in split_message(reply):
                    tg_call("sendMessage", {"chat_id": chat_id, "text": chunk,
                                            "disable_web_page_preview": "true"})
            save_state(state)
        except Exception as e:
            log("机器人轮询出错：%s（5 秒后重试）" % e)
            time.sleep(5)


# ---------------------------------------------------------------- 主流程
def scan_loop(state, once=False):
    while True:
        repos, releases = load_watchlist()
        checks = build_checks(repos, releases)
        log("[%s] 开始扫描 %d 个来源……" % (now_str(), len(checks)))
        new_items = run_scan(state, checks)
        save_state(state)
        try:
            regenerate_digest()
        except Exception as e:
            log("digest 生成失败：%s" % e)
        log("[%s] 扫描完成，新发现 %d 条。" % (now_str(), len(new_items)))
        if new_items:
            for chunk in split_message(format_findings(new_items)):
                push_message(chunk)
        if once:
            return
        time.sleep(SCAN_INTERVAL)


def main():
    once = "--once" in sys.argv
    state = load_state()
    if BOT_TOKEN:
        if not once:
            t = threading.Thread(target=bot_loop, args=(state,), daemon=True)
            t.start()
    else:
        log("未找到 bot_token.txt，进入本地测试模式（只扫描+打印，不推送）。")
    if not get_chat_id():
        log("未找到 chat_id.txt：机器人启动后，给 bot 发 /start 即可自动登记。")

    if once:
        scan_loop(state, once=True)
    else:
        # 扫描放独立线程，与机器人轮询互不阻塞
        t = threading.Thread(target=scan_loop, args=(state,), daemon=True)
        t.start()
        while True:
            time.sleep(3600)


if __name__ == "__main__":
    main()
