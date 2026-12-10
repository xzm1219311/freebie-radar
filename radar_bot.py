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
from datetime import datetime, timedelta, timezone

CST = timezone(timedelta(hours=8))  # 北京时间（容器是 UTC，统一换算成 CST 给用户看）

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(BASE_DIR, "state.json")
FINDINGS_FILE = os.path.join(BASE_DIR, "findings.jsonl")
DIGEST_FILE = os.path.join(BASE_DIR, "digest.html")
BOT_TOKEN_FILE = os.path.join(BASE_DIR, "bot_token.txt")
CHAT_ID_FILE = os.path.join(BASE_DIR, "chat_id.txt")

SCAN_INTERVAL = 1800  # 30 分钟一轮
HTTP_TIMEOUT = 15
SOURCE_DEADLINE = 90  # 单个来源的硬截止（秒），超时跳过
MAX_BYTES = 1_000_000  # 单次响应读取上限
UA = "freebie-radar/1.0 (+personal watcher)"
BROWSER_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/126.0 Safari/537.36")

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
    """拉远程 sources.json 决定本轮监控名单和节奏配置；任何失败都回退内置默认值。
    返回 (repos, releases, cfg)。改节奏不用重传脚本：改 sources.json 里的
    scan_interval_minutes（扫描间隔分钟）和 daily_push_hour（每日汇总的北京时间点）即可。"""
    cfg = {"scan_interval_minutes": 120, "daily_push_hour": 21,
           "x_queries": ["site:x.com 免费 VPS", "site:x.com 免费节点 订阅",
                         "site:x.com 白嫖 服务器", "site:x.com 免费 eSIM",
                         "site:x.com 免费域名"]}
    try:
        data = http_get_json(SOURCES_URL)
        repos = [r for r in data.get("repos", []) if isinstance(r, str) and "/" in r]
        releases = [r for r in data.get("releases", []) if isinstance(r, str) and "/" in r]
        for k in ("scan_interval_minutes", "daily_push_hour"):
            if isinstance(data.get(k), int) and data[k] > 0:
                cfg[k] = data[k]
        if isinstance(data.get("x_queries"), list):
            qs = [q for q in data["x_queries"] if isinstance(q, str) and q]
            if qs:
                cfg["x_queries"] = qs
        if repos:
            return repos, releases, cfg
    except Exception as e:
        log("远程名单拉取失败（%s），用内置名单" % str(e)[:60])
    return list(DEFAULT_REPOS), list(DEFAULT_RELEASES), cfg

STATE_LOCK = threading.Lock()


def log(msg):
    print(msg, flush=True)


# ---------------------------------------------------------------- 基础工具
def now_str():
    return datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S")


def now_dt():
    return datetime.now(CST)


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


def http_get(url, accept="*/*", timeout=HTTP_TIMEOUT):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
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


# ---------------------------------------------------------------- X 羊毛帖收集
# X 不让未登录批量抓：时间线接口会被限流，官方搜索要登录。
# 落地方案：DuckDuckGo 网页搜索 site:x.com 找帖子链接（免登录），
# 再用 api.fxtwitter.com 逐条读全文（xread 同款通道），关键词过滤后入库。
# 覆盖率受搜索引擎索引影响，会有漏检；用户也可以把帖子链接直接发给机器人收录。
X_KEYWORDS = ["免费", "白嫖", "羊毛", "订阅", "节点", "VPS", "机场", "VPN",
              "eSIM", "域名", "领取", "公益", "服务器", "流量", "优惠", "折扣", "送"]
X_POST_CAP = 6  # 每轮最多读几条新帖，控制时长


def fetch_x_post(account, pid):
    """读一条 X 帖子全文。返回 (ok, info|错误说明)。"""
    try:
        data = http_get_json("https://api.fxtwitter.com/%s/status/%s" % (account, pid))
    except Exception as e:
        return False, "读取失败：%s" % str(e)[:60]
    if data.get("code") != 200 or "tweet" not in data:
        return False, "帖子不存在或已删除"
    t = data["tweet"]
    author = t.get("author") or {}
    return True, {
        "text": (t.get("text") or "").strip(),
        "handle": author.get("screen_name") or account,
        "name": author.get("name") or "",
        "url": t.get("url") or ("https://x.com/%s/status/%s" % (account, pid)),
        "likes": t.get("likes"), "views": t.get("views"),
    }


def ddg_x_links(query):
    """用 DuckDuckGo 网页版搜 site:x.com，返回 [(account, post_id), ...]。"""
    url = "https://html.duckduckgo.com/html/?q=" + urllib.parse.quote(query)
    req = urllib.request.Request(url, headers={"User-Agent": BROWSER_UA})
    with urllib.request.urlopen(req, timeout=10) as resp:
        body = resp.read(MAX_BYTES).decode("utf-8", errors="replace")
    found, seen = [], set()

    def take(account, pid):
        if pid not in seen:
            seen.add(pid)
            found.append((account, pid))

    for m in re.finditer(r"uddg=([^&\"]+)", body):
        u = urllib.parse.unquote(m.group(1))
        mm = re.search(r"(?:x|twitter)\.com/([A-Za-z0-9_]+)/status/(\d+)", u)
        if mm:
            take(mm.group(1), mm.group(2))
    for account, pid in re.findall(r"(?:x|twitter)\.com/([A-Za-z0-9_]+)/status/(\d+)", body):
        take(account, pid)
    return found


def x_post_to_finding(info):
    text = re.sub(r"\s+", " ", info["text"])
    return {
        "ts": now_str(),
        "source": "X · @%s" % info["handle"],
        "kind": "羊毛帖",
        "title": text[:70],
        "url": info["url"],
    }


def check_x_search(state, queries):
    """搜 X 上的羊毛帖：新帖子读全文，命中关键词才入库。首次只记基线。"""
    key = "x:search"
    prev_seen = state["sources"].get(key, {}).get("seen")
    seen = list(prev_seen or [])
    seen_set = set(seen)
    candidates = []
    for q in queries:
        try:
            for account, pid in ddg_x_links(q):
                if pid not in seen_set and pid not in [c[1] for c in candidates]:
                    candidates.append((account, pid))
        except Exception:
            pass  # 单个查询失败不拖垮整轮，下面统一看结果
    findings = []
    read_count = 0
    for account, pid in candidates:
        seen_set.add(pid)
        seen.append(pid)
        if prev_seen is None:
            continue  # 首轮只记基线
        if read_count >= X_POST_CAP:
            continue
        read_count += 1
        ok, info = fetch_x_post(account, pid)
        if not ok:
            continue
        if len(info["text"]) >= 30 and any(k in info["text"] for k in X_KEYWORDS):
            findings.append(x_post_to_finding(info))
    if not candidates and prev_seen is not None:
        mark(state, key, "本轮搜索无结果（可能被搜索引擎限流，下轮重试）", seen=seen[-800:])
    else:
        mark(state, key, "OK", seen=seen[-800:])
    return findings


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


def build_checks(repos, releases, x_queries=None):
    checks = []
    for repo in repos:
        checks.append(("repo:" + repo, (lambda r: lambda st: check_repo_commits(st, r))(repo)))
    for repo in releases:
        checks.append(("release:" + repo, (lambda r: lambda st: check_releases(st, r))(repo)))
    checks.append(("page:hax", check_hax))
    checks.append(("page:blog", check_blog))
    if x_queries:
        checks.append(("x:search", (lambda qs: lambda st: check_x_search(st, qs))(list(x_queries))))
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
    cutoff = now_dt().replace(tzinfo=None) - timedelta(days=30)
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


def tg_api_json(method, payload, timeout=HTTP_TIMEOUT):
    """用 JSON 方式调 Bot API（按钮、菜单等复杂结构只能走 JSON）。"""
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(TG_API + method, data=data,
                                 headers={"User-Agent": UA, "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", errors="replace"))


def inline_kb(home_btn=False):
    """消息下方的内联按钮（点一下原地翻页，和成熟机器人一样）。"""
    rows = [[{"text": "📋 最近发现", "callback_data": "latest"},
             {"text": "📊 各源状态", "callback_data": "status"}],
            [{"text": "📰 今日汇总", "callback_data": "digest"},
             {"text": "📡 监控名单", "callback_data": "sources"}]]
    if home_btn:
        rows.append([{"text": "🔙 返回主页", "callback_data": "home"}])
    return {"inline_keyboard": rows}


def tg_send(chat_id, text, buttons=False, home_btn=False):
    payload = {"chat_id": chat_id, "text": text, "disable_web_page_preview": True}
    if buttons:
        payload["reply_markup"] = inline_kb(home_btn=home_btn)
    return tg_api_json("sendMessage", payload)


def tg_edit(chat_id, msg_id, text, home_btn=True):
    payload = {"chat_id": chat_id, "message_id": msg_id, "text": text,
               "disable_web_page_preview": True, "reply_markup": inline_kb(home_btn=home_btn)}
    return tg_api_json("editMessageText", payload)


def get_chat_id():
    cid = read_text_file(CHAT_ID_FILE)
    return cid or None


def push_message(text, keyboard=False):
    """把消息推给用户；无 token 或无 chat_id 时只打印（本地测试模式）。"""
    chat_id = get_chat_id()
    if not BOT_TOKEN or not chat_id:
        log("[本地测试模式] 本应推送给 %s 的内容：\n%s\n" % (chat_id or "(未登记 chat_id)", text))
        return
    try:
        tg_send(int(chat_id), text, buttons=keyboard)
    except Exception as e:
        log("推送失败：%s" % e)


KIND_ICON = {"仓库更新": "📦", "新版本": "🚀", "库存信号": "🎯", "新文章": "📰", "羊毛帖": "📣"}
KIND_ORDER = ["库存信号", "羊毛帖", "新版本", "新文章", "仓库更新"]


def format_items_grouped(items, show_date=False):
    """按类型分组排版一组发现。"""
    by_kind = {}
    for it in items:
        by_kind.setdefault(it.get("kind", "其他"), []).append(it)
    lines = []
    for kind in KIND_ORDER + [k for k in by_kind if k not in KIND_ORDER]:
        group = by_kind.get(kind)
        if not group:
            continue
        lines.append("%s %s（%d）" % (KIND_ICON.get(kind, "·"), kind, len(group)))
        for it in group:
            when = it["ts"] if show_date else it["ts"][11:16]
            lines.append("  %s %s：%s" % (when, it["source"], it["title"]))
            lines.append("  %s" % it["url"])
    return "\n".join(lines)


def format_alert(items):
    lines = ["🐑 羊毛雷达 · %d 条新发现" % len(items), format_items_grouped(items)]
    return "\n".join(lines)


def collect_undigested(state):
    """上次汇总之后积攒的发现（按时间顺序）。"""
    cutoff = state.get("last_digest_ts", "")
    return [it for it in read_findings() if it.get("ts", "") > cutoff]


def send_digest(state, header=None):
    """把积攒的发现打包成一份汇总推送，并推进汇总游标。返回条数。"""
    items = collect_undigested(state)
    today = now_dt().strftime("%Y-%m-%d")
    if items:
        shown = items[-50:]
        extra = len(items) - len(shown)
        title = header or ("🐑 羊毛雷达日报 · %s" % today)
        body = format_items_grouped(shown, show_date=True)
        if extra > 0:
            body += "\n……另有 %d 条较早的未列出，用 /latest 看最近 10 条" % extra
        text = "%s\n共 %d 条新发现\n\n%s" % (title, len(items), body)
    else:
        text = "🐑 羊毛雷达日报 · %s\n今天暂时没有新发现，雷达运行正常。" % today
    for chunk in split_message(text):
        push_message(chunk, keyboard=True)
    state["last_digest_ts"] = now_str()
    state["last_digest_date"] = today
    save_state(state)
    return len(items)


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


def home_text(state):
    """主页卡片：机器人的门面，配内联按钮翻页。"""
    with STATE_LOCK:
        sources = dict(state.get("sources", {}))
    last = max((s.get("last_check", "") for s in sources.values()), default="—")
    pending = len(collect_undigested(state))
    bad = sum(1 for s in sources.values() if s.get("status") != "OK")
    return ("🐑 羊毛雷达 · 主页\n"
            "━━━━━━━━━━━━━\n"
            "📡 监控源：%d 个（%s）\n"
            "🕐 上次扫描：%s\n"
            "📥 待汇总发现：%d 条\n"
            "📰 日报：每天 21:00 自动发\n"
            "⏱ 扫描：每 2 小时一轮\n"
            "━━━━━━━━━━━━━\n"
            "点下面的按钮翻页看，或直接发命令。") % (
        len(sources), "全部正常" if bad == 0 else "%d 个异常" % bad, last, pending)


def route_view(data, state):
    """内联按钮点选 -> 对应页面文本（digest 返回 None，单独处理）。"""
    if data == "latest":
        return cmd_latest()
    if data == "status":
        return cmd_status(state)
    if data == "sources":
        return cmd_sources(state)
    if data == "home":
        return home_text(state)
    return None


HELP_TEXT = ("🐑 羊毛雷达 · 命令一览\n"
             "📋 /latest —— 最近 10 条发现\n"
             "📰 /digest —— 立刻发一份未汇总的发现合集\n"
             "📊 /status —— 各监控源状态\n"
             "📡 /sources —— 当前监控名单\n"
             "❓ /help —— 本说明\n"
             "📣 在 X 上刷到羊毛帖，把帖子链接直接发给我，我会读取整理、存进雷达。\n"
             "平时不用管：雷达每 2 小时扫一轮，每天 21:00 发日报；"
             "只有 Hax 放库存这类急信号会即时推送。")


def cmd_latest():
    items = read_findings(limit=10)
    if not items:
        return "还没有任何新发现。"
    return "📋 最近 %d 条发现\n\n%s" % (
        len(items), format_items_grouped(list(reversed(items)), show_date=True))


def cmd_status(state):
    lines = ["📊 各监控源状态 · %s" % now_str()]
    with STATE_LOCK:
        sources = dict(state.get("sources", {}))
    if not sources:
        lines.append("尚未完成第一轮扫描。")
        return "\n".join(lines)
    groups = [("📦 订阅仓库", "repo:"), ("🚀 版本发布", "release:"), ("🌐 页面", "page:"), ("📣 X 羊毛帖", "x:")]
    for title, prefix in groups:
        keys = sorted(k for k in sources if k.startswith(prefix))
        if not keys:
            continue
        lines.append("\n%s" % title)
        for key in keys:
            s = sources[key]
            st = s.get("status", "?")
            icon = "✅" if st == "OK" else ("🛡" if "Cloudflare" in st else "⚠️")
            lines.append("%s %s —— %s" % (icon, key[len(prefix):], st))
    return "\n".join(lines)


def cmd_sources(state):
    repos, releases, cfg = load_watchlist()
    n_x = len(cfg.get("x_queries") or [])
    lines = ["📡 当前监控名单（共 %d 个源）" % (len(repos) + len(releases) + 2 + (1 if n_x else 0)),
             "⏱ 扫描间隔 %d 分钟 · 每日汇总 %s:00" % (cfg["scan_interval_minutes"], cfg["daily_push_hour"]),
             "\n📦 订阅仓库 %d 个" % len(repos)]
    lines += ["  · %s" % r for r in repos]
    lines.append("\n🚀 版本发布 %d 个" % len(releases))
    lines += ["  · %s" % r for r in releases]
    lines.append("\n🌐 页面 2 个\n  · Hax 建机页（库存信号）\n  · 小何的博客（新文章）")
    if n_x:
        lines.append("\n📣 X 羊毛帖搜索 %d 组关键词" % n_x)
        lines += ["  · %s" % q for q in cfg["x_queries"]]
    return "\n".join(lines)


def bot_loop(state):
    """长轮询 getUpdates，处理命令和内联按钮点选。"""
    log("机器人已启动（长轮询）。")
    try:
        tg_api_json("setMyCommands", {"commands": [
            {"command": "latest", "description": "📋 最近发现"},
            {"command": "digest", "description": "📰 今日汇总"},
            {"command": "status", "description": "📊 各源状态"},
            {"command": "sources", "description": "📡 监控名单"},
            {"command": "help", "description": "❓ 使用说明"},
        ]})
        log("命令菜单已注册（输入框左侧“菜单”按钮）。")
    except Exception as e:
        log("命令菜单注册失败：%s" % e)
    while True:
        try:
            offset = state.get("tg_offset", 0)
            resp = tg_call("getUpdates", {"offset": offset, "timeout": 20}, timeout=30)
            for upd in resp.get("result", []):
                state["tg_offset"] = upd["update_id"] + 1
                # ---- 内联按钮点选：原地翻页
                cq = upd.get("callback_query")
                if cq:
                    try:
                        tg_api_json("answerCallbackQuery", {"callback_query_id": cq["id"]})
                    except Exception:
                        pass
                    cmsg = cq.get("message") or {}
                    cchat = (cmsg.get("chat") or {}).get("id")
                    cmid = cmsg.get("message_id")
                    data = cq.get("data", "")
                    if cchat is not None and cmid is not None:
                        try:
                            if data == "digest":
                                send_digest(state, header="📰 羊毛雷达 · 今日汇总")
                                tg_edit(cchat, cmid, home_text(state), home_btn=False)
                            else:
                                view = route_view(data, state)
                                if view:
                                    tg_edit(cchat, cmid, view, home_btn=(data != "home"))
                        except Exception as e:
                            log("按钮翻页失败：%s" % e)
                    continue
                # ---- 普通命令
                msg = upd.get("message") or upd.get("edited_message") or {}
                text = (msg.get("text") or "").strip()
                chat = msg.get("chat") or {}
                chat_id = chat.get("id")
                if chat_id is None or not text:
                    continue
                # ---- 用户转发来的 X 帖子链接：读取整理后收录
                xm = re.search(r"(?:x|twitter)\.com/([A-Za-z0-9_]+)/status/(\d+)", text)
                if xm and not text.startswith("/"):
                    account, pid = xm.group(1), xm.group(2)
                    ok, info = fetch_x_post(account, pid)
                    if ok:
                        src = state["sources"].setdefault("x:search", {})
                        seen_list = src.setdefault("seen", [])
                        if pid not in seen_list:
                            seen_list.append(pid)
                            src["seen"] = seen_list[-800:]
                            append_finding(x_post_to_finding(info))
                        card = ("📣 已收录这条羊毛帖\n\n@%s（%s）\n%s\n\n%s\n"
                                "（会出现在今晚 21:00 的日报里；发 /latest 也能看到）"
                                % (info["handle"], info["name"],
                                   re.sub(r"\s+", " ", info["text"])[:300], info["url"]))
                        tg_send(chat_id, card, buttons=True, home_btn=True)
                    else:
                        tg_send(chat_id, "这条帖子暂时读不到：%s" % info)
                    save_state(state)
                    continue
                alias = {"📋 最近发现": "/latest", "📊 各源状态": "/status",
                         "📰 今日汇总": "/digest", "📡 监控名单": "/sources"}
                text = alias.get(text, text)
                if not text.startswith("/"):
                    continue
                cmd = text.split()[0].split("@")[0].lower()
                if cmd == "/start":
                    with open(CHAT_ID_FILE, "w", encoding="utf-8") as f:
                        f.write(str(chat_id))
                    tg_send(chat_id, "🐑 已登记，这里就是羊毛雷达的推送目标。\n\n" + home_text(state),
                            buttons=True)
                elif cmd == "/latest":
                    tg_send(chat_id, cmd_latest(), buttons=True, home_btn=True)
                elif cmd == "/status":
                    tg_send(chat_id, cmd_status(state), buttons=True, home_btn=True)
                elif cmd == "/sources":
                    tg_send(chat_id, cmd_sources(state), buttons=True, home_btn=True)
                elif cmd == "/digest":
                    send_digest(state, header="📰 羊毛雷达 · 手动汇总")
                elif cmd == "/help":
                    tg_send(chat_id, HELP_TEXT, buttons=True)
                else:
                    tg_send(chat_id, HELP_TEXT, buttons=True)
            save_state(state)
        except Exception as e:
            log("机器人轮询出错：%s（5 秒后重试）" % e)
            time.sleep(5)


# ---------------------------------------------------------------- 主流程
def scan_loop(state, once=False):
    while True:
        repos, releases, cfg = load_watchlist()
        checks = build_checks(repos, releases, cfg.get("x_queries"))
        log("[%s] 开始扫描 %d 个来源……" % (now_str(), len(checks)))
        new_items = run_scan(state, checks)
        save_state(state)
        try:
            regenerate_digest()
        except Exception as e:
            log("digest 生成失败：%s" % e)
        log("[%s] 扫描完成，新发现 %d 条。" % (now_str(), len(new_items)))
        # 即时推送只留给等不得的库存信号；其余攒进日报/手动汇总
        alerts = [it for it in new_items if it.get("kind") == "库存信号"]
        if alerts:
            for chunk in split_message(format_alert(alerts)):
                push_message(chunk, keyboard=True)
        if once:
            return
        # 每日汇总：到了设定时间且今天还没发过，就把攒下的发现打包推送
        now = now_dt()
        if now.hour >= cfg["daily_push_hour"] and state.get("last_digest_date") != now.strftime("%Y-%m-%d"):
            log("到每日汇总时间，推送日报。")
            send_digest(state)
        time.sleep(cfg["scan_interval_minutes"] * 60)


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
