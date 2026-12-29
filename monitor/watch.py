#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Bugcrowd in-scope GitHub 资产监听器（免服务器：GitHub Actions / 本机 cron 均可）。

两种数据源（自动选择）：
  1) GITHUB_TOKEN 存在 -> GitHub REST API（最可靠；Actions 自带 token，限额 1000/h）
  2) 无 token -> GitHub 公共 Atom 源（releases.atom / tags.atom / commits.atom，不占 API 配额）

监听内容：
  - 仓库级：新 Release、新 Tag、新推送(new commits)
  - 组织级（需 token）：组织新增仓库、组织内仓库新推送

用法：
  python3 watch.py --seed    # 首次建立基线，不发通知
  python3 watch.py           # 对比基线，有更新即推送
  python3 watch.py --dry-run # 只打印不推送

通知渠道（环境变量，配任意一个即可）：
  TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID
  NTFY_TOPIC [NTFY_URL]
  BARK_KEY [BARK_SERVER]
  SCKEY (Server酱 Turbo)
  DISCORD_WEBHOOK_URL
  WEBHOOK_URL (通用 JSON webhook)
  SMTP_HOST SMTP_PORT SMTP_USER SMTP_PASS SMTP_TO [SMTP_FROM]
可选：
  WATCH_COMMITS=1/0    Atom 模式下是否监听 commits.atom（默认 1）
  WATCH_PUSHES=1/0     API 模式下是否监听 pushed_at 变化（默认 1）
  WATCH_LIMIT=N        只检查前 N 个仓库（调试）
"""
import concurrent.futures as cf
import datetime
import html
import json
import os
import re
import smtplib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from email.mime.text import MIMEText

ROOT = os.path.dirname(os.path.abspath(__file__))
TARGETS_FILE = os.path.join(ROOT, "targets.json")
STATE_FILE = os.path.join(ROOT, "state.json")
ATOM = "{http://www.w3.org/2005/Atom}"
UA = "Mozilla/5.0 (compatible; bc-gh-watch/1.0)"
MAX_LIST = 300
API_BASE = "https://api.github.com"


def log(*a):
    print(*a, file=sys.stderr, flush=True)


def env(*names, default=None):
    for n in names:
        v = os.environ.get(n)
        if v:
            return v
    return default


def http_get(url, timeout=12, tries=2, headers=None):
    h = {"User-Agent": UA, "Accept": "*/*"}
    if headers:
        h.update(headers)
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers=h)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:  # noqa: PERF203
            last = e
            if e.code in (403, 429):
                log("GET %s -> HTTP %s (rate limit?)" % (url, e.code))
                return None
            if e.code == 404:
                return None
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.2 * (i + 1))
    log("GET failed:", url, repr(last))
    return None


def api_raw(path, token, etag=None, timeout=25):
    """GET 带 If-None-Match；304 不消耗 GitHub 配额，返回 (status, body, etag)。"""
    headers = {"Accept": "application/vnd.github+json", "User-Agent": UA}
    if token:
        headers["Authorization"] = "Bearer " + token
    if etag:
        headers["If-None-Match"] = etag
    req = urllib.request.Request(API_BASE + path, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read(), r.headers.get("ETag")
    except urllib.error.HTTPError as e:
        if e.code == 304:
            return 304, b"", etag or ""
        log("api_raw http error", e.code, path)
        return e.code, None, None
    except Exception as e:  # noqa: BLE001
        log("api_raw error", path, repr(e))
        return 0, None, None


def api(path, token, timeout=25):
    time.sleep(0.12)  # 轻微节流，避免 GitHub secondary rate limit
    headers = {"Accept": "application/vnd.github+json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = http_get(API_BASE + path, timeout=timeout, tries=2, headers=headers)
    if not data:
        return None
    try:
        return json.loads(data)
    except Exception as e:  # noqa: BLE001
        log("api json error:", path, e)
        return None


# ---------------- notifications ----------------

def _post(url, data, headers=None, timeout=20):
    h = {"User-Agent": UA}
    if headers:
        h.update(headers)
    req = urllib.request.Request(url, data=data, headers=h, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status
    except Exception as e:  # noqa: BLE001
        log("notify failed:", url, repr(e))
        return None


def ntfy_publish_one(topic, title, body, click=None, priority=None, tags=None, base=None):
    """ntfy 单条推送：用 Title/Click 头部，让手机通知一条一条分别显示。"""
    import urllib.request as _u
    b = (base or env("NTFY_URL", default="https://ntfy.sh") or "https://ntfy.sh").rstrip("/")
    url = b + "/" + urllib.parse.quote(topic)
    h = {"User-Agent": UA, "Content-Type": "text/plain; charset=utf-8"}
    if title:
        h["Title"] = title.encode("utf-8").decode("latin-1")   # ntfy 支持 UTF-8 title（raw bytes in header）
    if click:
        h["Click"] = click
    if priority:
        h["Priority"] = str(priority)
    if tags:
        h["Tags"] = tags
    req = _u.Request(url, data=(body or "").encode("utf-8")[:3500], headers=h, method="POST")
    try:
        with _u.urlopen(req, timeout=20) as r:
            return r.status
    except Exception as e:  # noqa: BLE001
        log("ntfy publish failed:", repr(e))
        return None


def notify(title, text):
    sent = []
    tg_token, tg_chat = env("TELEGRAM_BOT_TOKEN"), env("TELEGRAM_CHAT_ID")
    if tg_token and tg_chat:
        body = urllib.parse.urlencode(
            {"chat_id": tg_chat, "text": (title + "\n\n" + text)[:4000], "disable_web_page_preview": "true"}
        ).encode()
        if _post("https://api.telegram.org/bot%s/sendMessage" % tg_token, body,
                 {"Content-Type": "application/x-www-form-urlencoded"}) == 200:
            sent.append("telegram")
    topic = env("NTFY_TOPIC")
    if topic:
        base = (env("NTFY_URL", default="https://ntfy.sh") or "https://ntfy.sh").rstrip("/")
        _post(base + "/" + urllib.parse.quote(topic), (title + "\n" + text).encode()[:3500], {"Content-Type": "text/plain"})
        sent.append("ntfy")
    bark = env("BARK_KEY")
    if bark:
        base = env("BARK_SERVER", default="https://api.day.app") or "https://api.day.app"
        u = "%s/%s/%s/%s?group=bugcrowd-gh" % (
            base.rstrip("/"), urllib.parse.quote(bark), urllib.parse.quote(title[:120]), urllib.parse.quote(text[:1500]))
        http_get(u, timeout=15, tries=2)
        sent.append("bark")
    sckey = env("SCKEY")
    if sckey:
        body = urllib.parse.urlencode({"title": title[:100], "desp": "```\n" + text[:3500] + "\n```"}).encode()
        _post("https://sctapi.ftqq.com/%s.send" % sckey, body, {"Content-Type": "application/x-www-form-urlencoded"})
        sent.append("serverchan")
    disc = env("DISCORD_WEBHOOK_URL")
    if disc:
        _post(disc, json.dumps({"content": (title + "\n" + text)[:1900]}).encode(), {"Content-Type": "application/json"})
        sent.append("discord")
    wh = env("WEBHOOK_URL")
    if wh:
        _post(wh, json.dumps({"title": title, "text": text}).encode(), {"Content-Type": "application/json"})
        sent.append("webhook")
    shost, sto = env("SMTP_HOST"), env("SMTP_TO")
    if shost and sto:
        try:
            port = int(env("SMTP_PORT", default="587"))
            msg = MIMEText(text, "plain", "utf-8")
            msg["Subject"] = title
            msg["From"] = env("SMTP_FROM", default=env("SMTP_USER", default="watch@localhost"))
            msg["To"] = sto
            with smtplib.SMTP(shost, port, timeout=25) as s:
                s.starttls()
                if env("SMTP_USER"):
                    s.login(env("SMTP_USER"), env("SMTP_PASS", default=""))
                s.sendmail(msg["From"], [x.strip() for x in sto.split(",")], msg.as_string())
            sent.append("email")
        except Exception as e:  # noqa: BLE001
            log("smtp failed:", repr(e))
    if not sent:
        log("未配置通知渠道：本次只打印（可设 TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID、NTFY_TOPIC、BARK_KEY、SCKEY、DISCORD_WEBHOOK_URL）")
    else:
        log("notified via:", ",".join(sent))
    return sent


# ---------------- state ----------------

def load_state():
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return {"version": 2, "repos": {}, "orgs": {}}


def save_state(state):
    """只有内容真的变了才改 updated 时间戳 -> 避免每次轮询都产生一个 state 提交。"""
    prev = {}
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            prev = json.load(f)
    except Exception:  # noqa: BLE001
        prev = {}
    core = {k: v for k, v in state.items() if k != "updated"}
    prev_core = {k: v for k, v in prev.items() if k != "updated"}
    if core != prev_core or "updated" not in state:
        state["updated"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    else:
        state["updated"] = prev.get("updated") or state.get("updated")
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=1, sort_keys=True)


def merge_ids(old, new):
    out = list(new)
    seen = set(out)
    for x in old or []:
        if x not in seen:
            out.append(x)
    return out[:MAX_LIST]


# ---------------- Atom mode (no token) ----------------

KIND_URL = {
    "releases": "https://github.com/{repo}/releases.atom",
    "tags": "https://github.com/{repo}/tags.atom",
    "commits": "https://github.com/{repo}/commits.atom",
}


def parse_atom(data):
    if not data:
        return []
    try:
        root = ET.fromstring(data)
    except Exception as e:  # noqa: BLE001
        log("atom parse error:", e)
        return []
    out = []
    for e in root.findall(ATOM + "entry"):
        title = (e.findtext(ATOM + "title") or "").strip()
        link = ""
        for l in e.findall(ATOM + "link"):
            if l.get("rel") in (None, "alternate"):
                link = l.get("href") or ""
                break
        out.append({
            "id": (e.findtext(ATOM + "id") or "").strip(),
            "title": re.sub(r"\s+", " ", html.unescape(title)).strip(),
            "updated": (e.findtext(ATOM + "updated") or "").strip(),
            "link": link,
        })
    return out


def run_atom_mode(targets, state, seed, watch_commits, limit):
    repos = targets.get("repos") or []
    if limit:
        repos = repos[:limit]
    kinds = ["releases", "tags"] + (["commits"] if watch_commits else [])
    jobs = [(r, k, KIND_URL[k].format(repo=r)) for r in repos for k in kinds]

    def fetch(job):
        repo, kind, url = job
        return repo, kind, parse_atom(http_get(url))

    results = {}
    with cf.ThreadPoolExecutor(max_workers=8) as ex:
        for repo, kind, entries in ex.map(fetch, jobs):
            results[(repo, kind)] = entries

    alerts = []
    for (repo, kind), entries in results.items():
        st = state.setdefault("repos", {}).setdefault(repo, {})
        key = "atom_" + kind
        prev = st.get(key)
        ids = [e["id"] for e in entries if e.get("id")]
        if seed or prev is None:
            if ids:
                st[key] = merge_ids([], ids)
            continue
        seen = set(prev)
        new = [e for e in entries if e.get("id") and e["id"] not in seen]
        if new:
            alerts.append({"repo": repo, "kind": kind, "new": new})
        st[key] = merge_ids(prev, ids)
    return alerts, 0


# ---------------- API mode (token) ----------------

def run_api_mode(targets, state, seed, watch_commits, watch_pushes, limit, token, org_pushes=False):
    repos = targets.get("repos") or []
    if limit:
        repos = repos[:limit]
    alerts = []
    calls = 0

    def check_repo(repo):
        nonlocal calls
        st = state.setdefault("repos", {}).setdefault(repo, {})
        repo_alerts = []
        n = 0
        info = api("/repos/" + repo, token)
        n += 1
        if isinstance(info, dict):
            pushed = info.get("pushed_at") or ""
            if seed or "pushed_at" not in st:
                st["pushed_at"] = pushed
            elif watch_pushes and pushed and pushed > (st.get("pushed_at") or ""):
                repo_alerts.append({"kind": "push", "repo": repo, "text": "新提交推送 %s" % pushed,
                                    "link": "https://github.com/%s/commits" % repo})
                st["pushed_at"] = pushed
            elif pushed and pushed > (st.get("pushed_at") or ""):
                st["pushed_at"] = pushed

        rel = api("/repos/%s/releases?per_page=30" % repo, token)
        n += 1
        if isinstance(rel, list):
            ids = [str(r.get("id")) for r in rel]
            prev = st.get("release_ids")
            st["release_ids"] = merge_ids(prev or [], ids)
            if not seed and prev is not None:
                seen = set(prev)
                for r in rel:
                    if str(r.get("id")) not in seen:
                        repo_alerts.append({"kind": "release", "repo": repo,
                                            "text": "%s" % (r.get("name") or r.get("tag_name") or ""),
                                            "link": r.get("html_url") or ""})
        tags = api("/repos/%s/tags?per_page=30" % repo, token)
        n += 1
        if isinstance(tags, list):
            names = [t.get("name") for t in tags if t.get("name")]
            prev = st.get("tags")
            st["tags"] = merge_ids(prev or [], names)
            if not seed and prev is not None:
                seen = set(prev)
                for t in tags[:5]:
                    nm = t.get("name")
                    if nm and nm not in seen:
                        repo_alerts.append({"kind": "tag", "repo": repo, "text": nm,
                                            "link": "https://github.com/%s/releases/tag/%s" % (repo, nm)})
        if watch_commits:
            cm = api("/repos/%s/commits?per_page=5" % repo, token)
            n += 1
            if isinstance(cm, list) and cm:
                sha = cm[0].get("sha")
                prev = st.get("head_sha")
                if seed or prev is None:
                    st["head_sha"] = sha
                elif sha and sha != prev:
                    msg = ((cm[0].get("commit") or {}).get("message") or "").split("\n")[0][:100]
                    repo_alerts.append({"kind": "commit", "repo": repo, "text": msg,
                                        "link": cm[0].get("html_url") or ""})
                    st["head_sha"] = sha
        return repo_alerts, n

    with cf.ThreadPoolExecutor(max_workers=2) as ex:
        for res, n in ex.map(check_repo, repos):
            alerts.extend(res)
            calls += n

    # org level：全量分页扫描（之前只看最近 50 个，会漏掉大组织里久未推送的仓库）
    for org in targets.get("orgs") or []:
        ost = state.setdefault("orgs", {}).setdefault(org, {})
        created = api("/orgs/%s/repos?sort=created&direction=desc&per_page=100" % org, token)
        calls += 1
        if isinstance(created, list):
            names = [r.get("full_name") for r in created if r.get("full_name")]
            prev = ost.get("repos_seen")
            ost["repos_seen"] = merge_ids(prev or [], names) if prev is not None else names
            if not seed and prev is not None:
                seen = set(prev)
                for r in created:
                    if r.get("full_name") not in seen:
                        alerts.append({"kind": "new_repo", "repo": org,
                                       "text": "组织新增仓库 %s" % r.get("full_name"),
                                       "link": r.get("html_url") or ""})
        # 取该组织所有仓库（按 pushed 倒序分页，最多 30 页=3000 仓库）
        all_repos = []
        page = 1
        while page <= 30:
            chunk = api("/orgs/%s/repos?sort=pushed&direction=desc&per_page=100&page=%d" % (org, page), token)
            calls += 1
            if not isinstance(chunk, list) or not chunk:
                break
            all_repos.extend(chunk)
            if len(chunk) < 100:
                break
            page += 1
        if all_repos and not org_pushes:
            # 仅更新基线，不发组织级推送（大组织如 usnistgov/zendesk 每天上百次 push，会淹没消息）
            ost["pushed"] = {r.get("full_name"): (r.get("pushed_at") or "") for r in all_repos if r.get("full_name")}
            ost["scanned_repos"] = len(all_repos)
        elif all_repos:
            pushed_map = ost.get("pushed") or {}
            for r in all_repos:
                fn = r.get("full_name")
                pa = r.get("pushed_at") or ""
                if not fn:
                    continue
                old_pa = pushed_map.get(fn)
                pushed_map[fn] = pa
                if old_pa is not None and pa and pa > old_pa and not seed:
                    alerts.append({"kind": "push", "repo": fn, "text": "组织内仓库新推送 %s" % pa,
                                   "link": r.get("html_url") or "", "_org": True})
            ost["pushed"] = pushed_map
            ost["scanned_repos"] = len(all_repos)
    return alerts, calls


# ---------------- events mode (5-min fast poll + per-event push) ----------------

def _ev_push_alert(e, repo):
    p = e.get("payload") or {}
    ref = (p.get("ref") or "").replace("refs/heads/", "")
    head = p.get("head") or ""
    commits = p.get("commits") or []
    msg = ""
    if commits:
        msg = (commits[-1].get("message") or "").split("\n")[0][:120]
    size = p.get("size") or len(commits) or 1
    link = ("https://github.com/%s/commit/%s" % (repo, head)) if head else ("https://github.com/%s/commits" % repo)
    text = "%s · %d commit(s)" % (ref or "branch", size)
    if msg:
        text += " — " + msg
    return {"kind": "push", "repo": repo, "text": text, "link": link}


def _ev_release_alert(e, repo):
    p = e.get("payload") or {}
    rel = p.get("release") or {}
    tag = rel.get("tag_name") or rel.get("name") or ""
    link = rel.get("html_url") or ("https://github.com/%s/releases" % repo)
    return {"kind": "release", "repo": repo, "text": tag or "(release)", "link": link}


def _ev_create_alert(e, repo):
    p = e.get("payload") or {}
    rt = (p.get("ref_type") or "").lower()
    ref = p.get("ref") or ""
    if rt == "tag":
        return {"kind": "tag", "repo": repo, "text": ref,
                "link": "https://github.com/%s/releases/tag/%s" % (repo, ref)}
    if rt == "repository":
        return {"kind": "new_repo", "repo": repo, "text": "新建仓库 %s" % repo,
                "link": "https://github.com/%s" % repo}
    return None


EVENT_HANDLERS = {"PushEvent": _ev_push_alert, "ReleaseEvent": _ev_release_alert, "CreateEvent": _ev_create_alert}


def run_events_mode(targets, state, seed, token, org_events=False, limit=None):
    """GitHub Events API + ETag 条件请求。每条事件单独产出一条告警。"""
    repos = targets.get("repos") or []
    if limit:
        repos = repos[:limit]
    items = [("repos", r, "/repos/%s/events?per_page=100" % r) for r in repos]
    if org_events:
        items += [("orgs", o, "/orgs/%s/events?per_page=100" % o) for o in (targets.get("orgs") or [])]

    alerts = []
    calls = [0]

    def fetch_one(item):
        bucket, name, path = item
        st = state.setdefault(bucket, {}).setdefault(name, {})
        status, body, etag = api_raw(path, token, etag=st.get("events_etag"))
        calls[0] += 1
        if status == 304:
            return []
        if status != 200 or not body:
            return []
        try:
            evs = json.loads(body)
        except Exception:  # noqa: BLE001
            return []
        if not isinstance(evs, list):
            return []
        first_time = not st.get("events_etag") and not st.get("event_ids")
        if etag:
            st["events_etag"] = etag
        seen = st.get("event_ids") or []
        seen_set = set(seen)
        new_ids = []
        out = []
        for e in evs:
            eid = str(e.get("id") or "")
            if not eid:
                continue
            etype = e.get("type") or ""
            repo_full = name if bucket == "repos" else ((e.get("repo") or {}).get("name") or name)
            h = EVENT_HANDLERS.get(etype)
            if h:
                try:
                    a = h(e, repo_full)
                except Exception:  # noqa: BLE001
                    a = None
                if a:
                    if eid not in seen_set and not seed and not first_time:
                        a["event_id"] = eid
                        a["created_at"] = e.get("created_at") or ""
                        out.append(a)
            new_ids.append(eid)
        if new_ids:
            merged = list(new_ids)
            s2 = set(merged)
            for x in seen:
                if x not in s2:
                    merged.append(x)
            st["event_ids"] = merged[:800]
        return out

    with cf.ThreadPoolExecutor(max_workers=6) as ex:
        for res in ex.map(fetch_one, items):
            alerts.extend(res)
    # 同一事件可能在 repo events 和 org events 各出现一次（event id 相同）-> 去重
    seen_eid = set()
    deduped = []
    for a in alerts:
        eid = a.get("event_id")
        if eid and eid in seen_eid:
            continue
        if eid:
            seen_eid.add(eid)
        deduped.append(a)
    return deduped, calls[0]


def push_alerts_individually(alerts):
    """每条告警单独发一条 ntfy 推送（手机通知一条一条分开显示）。"""
    topic = env("NTFY_TOPIC")
    if not topic:
        return 0
    n = 0
    # 同一轮里同一个仓库超过 MAX_PER_REPO 条告警 -> 合并成一条，避免刷屏
    MAX_PER_REPO = int(env("WATCH_MAX_PER_REPO", default="5") or "5")
    from collections import defaultdict
    per_repo = defaultdict(list)
    for a in alerts:
        per_repo[a["repo"]].append(a)
    emit = []
    for repo, items in per_repo.items():
        # release 优先，push 次之
        items.sort(key=lambda a: {"release": 0, "tag": 1, "new_repo": 2, "push": 3}.get(a["kind"], 9))
        if len(items) > MAX_PER_REPO:
            emit.append({"kind": "batch", "repo": repo, "items": items})
        else:
            emit.extend(items)
    for a in emit:
        k = a["kind"]
        repo = a["repo"]
        if k == "batch":
            items = a["items"]
            kinds = {}
            for it in items:
                kinds[it["kind"]] = kinds.get(it["kind"], 0) + 1
            summary = ", ".join("%s×%d" % (k2, v) for k2, v in kinds.items())
            title = "📦 %s 本轮有 %d 条更新（%s）" % (repo, len(items), summary)
            body = "\n".join("%s %s\n  %s" % ({"release": "🚀", "push": "📦", "tag": "🏷", "new_repo": "🆕"}.get(it["kind"], "•"), it.get("text"), it.get("link")) for it in items[:15])
            st = ntfy_publish_one(topic, title[:200], body, click="https://github.com/%s" % repo, priority=3)
            if st == 200:
                n += 1
            continue
        if k == "release":
            title = "🚀 %s 新版本 %s" % (repo, a["text"])
            prio, tags = 4, "rocket"
        elif k == "push":
            title = "%s 新代码 %s" % (repo, a["text"])
            prio, tags = 3, ""
        elif k == "tag":
            title = "🏷 %s 新 tag %s" % (repo, a["text"])
            prio, tags = 3, ""
        elif k == "new_repo":
            title = "%s %s" % (repo, a["text"])
            prio, tags = 3, ""
        else:
            title = "%s %s" % (repo, a.get("text") or "")
            prio, tags = 3, ""
        body = "%s\n%s" % (a.get("text") or "", a.get("link") or "")
        st = ntfy_publish_one(topic, title[:200], body, click=a.get("link"), priority=prio, tags=tags)
        if st == 200:
            n += 1
    return n


# ---------------- formatting ----------------

def dedupe_alerts(alerts):
    """同一个 push 会同时触发 pushed_at 变化和 head_sha 变化 -> 合并为一条；组织级 push 与仓库级重复也合并。"""
    by_repo = {}
    for a in alerts:
        by_repo.setdefault(a["repo"], []).append(a)
    out = []
    for repo, items in by_repo.items():
        kinds = {a["kind"] for a in items}
        if "commit" in kinds:
            # commit 信息更具体，丢掉同一 repo 的泛化 push
            items = [a for a in items if a["kind"] != "push"]
        out.extend(items)
    # 组织级 push 已经由仓库级 commit/push 覆盖的，丢掉组织级那条
    repos_alerted = {a["repo"].lower() for a in out
                     if a["kind"] in ("commit", "push", "release", "tag") and not a.get("_org")}
    final = []
    for a in out:
        if a["kind"] == "push" and a["repo"].lower() in repos_alerted and "/" in a["repo"] and a.get("_org"):
            continue
        final.append(a)
    return final


def format_alerts(alerts):
    lines = []
    order = {"release": 0, "tag": 1, "new_repo": 2, "push": 3, "commit": 4}
    alerts = sorted(alerts, key=lambda a: (order.get(a["kind"], 9), a["repo"]))
    for a in alerts:
        k = a["kind"]
        if k == "release":
            lines.append("🚀 [RELEASE] %s — %s\n   %s" % (a["repo"], a["text"], a["link"]))
        elif k == "tag":
            lines.append("🏷 [TAG] %s — %s\n   %s" % (a["repo"], a["text"], a["link"]))
        elif k == "new_repo":
            lines.append("🆕 [NEW REPO] %s — %s\n   %s" % (a["repo"], a["text"], a["link"]))
        elif k == "push":
            lines.append("📦 [PUSH] %s — %s\n   %s" % (a["repo"], a["text"], a["link"]))
        elif k == "commit":
            lines.append("✏️ [COMMIT] %s — %s\n   %s" % (a["repo"], a["text"], a["link"]))
        elif k == "atom_release":
            lines.append("🚀 [RELEASE] %s — %s\n   %s" % (a["repo"], a["text"], a["link"]))
    # Atom-mode alerts come as {"repo","kind","new":[...]}
    for a in alerts:
        if a["kind"] in ("releases", "tags", "commits"):
            new = a["new"]
            tag = {"releases": "🚀 [RELEASE]", "tags": "🏷 [TAG]", "commits": "✏️ [COMMIT]"}[a["kind"]]
            e = new[0]
            extra = ("(+%d)" % (len(new) - 1)) if len(new) > 1 else ""
            lines.append("%s %s — %s %s\n   %s" % (tag, a["repo"], e.get("title") or "", extra, e.get("link") or ""))
    return lines


def main():
    args = sys.argv[1:]
    seed = "--seed" in args
    dry = "--dry-run" in args
    with open(TARGETS_FILE, "r", encoding="utf-8") as f:
        targets = json.load(f)
    state = load_state()
    token = env("GITHUB_TOKEN")
    mode_env = (env("WATCH_MODE", default="auto") or "auto").lower()
    watch_commits = (env("WATCH_COMMITS", default="1") or "1").lower() not in ("0", "false", "no")
    watch_pushes = (env("WATCH_PUSHES", default="1") or "1").lower() not in ("0", "false", "no")
    lim = env("WATCH_LIMIT")
    limit = int(lim) if lim else None

    if mode_env in ("api", "atom", "events"):
        mode = mode_env
    else:
        mode = "events" if token else "atom"
    log("mode=%s seed=%s repos=%d orgs=%d commits=%s pushes=%s" % (
        mode, seed, len(targets.get("repos") or []), len(targets.get("orgs") or []), watch_commits, watch_pushes))

    if mode == "events":
        org_events = (env("WATCH_ORG_EVENTS", default="0") or "0").lower() in ("1", "true", "yes")
        alerts, calls = run_events_mode(targets, state, seed, token, org_events, limit)
        save_state(state)
        if seed or dry:
            for a in alerts:
                print(a.get("kind"), a.get("repo"), a.get("text"), a.get("link"))
            log("events_mode api_calls=%d alerts=%d (dry/seed -> 不推送)" % (calls, len(alerts)))
            return
        if not alerts:
            log("events_mode api_calls=%d alerts=0" % calls)
            return
        # 逐条推送（一条更新 = 一条通知）
        pushed = push_alerts_individually(alerts)
        log("events_mode api_calls=%d alerts=%d pushed=%d" % (calls, len(alerts), pushed))
        # 若没配 NTFY_TOPIC，退回聚合通知
        if pushed == 0:
            lines = format_alerts(alerts)
            text = "\n".join(lines[:60])
            now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            print(text)
            notify("🔔 Bugcrowd GitHub 资产更新 %s" % now, text)
        return

    if mode == "api":
        org_pushes = (env("WATCH_ORG_PUSHES", default="0") or "0").lower() in ("1", "true", "yes")
        alerts, calls = run_api_mode(targets, state, seed, watch_commits, watch_pushes, limit, token, org_pushes)
        if calls == 0 and not token:
            log("API 模式无 token 且配额不足，回退 Atom 模式")
            alerts, calls = run_atom_mode(targets, state, seed, watch_commits, limit)
    else:
        alerts, calls = run_atom_mode(targets, state, seed, watch_commits, limit)
    save_state(state)

    before = len(alerts)
    alerts = dedupe_alerts(alerts)
    lines = format_alerts(alerts)
    log("api_calls=%d alerts=%d (raw=%d)" % (calls, len(lines), before))
    if not lines:
        if seed:
            log("基线状态已保存 ->", STATE_FILE)
        return
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    title = ("🔔 Bugcrowd GitHub 资产更新（基线）" if seed else "🔔 Bugcrowd GitHub 资产更新 %s" % now)
    text = "\n".join(lines[:60])
    if len(lines) > 60:
        text += "\n… 共 %d 条" % len(lines)
    print(text)
    if seed or dry:
        return
    notify(title, text)


if __name__ == "__main__":
    main()
