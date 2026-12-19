"""Cloud version: hourly one usable MTProto proxy + one usable ladder node
to @CleanProxyShare. Runs on GitHub Actions, no Muse involved.
Secrets via env: TG_API_ID, TG_API_HASH; session file telegram_session.session
decoded by the workflow from TG_SESSION_B64.
"""
import asyncio
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse, parse_qs, unquote

sys.path.insert(0, str(Path(__file__).parent))
from telethon import TelegramClient
from telethon.sessions import StringSession
from ladder import get_usable_nodes_github

CHANNEL = "CleanProxyShare"
SOURCE_CHANNELS = ["ProxyMTProto", "TProxyRU", "Proxy_Telegramz", "tgmtproxylol",
                   "memtproxy", "mtproxyx", "ProxyFree_Ru"]
PROXY_RE = re.compile(r"https://t\.me/proxy\?[^\s\"'<>)\]]+|tg://proxy\?[^\s\"'<>)\]]+")
BASE = Path(__file__).parent
BATCH_BIN = BASE / "mtproxy-batch" / "mtproxy-batch"


def parse_proxy_link(link):
    u = urlparse(link)
    q = parse_qs(u.query)
    try:
        return {"server": q["server"][0], "port": int(q["port"][0]),
                "secret": q["secret"][0], "link": link}
    except Exception:
        return None


async def extract_candidates(client, per_channel=10, cap=64):
    seen, out = set(), []
    for ch in SOURCE_CHANNELS:
        try:
            msgs = await client.get_messages(ch, limit=30)
        except Exception as e:
            print("extract fail", ch, type(e).__name__, flush=True)
            continue
        found = []
        for m in msgs:
            text = m.message or ""
            urls = [e.url for e in (m.entities or []) if getattr(e, "url", None)]
            buttons = []
            if m.buttons:
                for row in m.buttons:
                    for b in row:
                        if getattr(b, "url", None):
                            buttons.append(b.url)
            for link in PROXY_RE.findall(text) + [u for u in urls + buttons if "/proxy?" in u]:
                p = parse_proxy_link(unquote(link))
                if p and (p["server"], p["port"]) not in seen:
                    seen.add((p["server"], p["port"]))
                    p["source"] = ch
                    found.append(p)
        out.extend(found[:per_channel])
        print("candidates", ch, len(found[:per_channel]), flush=True)
    return out[:cap]


def test_proxies(candidates):
    inp = BASE / "candidates.json"
    outp = BASE / "results.json"
    inp.write_text(json.dumps(candidates))
    env = dict(os.environ, TIMEOUT_SEC="12", CONCURRENCY="8")
    r = subprocess.run([str(BATCH_BIN), str(inp), str(outp)],
                       capture_output=True, text=True, timeout=300, env=env)
    print(r.stdout[-2000:], r.stderr[-500:], flush=True)
    results = json.loads(outp.read_text())
    ok = [x for x in results if x.get("ok")]
    ok.sort(key=lambda x: x.get("latency_ms", 999999))
    return ok


async def bot_comment(client, post_id, best, ladder):
    import urllib.request
    token = os.environ.get("BOT_TOKEN", "")
    if not token:
        print("NO_BOT_TOKEN", flush=True)
        return
    # ladder real speed
    ladder_line = "🪜 梯子：本条无梯子节点"
    if ladder:
        from node_test import speed_test_node
        loop = asyncio.get_running_loop()
        r = await loop.run_in_executor(None, speed_test_node, ladder[0]["link"])
        if r:
            speed = f"{r['mbps']} Mbps" if r.get("mbps") else "测速失败"
            ladder_line = f"🪜 梯子延迟 {r['latency_ms']}ms｜下载 {speed}"
        else:
            ladder_line = "🪜 梯子复测连不上，可能已失效，谨慎使用"
    proxy_line = f"📡 TG 代理延迟 {best.get('latency_ms', '?')}ms（真连 Telegram 实测）"
    comment = f"🤖 自动测速\n{proxy_line}\n{ladder_line}\n\n自己测节点：@CleanProxySpeedBot"
    # find auto-forwarded post in discussion group
    group = await client.get_entity("CleanProxyChat")
    target = None
    for _ in range(12):
        async for m in client.iter_messages(group, limit=10):
            fwd = m.fwd_from
            if fwd and getattr(fwd, "channel_post", None) == post_id:
                target = m.id
                break
        if target:
            break
        await asyncio.sleep(5)
    if not target:
        print("DISCUSSION_POST_NOT_FOUND", flush=True)
        return
    payload = json.dumps({"chat_id": -1005633667487, "text": comment,
                          "reply_to_message_id": target}).encode()
    req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage",
                                 data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        print("BOT_COMMENTED", resp.status, flush=True)


async def main():
    api_id = int(os.environ["TG_API_ID"])
    api_hash = os.environ["TG_API_HASH"]
    proxy = None
    proxy_url = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY") or ""
    if proxy_url:
        pu = urlparse(proxy_url)
        proxy = ("http", pu.hostname, pu.port, True,
                 unquote(pu.username) if pu.username else None,
                 unquote(pu.password) if pu.password else None)
    session = StringSession(os.environ["TG_SESSION_STRING"]) if os.environ.get("TG_SESSION_STRING") else str(BASE / "telegram_session")
    client = TelegramClient(session, api_id, api_hash, proxy=proxy)
    await client.connect()
    if not await client.is_user_authorized():
        print("SESSION_NOT_AUTHORIZED", flush=True)
        return 3
    # Guard: backup cron may fire close to main cron; skip if an hourly post
    # went out in the last 12 minutes (FORCE_POST=1 overrides).
    if os.environ.get("FORCE_POST") != "1":
        try:
            async for m in client.iter_messages(CHANNEL, limit=10):
                if m.message and "可用梯子 + 代理" in m.message:
                    age = (datetime.now(timezone.utc) - m.date).total_seconds()
                    if age < 12 * 60:
                        print(f"RECENT_POST_{int(age)}s_SKIP", flush=True)
                        await client.disconnect()
                        return 0
                    break
        except Exception as e:
            print("GUARD_FAIL", type(e).__name__, flush=True)
    # Dedupe within a day: skip proxies/ladders already posted in last 24h
    used_proxies, used_ladders = set(), set()
    try:
        from ladder import NODE_RE
        cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
        async for m in client.iter_messages(CHANNEL, limit=60):
            if m.date and m.date < cutoff:
                break
            for e in (m.entities or []):
                url = getattr(e, "url", None)
                if url and "/proxy?" in url:
                    pp = parse_proxy_link(unquote(url))
                    if pp:
                        used_proxies.add((pp["server"], pp["port"]))
            for link in NODE_RE.findall(m.message or ""):
                used_ladders.add(link)
                u = urlparse(link)
                if u.hostname and u.port:
                    used_ladders.add((u.hostname, u.port))
    except Exception as e:
        print("DEDUPE_READ_FAIL", type(e).__name__, flush=True)
    print("USED_24H proxies", len(used_proxies), "ladders", len(used_ladders), flush=True)
    candidates = await extract_candidates(client)
    candidates = [c for c in candidates if (c["server"], c["port"]) not in used_proxies]
    print("TOTAL_CANDIDATES", len(candidates), flush=True)
    ok = test_proxies(candidates)
    print("OK_PROXIES", len(ok), flush=True)
    if not ok:
        print("NO_USABLE_PROXY_SKIP_POST", flush=True)
        await client.disconnect()
        return 2
    best = ok[0]
    ladder, _total, _tested = await get_usable_nodes_github(keep=1, max_test=20, exclude=used_ladders)
    print("LADDER_OK", len(ladder), flush=True)
    now = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M")
    lines = [f"✅ 可用梯子 + 代理｜{now} 更新", "",
             "每15分钟一条：一条代理 + 一条梯子。只发实测能连的，无广告。", "",
             "📡 TG 代理（MTProto，点链接启用）",
             f"1. [{best['server']}:{best['port']}]({best['link']})"]
    if ladder:
        lines += ["", "🪜 梯子节点（复制到 Clash / sing-box / v2rayNG / 小火箭）", "```",
                  ladder[0]["link"], "```"]
    lines += ["", "MTProto 只代理 Telegram；梯子节点可代理全部流量。免费节点多人共享，别登录重要账号。不要下载来路不明的 APK，不要向陌生人付 USDT。", "",
             "#梯子 #代理 #MTProto #免费节点 #科学上网 #Clash #singbox #v2rayNG"]
    text = "\n".join(lines)
    if os.environ.get("DRY_RUN") == "1":
        print("DRY_RUN_OK proxy=1 ladder=", len(ladder), flush=True)
        await client.disconnect()
        return 0
    msg = await client.send_message(CHANNEL, text, link_preview=False)
    print("POSTED", msg.id, flush=True)
    # Bot comments speed results under the post in the discussion group
    try:
        await bot_comment(client, msg.id, best, ladder)
    except Exception as e:
        print("BOT_COMMENT_FAIL", type(e).__name__, e, flush=True)
    await client.disconnect()
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
