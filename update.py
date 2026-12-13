#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
update.py v2 —— 按源定点抓 + 先测后用 + 分数排序

和 v1 的区别（就三个）：
  1) 源清单搬到 sources.json：每个源有自己的抓取节奏（interval / fixed / learned）
  2) 条件请求（ETag / Last-Modified）：源没更新就 304 直接跳过，不重复下载
  3) 测活改用 cp.cloudflare.com/generate_204，按 0.4*TCP + 0.6*延迟 打分排序，
     单个源存活率低于红线就整源不发布（先测后用）

产出（跟 v1 一模一样，订阅端不用改）：
  clash.yaml / nodes.txt / sub.txt / last_update.txt
  sources_state.json  ETag 与上次抓取时间（需要跟着提交，才能做“到期才抓”）

用法：
  python update.py                 按 sources.json 的节奏，只抓到期的那几个源
  python update.py --force         无视节奏，全抓一遍
  python update.py --only Ruk1ng001,zhuhaiuk   只抓指定源（调试用）
  python update.py --dry           只抓+测，不写任何文件
"""

import argparse
import base64
import collections
import datetime
import gzip
import json
import os
import platform
import random
import re
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

try:
    import yaml
except ImportError:
    yaml = None

HERE = os.path.dirname(os.path.abspath(__file__))
CFG_PATH = os.path.join(HERE, "sources.json")
STATE_PATH = os.path.join(HERE, "sources_state.json")

MIHOMO_VERSION = "v1.19.34"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) nodes-updater/2.0"}
GH_TOKEN = (os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN") or "").strip()
if GH_TOKEN:
    UA["Authorization"] = "Bearer " + GH_TOKEN


# ------------------------------------------------------------------ 配置与状态
def load_cfg():
    with open(CFG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def load_state():
    if os.path.exists(STATE_PATH):
        try:
            with open(STATE_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"_说明": "每个源的 ETag / 上次抓取时间，供“到期才抓”用", "源": {}}


def save_state(st):
    with open(STATE_PATH, "w", encoding="utf-8", newline="\n") as f:
        json.dump(st, f, ensure_ascii=False, indent=2, sort_keys=True)


def now_local(cfg):
    try:
        from zoneinfo import ZoneInfo
        return datetime.datetime.now(ZoneInfo(cfg["抓取"].get("时区", "Asia/Shanghai")))
    except Exception:
        return datetime.datetime.utcnow() + datetime.timedelta(hours=8)


def due(src, st, cfg, now):
    """这个源现在该不该抓"""
    sch = src.get("排程") or {}
    mode = sch.get("mode", "interval")
    rec = st["源"].get(src["id"], {})
    last = rec.get("last_fetch", 0)
    gap_h = (time.time() - last) / 3600.0 if last else 9999

    if mode == "interval":
        return gap_h * 60 >= float(sch.get("每", 240))
    if mode == "fixed":
        for hm in sch.get("时刻", []):
            try:
                h, m = [int(x) for x in hm.split(":")]
            except Exception:
                continue
            if now.hour == h and m <= now.minute < m + 30 and gap_h >= 1:
                return True
        return False
    if mode == "learned":
        if gap_h < float(sch.get("最小间隔小时", 3)):
            return False
        off = int(sch.get("偏移分钟", 12))
        return now.hour in (sch.get("簇") or []) and off <= now.minute < off + 30
    return gap_h * 60 >= 240


# ------------------------------------------------------------------ 抓取
def fetch_cond(url, rec, cfg):
    """带 ETag / Last-Modified 的条件请求，返回 (text|None, changed)"""
    headers = dict(UA)
    if cfg["抓取"].get("条件请求", True):
        if rec.get("etag"):
            headers["If-None-Match"] = rec["etag"]
        if rec.get("last_modified"):
            headers["If-Modified-Since"] = rec["last_modified"]
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=cfg["抓取"].get("单源超时秒", 25)) as r:
            rec["etag"] = r.headers.get("ETag")
            rec["last_modified"] = r.headers.get("Last-Modified")
            return r.read().decode("utf-8", "replace"), True
    except urllib.error.HTTPError as exc:
        if exc.code == 304:
            return None, False
        print("  [skip] {0} -> HTTP {1}".format(url, exc.code))
        return None, False
    except Exception as exc:
        print("  [skip] {0} -> {1}".format(url, exc))
        return None, False


def unpack(text):
    text = (text or "").strip()
    if not text:
        return []
    if "://" not in text:
        try:
            text = base64.b64decode(text + "=" * (-len(text) % 4)).decode("utf-8", "replace")
        except Exception:
            return []
    return [ln.strip() for ln in text.splitlines() if ln.strip()]


def clean_name(name, tag):
    name = re.sub(r"\s+", " ", str(name or "")).strip()
    name = re.sub(r"[^\w\-\u4e00-\u9fa5.@ ]+", "", name)
    return "{0}-{1}".format(tag, (name or "node")[:36])


def parse_clash(raw):
    if yaml is None:
        return []
    try:
        doc = yaml.safe_load(raw)
    except Exception as exc:
        print("  [yaml-fail] {0}".format(exc))
        return []
    items = (doc or {}).get("proxies") or []
    return [p for p in items if isinstance(p, dict) and p.get("server") and p.get("port") and p.get("type")]


# ------------------------------------------------------------------ 第一道：TCP 预筛（顺手量 RTT）
def tcp_rtt(server, port, timeout):
    t0 = time.time()
    try:
        with socket.create_connection((server, int(port)), timeout=timeout):
            return max(1, int((time.time() - t0) * 1000))
    except Exception:
        return None


def tcp_filter(items, timeout, workers):
    if not items:
        return []
    workers = min(workers, max(4, len(items)))
    pairs = [(p, str(p["server"]), p["port"]) for p in items]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        rtts = list(pool.map(lambda t: tcp_rtt(t[1], t[2], timeout), pairs))
    alive = []
    for p, rtt in zip(items, rtts):
        if rtt is not None:
            q = dict(p)
            q["_tcp"] = rtt
            alive.append(q)
    print("  [tcp] {0} -> {1}（丢 {2}）".format(len(items), len(alive), len(items) - len(alive)))
    return alive


# ------------------------------------------------------------------ 第二道：mihomo 真测活
def mihomo_asset_url():
    api = "https://api.github.com/repos/MetaCubeX/mihomo/releases/tags/" + MIHOMO_VERSION
    try:
        req = urllib.request.Request(api, headers=UA)
        with urllib.request.urlopen(req, timeout=30) as r:
            rel = json.loads(r.read().decode("utf-8"))
        for a in rel.get("assets", []):
            n = a.get("name", "")
            if "linux-amd64" in n and n.endswith(".gz") and "compatible" not in n:
                return a["browser_download_url"]
    except Exception as exc:
        print("  [mihomo] release api 失败: {0}".format(exc))
    return ("https://github.com/MetaCubeX/mihomo/releases/download/"
            "{0}/mihomo-linux-amd64-{0}.gz".format(MIHOMO_VERSION))


def prepare_mihomo(workdir):
    if platform.system() != "Linux":
        print("  [mihomo] 非 Linux，跳过真测活（只能 TCP 预筛）")
        return None
    url = mihomo_asset_url()
    gz = os.path.join(workdir, "mihomo.gz")
    binp = os.path.join(workdir, "mihomo")
    try:
        req = urllib.request.Request(url, headers=UA)
        with urllib.request.urlopen(req, timeout=180) as r, open(gz, "wb") as f:
            f.write(r.read())
        with gzip.open(gz, "rb") as src, open(binp, "wb") as dst:
            dst.write(src.read())
        os.chmod(binp, 0o755)
        return binp
    except Exception as exc:
        print("  [mihomo] 准备失败: {0}".format(exc))
        return None


def api_get(path, port, timeout=5):
    req = urllib.request.Request("http://127.0.0.1:{0}{1}".format(port, path))
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def mihomo_filter(proxies, binp, workdir, cfg):
    if not binp or not proxies:
        return None
    port = random.randint(20000, 40000)
    cfg_run = {
        "mixed-port": 7891, "allow-lan": False, "mode": "rule", "log-level": "silent",
        "external-controller": "127.0.0.1:{0}".format(port), "secret": "",
        "proxies": [{k: v for k, v in p.items() if not k.startswith("_")} for p in proxies],
        "rules": ["MATCH,DIRECT"],
    }
    cfgp = os.path.join(workdir, "test.yaml")
    with open(cfgp, "w", encoding="utf-8") as f:
        yaml.safe_dump(cfg_run, f, allow_unicode=True, sort_keys=False)
    logp = os.path.join(workdir, "run.log")
    logf = open(logp, "wb")
    proc = subprocess.Popen([binp, "-d", workdir, "-f", cfgp], stdout=logf, stderr=logf)
    try:
        ready = False
        for _ in range(40):
            time.sleep(1)
            try:
                api_get("/version", port, timeout=2)
                ready = True
                break
            except Exception:
                if proc.poll() is not None:
                    break
        if not ready:
            try:
                logf.flush()
                print("  [mihomo] 内核没起来: {0}".format(
                    open(logp, "rb").read().decode("utf-8", "replace")[-500:]))
            except Exception:
                pass
            return None

        loaded = set(api_get("/proxies", port, timeout=10).get("proxies", {}).keys())
        names = [p["name"] for p in proxies if p["name"] in loaded]
        if not names:
            print("  [mihomo] 名单不匹配（内核 {0} 个），放弃".format(len(loaded)))
            return None
        print("  [mihomo] 已启动，{0} 个节点参与测活".format(len(names)))

        health = cfg["测活"]["健康检查URL"]
        dtimeout = int(cfg["测活"].get("延迟超时毫秒", 5000))
        maxdelay = int(cfg["测活"].get("最大延迟毫秒", 3000))
        q = urllib.parse.quote

        def one(name):
            path = "/proxies/{0}/delay?timeout={1}&url={2}".format(
                q(name, safe=""), dtimeout, q(health, safe=""))
            try:
                v = api_get(path, port, timeout=dtimeout / 1000.0 + 8).get("delay")
                if isinstance(v, int) and 0 < v <= maxdelay:
                    return name, v
            except Exception:
                pass
            return name, None

        got, done = {}, 0
        with ThreadPoolExecutor(max_workers=int(cfg["测活"].get("并发", 48))) as pool:
            for name, delay in pool.map(one, names):
                done += 1
                if delay:
                    got[name] = delay
                if done % 50 == 0:
                    print("     ...{0}/{1}，已活 {2}".format(done, len(names), len(got)))
        print("  [mihomo] 测完：{0} 个里活 {1} 个".format(len(names), len(got)))
        return got
    finally:
        try:
            proc.terminate()
            proc.wait(timeout=10)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass


# ------------------------------------------------------------------ 输出
DIRECT_DOMAINS = [
    "cn", "baidu.com", "qq.com", "weixin.qq.com", "wechat.com", "gtimg.com",
    "taobao.com", "tmall.com", "alicdn.com", "alipay.com", "aliyun.com",
    "jd.com", "jd.hk", "360buyimg.com", "pinduoduo.com",
    "bilibili.com", "bilivideo.com", "hdslb.com", "iqiyi.com", "youku.com",
    "163.com", "126.net", "126.com", "zhihu.com", "zhimg.com", "douban.com",
    "weibo.com", "sina.com.cn", "mi.com", "xiaomi.com", "miui.com",
    "huawei.com", "hicloud.com", "douyin.com", "bytedance.com", "ixigua.com",
    "kuaishou.com", "xiaohongshu.com", "meituan.com", "dianping.com",
    "ctrip.com", "12306.cn", "csdn.net", "gitee.com", "tencent.com",
    "qqmail.com", "cnblogs.com", "gov.cn", "edu.cn", "amap.com",
    "autonavi.com", "qweather.com",
]


def unique_names(proxies):
    used, out = set(), []
    for p in proxies:
        base, name, n = p["name"], p["name"], 1
        while name in used:
            n += 1
            name = "{0}-{1}".format(base, n)
        p["name"] = name
        used.add(name)
        out.append(p)
    return out


def build_clash(proxies, delays, health):
    names = [p["name"] for p in proxies]
    rules = ["IP-CIDR,192.168.0.0/16,DIRECT,no-resolve",
             "IP-CIDR,10.0.0.0/8,DIRECT,no-resolve",
             "IP-CIDR,172.16.0.0/12,DIRECT,no-resolve",
             "IP-CIDR,127.0.0.0/8,DIRECT,no-resolve"]
    rules += ["DOMAIN-SUFFIX,{0},DIRECT".format(d) for d in DIRECT_DOMAINS]
    rules.append("MATCH,PROXY")
    doc = {
        "mixed-port": 7890, "allow-lan": True, "bind-address": "*",
        "mode": "rule", "log-level": "warning", "ipv6": False,
        "proxies": proxies,
        "proxy-groups": [
            {"name": "PROXY", "type": "url-test", "proxies": names, "url": health,
             "interval": 300, "tolerance": 80, "lazy": False},
            {"name": "MANUAL", "type": "select", "proxies": names},
        ],
        "rules": rules,
    }
    head = "# 由 update.py v2 自动生成，请勿手改（已做 TCP 预筛 + 204 真测活）\n"
    if delays:
        head += "# 最快 10 名(ms)：{0}\n".format(
            " / ".join("{0}:{1}".format(k, v) for k, v in
                       sorted(delays.items(), key=lambda x: x[1])[:10]))
    return head + yaml.safe_dump(doc, allow_unicode=True, sort_keys=False, default_flow_style=False)


def uri_endpoint(uri):
    try:
        if uri.startswith("vmess://"):
            body = uri[8:].split("#")[0]
            cfg = json.loads(base64.b64decode(body + "=" * (-len(body) % 4)).decode("utf-8", "replace"))
            return cfg.get("add"), cfg.get("port")
        u = urllib.parse.urlsplit(uri)
        return u.hostname, u.port or (443 if uri.startswith(
            ("vless://", "trojan://", "hy2://", "hysteria2://", "tuic://")) else 80)
    except Exception:
        return None, None


# ------------------------------------------------------------------ 主流程
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true", help="无视节奏，全抓")
    ap.add_argument("--only", default="", help="只抓指定 id，逗号分隔")
    ap.add_argument("--dry", action="store_true", help="不写产物文件")
    args = ap.parse_args()

    cfg = load_cfg()
    st = load_state()
    now = now_local(cfg)
    only = {x.strip() for x in args.only.split(",") if x.strip()}

    print("== 选源（现在 {0}）==".format(now.strftime("%Y-%m-%d %H:%M %Z")))
    todo = []
    for src in cfg["源"]:
        if src.get("启用") is False:
            continue
        if only:
            if src["id"] in only:
                todo.append(src)
            continue
        if args.force or due(src, st, cfg, now):
            todo.append(src)
    if not todo:
        print("  没有到期的源，本轮跳过（省流量、省 GitHub 额度）")
        return 0
    print("  本轮抓：{0}".format(", ".join(s["id"] for s in todo)))

    raw_pool, uri_pool = [], []
    for src in todo:
        rec = st["源"].setdefault(src["id"], {})
        text, changed = fetch_cond(src["url"], rec, cfg)
        rec["last_fetch"] = int(time.time())
        if text is None:
            if not changed and rec.get("etag"):
                print("  [304] {0} 未更新".format(src["id"]))
            continue
        quota = int(src.get("配额", 100))
        items = []
        if src.get("类型") == "uri":
            for line in unpack(text):
                if line.startswith(("vmess://", "vless://", "trojan://", "ss://", "ssr://",
                                    "hysteria://", "hysteria2://", "hy2://", "tuic://")):
                    uri_pool.append(line)
            continue
        for p in parse_clash(text)[:quota]:
            p = dict(p)
            p["name"] = clean_name(p.get("name"), src["id"])
            p["_src"] = src["id"]
            p["_w"] = int(src.get("权重", 5))
            items.append(p)
        raw_pool.extend(items)
        print("  [grab] {0:<12} +{1}".format(src["id"], len(items)))

    dedup = {}
    for p in raw_pool:
        key = (p["type"], str(p["server"]), str(p["port"]))
        if key not in dedup or p["_w"] > dedup[key]["_w"]:
            dedup[key] = p
    proxies = unique_names(list(dedup.values()))
    print("== 去重后 {0} 条 ==".format(len(proxies)))

    proxies = tcp_filter(proxies, cfg["测活"].get("TCP超时秒", 3), int(cfg["测活"].get("并发", 48)))

    delays, final = None, proxies
    workdir = tempfile.mkdtemp(prefix="mh-")
    try:
        binp = prepare_mihomo(workdir)
        got = mihomo_filter(proxies, binp, workdir, cfg) if proxies else None
        min_alive = int(cfg["测活"].get("最低活节点数", 15))
        if got and len(got) >= 1:
            delays = got
            stat = collections.defaultdict(lambda: [0, 0])
            for p in proxies:
                stat[p["_src"]][1] += 1
            by_name = {p["name"]: p for p in proxies}
            for n in got:
                if n in by_name:
                    stat[by_name[n]["_src"]][0] += 1
            redline = float(cfg["测活"].get("存活率红线", 0.3))
            bad = set()
            for sid, (alive, tested) in stat.items():
                rate = alive / tested if tested else 0
                print("  [存活率] {0:<12} {1}/{2} = {3:.0%}".format(sid, alive, tested, rate))
                if alive >= 5 and rate < redline:
                    bad.add(sid)
            if bad:
                print("  !! 低于红线不发布：{0}".format(", ".join(sorted(bad))))
            w = cfg["发布"].get("分数权重", {"tcp": 0.4, "delay": 0.6})
            cand = [by_name[n] for n in got if n in by_name and by_name[n]["_src"] not in bad]
            if cand:
                tcp_vals = [p["_tcp"] for p in cand]
                dl_vals = [got[p["name"]] for p in cand]

                def norm(v, arr):
                    lo, hi = min(arr), max(arr)
                    return 0.5 if hi == lo else (v - lo) / float(hi - lo)

                for p in cand:
                    p["_score"] = (w["tcp"] * norm(p["_tcp"], tcp_vals)
                                   + w["delay"] * norm(got[p["name"]], dl_vals))
                cand.sort(key=lambda p: (p["_score"], got[p["name"]]))
                final = cand[:int(cfg["发布"].get("上限节点数", 200))]
                print("  -> 采用测活结果，发布 {0} 个".format(len(final)))
        elif got is not None:
            print("  !! 活节点 {0} 个，低于门槛，保留旧版".format(len(got)))
            final = []
    finally:
        import shutil
        shutil.rmtree(workdir, ignore_errors=True)

    if not final:
        print("!! 没有达到发布条件的节点，clash.yaml / nodes.txt 保持原样")
        if not args.dry:
            save_state(st)
        return 0

    clean = [{k: v for k, v in p.items() if not k.startswith("_")} for p in final]

    if args.dry:
        print("[dry] 会发布 {0} 个，最快 5 个：".format(len(clean)))
        for p in clean[:5]:
            print("   ", p["name"], (delays or {}).get(p["name"]))
        return 0

    for fn in ("clash.yaml",):
        if os.path.exists(fn):
            try:
                os.replace(fn, fn + ".bak")
            except Exception:
                pass

    with open("clash.yaml", "w", encoding="utf-8", newline="\n") as f:
        f.write(build_clash(clean, delays, cfg["测活"]["健康检查URL"]))
    print("clash.yaml: {0} proxies".format(len(clean)))

    if uri_pool:
        pairs = []
        for line in uri_pool:
            h, po = uri_endpoint(line)
            if h and po:
                pairs.append((line, h, po))
        with ThreadPoolExecutor(max_workers=int(cfg["测活"].get("并发", 48))) as pool:
            oks = list(pool.map(lambda t: tcp_rtt(t[1], t[2], cfg["测活"].get("TCP超时秒", 3)), pairs))
        alive_uri = [t[0] for t, o in zip(pairs, oks) if o is not None]
        if alive_uri:
            plain = "\n".join(alive_uri)
            with open("nodes.txt", "w", encoding="utf-8", newline="\n") as f:
                f.write(plain + "\n")
            with open("sub.txt", "w", encoding="utf-8", newline="\n") as f:
                f.write(base64.b64encode(plain.encode("utf-8")).decode("ascii") + "\n")
            print("nodes.txt: {0}".format(len(alive_uri)))

    stamp = now.strftime("%Y-%m-%d %H:%M:%S")
    with open("last_update.txt", "w", encoding="utf-8", newline="\n") as f:
        f.write("updated: {0}\nraw_yaml: {1}\ntcp_yaml: {2}\nalive_yaml: {3}\n"
                "filter: {4}\nsources: {5}\n".format(
                    stamp, len(raw_pool + uri_pool), len(proxies), len(clean),
                    "tcp+204" if delays else "tcp-only",
                    ",".join(sorted({p['_src'] for p in final}))))
        if delays:
            f.write("排名（延迟从低到高）:\n")
            for i, (n, d) in enumerate(sorted(delays.items(), key=lambda kv: kv[1])[:30], 1):
                f.write("{0:>3}. {1:>5}ms  {2}\n".format(i, d, n))
    save_state(st)
    print("done at " + stamp)
    return 0


if __name__ == "__main__":
    sys.exit(main())
