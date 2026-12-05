#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
update.py —— 抓免费节点 -> 去重 -> 测活筛选 -> 输出

产出：
  clash.yaml      Clash / mihomo 原生配置，只含测活通过的节点，按延迟排序
  nodes.txt       明文 URI 列表（已剔除连不上端口的）
  sub.txt         base64 订阅
  last_update.txt 时间与各项数量

筛选分两道：
  1) TCP 预筛：并发连 server:port，3 秒连不上直接丢（快，砍掉一大半死节点）
  2) 真测活：起一个 mihomo 内核，把剩下的塞进去，逐个请求 generate_204
     能拿到 delay 的才算活，最后按延迟从快到慢排序

换源方法：
  YAML_SOURCES  里哪一行失效就删掉那行，要加就追加一行（Clash YAML 格式）
  URI_SOURCES   明文/base64 订阅，只影响 nodes.txt / sub.txt
  日期型的源不用改，脚本自己算今天几号。
"""

import base64
import datetime
import json
import os
import platform
import re
import random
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

# ============ Clash YAML 源：产出 clash.yaml 用 ============
YAML_SOURCES = [
    # —— 聚合型（本身每天在爬全网，下面这两个已经把别人的活干了）——
    "https://raw.githubusercontent.com/peasoft/NoMoreWalls/master/list.yml",
    "https://raw.githubusercontent.com/anaer/Sub/main/clash.yaml",
    # —— 定点仓库 ——
    "https://raw.githubusercontent.com/ripaojiedian/freenode/main/clash",
    "https://raw.githubusercontent.com/Barabama/FreeNodes/main/nodes/clashmeta.yaml",
    "https://raw.githubusercontent.com/ermaozi01/free_clash_vpn/main/subscribe/clash.yml",
    "https://raw.githubusercontent.com/free18/v2ray/main/c.yaml",
]

# ============ URI 源：产出 nodes.txt / sub.txt 用 ============
URI_SOURCES = [
    "https://raw.githubusercontent.com/peasoft/NoMoreWalls/master/list.txt",
    "https://raw.githubusercontent.com/Flik6/getNode/main/v2ray.txt",
    "https://raw.githubusercontent.com/ripaojiedian/freenode/main/sub",
    "https://raw.githubusercontent.com/Pawdroid/Free-servers/main/sub",
    "https://raw.githubusercontent.com/freefq/free/master/v2",
    "https://raw.githubusercontent.com/aiboboxx/v2rayfree/main/v2",
    "https://raw.githubusercontent.com/ermaozi/get_subscribe/main/subscribe/v2ray.txt",
]

# ============ 带日期的源 ============
# 同一份数据有 .txt（URI）和 .yaml（Clash）两种版本，两个都要：
#   .txt  进 nodes.txt / sub.txt，给手机和 v2rayN 用
#   .yaml 进 clash.yaml，路由器真正用的是这个
DATE_SOURCES = [
    "https://node.freeclashnode.com/uploads/{y}/{m}/{i}-{ymd}.txt",
]
DATE_YAML_SOURCES = [
    "https://node.freeclashnode.com/uploads/{y}/{m}/{i}-{ymd}.yaml",
]
DATE_SHARDS = range(0, 5)
LOOKBACK_DAYS = 3          # 回看三天，防某天断更
DATE_YAML_CAP = 900        # 日期源最多贡献多少个节点给 clash.yaml

MAX_PROXIES = 3000         # 抓取上限（测活前）
PER_SOURCE = 400           # 单源配额：防止某个大聚合源把名额占满
MAX_ALIVE = 200            # 测活后保留的节点数上限，别让路由器健康检查太累
MIN_ALIVE = 15             # 活节点少于这个数就认为测活异常，放弃筛选保留原样
HEALTH_URL = "http://www.gstatic.com/generate_204"
TCP_TIMEOUT = 3
DELAY_TIMEOUT = 5000       # 毫秒，注意 mihomo 这个参数是毫秒
MAX_DELAY = 3000           # 超过 3 秒的算烂节点
CONCURRENCY = 48

MIHOMO_VERSION = "v1.19.34"

SCHEMES = (
    "vmess://", "vless://", "trojan://", "ss://", "ssr://",
    "hysteria://", "hysteria2://", "hy2://", "tuic://",
)

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}

# GitHub API 匿名访问是 60 次/小时/IP，Actions 运行机出口 IP 是共享的，很容易撞满。
# 有 token 就带上，额度变 5000/小时，几乎不可能超。
GH_TOKEN = (os.environ.get("GH_TOKEN")
            or os.environ.get("GITHUB_TOKEN")
            or "").strip()
if GH_TOKEN:
    UA["Authorization"] = "Bearer " + GH_TOKEN


# ---------------------------------------------------------------- 抓取
def fetch(url, timeout=25):
    try:
        req = urllib.request.Request(url, headers=UA)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode("utf-8", "replace")
    except Exception as exc:
        print("  [skip] {0} -> {1}".format(url, exc))
        return ""


def unpack(text):
    text = text.strip()
    if not text:
        return []
    if "://" not in text:
        try:
            pad = "=" * (-len(text) % 4)
            text = base64.b64decode(text + pad).decode("utf-8", "replace")
        except Exception:
            return []
    return [ln.strip() for ln in text.splitlines() if ln.strip()]


def build_uri_urls():
    urls = list(URI_SOURCES)
    today = datetime.date.today()
    for back in range(LOOKBACK_DAYS):
        day = today - datetime.timedelta(days=back)
        for tpl in DATE_SOURCES:
            for idx in DATE_SHARDS:
                urls.append(tpl.format(
                    y=day.year, m=day.month, d=day.day,
                    ymd=day.strftime("%Y%m%d"), i=idx,
                ))
    return urls


def collect_uris():
    seen, out = set(), []
    for url in build_uri_urls():
        raw = fetch(url)
        if not raw:
            continue
        hit = 0
        for line in unpack(raw):
            if not line.startswith(SCHEMES):
                continue
            key = line.split("#")[0].rstrip("/")
            if key in seen:
                continue
            seen.add(key)
            out.append(line)
            hit += 1
            if hit >= PER_SOURCE:
                break
        print("  [uri] +{0:<4} {1}".format(hit, url))
    return out


def clean_name(name, tag):
    name = re.sub(r"\s+", " ", str(name or "")).strip()
    name = re.sub(r"[^\w\-\u4e00-\u9fa5.@ ]+", "", name)
    if not name:
        name = "node"
    return "{0}-{1}".format(tag, name[:40])


def unique_names(proxies):
    """清洗后的名字可能重名，mihomo 遇到重名会直接启动失败，这里强制唯一"""
    used, out = set(), []
    for p in proxies:
        base = p["name"]
        name, n = base, 1
        while name in used:
            n += 1
            name = "{0}-{1}".format(base, n)
        p["name"] = name
        used.add(name)
        out.append(p)
    return out


def build_yaml_targets():
    """返回 [(url, tag, quota)]：定点源 + 按日期变的源(.yaml)"""
    targets = [(u, "s%d" % (i + 1), PER_SOURCE) for i, u in enumerate(YAML_SOURCES)]
    today = datetime.date.today()
    for back in range(LOOKBACK_DAYS):
        day = today - datetime.timedelta(days=back)
        for tpl in DATE_YAML_SOURCES:
            for idx in DATE_SHARDS:
                targets.append((tpl.format(y=day.year, m=day.month, d=day.day,
                                           ymd=day.strftime("%Y%m%d"), i=idx),
                                "d", PER_SOURCE))
    return targets


def collect_yaml_proxies():
    if yaml is None:
        print("!! 没有 PyYAML，跳过 clash.yaml 生成")
        return []
    seen, out = set(), []
    date_count = 0
    for url, tag, quota in build_yaml_targets():
        if tag == "d" and date_count >= DATE_YAML_CAP:
            break
        raw = fetch(url)
        if not raw:
            continue
        try:
            doc = yaml.safe_load(raw)
        except Exception as exc:
            print("  [yaml-fail] {0} -> {1}".format(url, exc))
            continue
        items = (doc or {}).get("proxies") or []
        hit = 0
        for p in items:
            if not isinstance(p, dict):
                continue
            server = p.get("server")
            port = p.get("port")
            ptype = p.get("type")
            if not server or not port or not ptype:
                continue
            key = (ptype, str(server), str(port))
            if key in seen:
                continue
            seen.add(key)
            p = dict(p)
            p["name"] = clean_name(p.get("name"), tag)
            out.append(p)
            hit += 1
            if len(out) >= MAX_PROXIES or hit >= quota:
                break
        if tag == "d":
            date_count += hit
        print("  [yaml] +{0:<4} {1}".format(hit, url))
        if len(out) >= MAX_PROXIES:
            break
    return unique_names(out)


# ---------------------------------------------------------------- 第一道：TCP 预筛
def tcp_ok(server, port):
    try:
        with socket.create_connection((server, int(port)), timeout=TCP_TIMEOUT):
            return True
    except Exception:
        return False


def tcp_filter(pairs):
    """pairs: [(item, server, port)] -> 连得上端口的 item 列表"""
    if not pairs:
        return []
    workers = min(CONCURRENCY, max(4, len(pairs)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(lambda t: tcp_ok(t[1], t[2]), pairs))
    alive = [p[0] for p, ok in zip(pairs, results) if ok]
    print("  [tcp] {0} -> {1}（丢 {2}）".format(
        len(pairs), len(alive), len(pairs) - len(alive)))
    return alive


# ---------------------------------------------------------------- URI 解析（只为拿 server:port）
def uri_endpoint(uri):
    try:
        if uri.startswith("vmess://"):
            body = uri[8:].split("#")[0]
            pad = "=" * (-len(body) % 4)
            cfg = json.loads(base64.b64decode(body + pad).decode("utf-8", "replace"))
            return cfg.get("add"), cfg.get("port")
        u = urllib.parse.urlsplit(uri)
        host = u.hostname
        port = u.port
        if not port:
            port = 443 if uri.startswith(("vless://", "trojan://", "hy2://",
                                          "hysteria2://", "tuic://")) else 80
        return host, port
    except Exception:
        return None, None


# ---------------------------------------------------------------- 第二道：mihomo 真测活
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
        print("  [mihomo] 非 Linux，跳过真测活")
        return None
    url = mihomo_asset_url()
    gz = os.path.join(workdir, "mihomo.gz")
    binp = os.path.join(workdir, "mihomo")
    try:
        print("  [mihomo] 下载 {0}".format(url))
        req = urllib.request.Request(url, headers=UA)
        with urllib.request.urlopen(req, timeout=180) as r, open(gz, "wb") as f:
            f.write(r.read())
        import gzip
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


def mihomo_filter(proxies, binp, workdir):
    """返回 {name: delay}；失败返回 None"""
    if not binp or not proxies:
        return None
    # 端口必须随机：固定端口一旦被残留进程占着，会连到旧内核，节点名全对不上
    port = random.randint(20000, 40000)
    cfg = {
        "mixed-port": 7891,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "silent",
        "external-controller": "127.0.0.1:{0}".format(port),
        "secret": "",
        "proxies": proxies,
        "rules": ["MATCH,DIRECT"],
    }
    cfgp = os.path.join(workdir, "test.yaml")
    with open(cfgp, "w", encoding="utf-8") as f:
        yaml.safe_dump(cfg, f, allow_unicode=True, sort_keys=False)

    logp = os.path.join(workdir, "run.log")
    logf = open(logp, "wb")
    proc = subprocess.Popen(
        [binp, "-d", workdir, "-f", cfgp],
        stdout=logf, stderr=logf)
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
                tail = open(logp, "rb").read().decode("utf-8", "replace")[-600:]
                print("  [mihomo] 内核没起来：{0}".format(tail))
            except Exception:
                print("  [mihomo] 内核没起来，放弃真测活")
            return None

        # 只测内核真正加载进来的节点，防止名单对不上白测
        loaded = set(api_get("/proxies", port, timeout=10).get("proxies", {}).keys())
        names = [p["name"] for p in proxies if p["name"] in loaded]
        if not names:
            print("  [mihomo] 名单不匹配（内核里 {0} 个），放弃".format(len(loaded)))
            return None
        print("  [mihomo] 已启动，{0} 个节点参与测活".format(len(names)))
        q = urllib.parse.quote

        def one(name):
            path = "/proxies/{0}/delay?timeout={1}&url={2}".format(
                q(name, safe=""), DELAY_TIMEOUT,
                q(HEALTH_URL, safe=""))
            try:
                d = api_get(path, port, timeout=DELAY_TIMEOUT / 1000.0 + 8)
                v = d.get("delay")
                if isinstance(v, int) and 0 < v <= MAX_DELAY:
                    return name, v
            except Exception:
                pass
            return name, None

        got = {}
        done = 0
        with ThreadPoolExecutor(max_workers=CONCURRENCY) as pool:
            for name, delay in pool.map(one, names):
                done += 1
                if delay:
                    got[name] = delay
                if done % 50 == 0:
                    print("     ...{0}/{1}，已活 {2}".format(done, len(names), len(got)))
        print("  [mihomo] 测完：{0} 个节点里活 {1} 个".format(len(names), len(got)))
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


# ---------------------------------------------------------------- 输出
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


def build_clash(proxies, delays=None):
    proxies = [p for p in proxies if p.get("name")]
    names = [p["name"] for p in proxies]
    rules = ["IP-CIDR,192.168.0.0/16,DIRECT,no-resolve",
             "IP-CIDR,10.0.0.0/8,DIRECT,no-resolve",
             "IP-CIDR,172.16.0.0/12,DIRECT,no-resolve",
             "IP-CIDR,127.0.0.0/8,DIRECT,no-resolve"]
    rules += ["DOMAIN-SUFFIX,{0},DIRECT".format(d) for d in DIRECT_DOMAINS]
    rules.append("MATCH,PROXY")

    doc = {
        "mixed-port": 7890,
        "allow-lan": True,
        "bind-address": "*",
        "mode": "rule",
        "log-level": "warning",
        "ipv6": False,
        "proxies": proxies,
        "proxy-groups": [
            {"name": "PROXY", "type": "url-test", "proxies": names,
             "url": HEALTH_URL, "interval": 300, "tolerance": 80, "lazy": False},
            {"name": "MANUAL", "type": "select", "proxies": names},
        ],
        "rules": rules,
    }
    head = "# 由 update.py 自动生成，请勿手改（已做测活筛选）\n"
    if delays:
        head += "# 节点延迟(ms)：{0}\n".format(
            " / ".join("{0}:{1}".format(k, v) for k, v in
                       sorted(delays.items(), key=lambda x: x[1])[:10]))
    return head + yaml.safe_dump(
        doc, allow_unicode=True, sort_keys=False, default_flow_style=False)


def main():
    print("== 抓 Clash YAML 源 ==")
    proxies_raw = collect_yaml_proxies()
    print("== 抓 URI 源 ==")
    nodes_raw = collect_uris()

    now = datetime.datetime.now()
    stamp = now.strftime("%Y-%m-%d %H:%M:%S")

    # ---- 第一道：TCP 预筛 ----
    print("== TCP 预筛 ==")
    y_pairs = [(p, str(p.get("server")), p.get("port")) for p in proxies_raw]
    y_alive = tcp_filter(y_pairs)

    u_pairs = []
    for line in nodes_raw:
        h, po = uri_endpoint(line)
        if h and po:
            u_pairs.append((line, h, po))
    u_alive = tcp_filter(u_pairs)

    # ---- 第二道：mihomo 真测活 ----
    print("== 真测活 ==")
    delays = None
    final_proxies = y_alive
    workdir = tempfile.mkdtemp(prefix="mh-")
    try:
        binp = prepare_mihomo(workdir)
        got = mihomo_filter(y_alive, binp, workdir) if y_alive else None
        if got is not None and len(got) >= MIN_ALIVE:
            delays = got
            order = sorted(got.items(), key=lambda kv: kv[1])
            by_name = {p["name"]: p for p in y_alive}
            final_proxies = [by_name[n] for n, _ in order if n in by_name][:MAX_ALIVE]
            print("  -> 采用测活结果，保留 {0} 个".format(len(final_proxies)))
        elif got is not None:
            print("  !! 活节点只有 {0} 个（<{1}），测活可能异常，退回不做筛选".format(
                len(got), MIN_ALIVE))
        final_proxies = final_proxies[:MAX_PROXIES]
    finally:
        try:
            import shutil
            shutil.rmtree(workdir, ignore_errors=True)
        except Exception:
            pass

    if final_proxies:
        with open("clash.yaml", "w", encoding="utf-8", newline="\n") as f:
            f.write(build_clash(final_proxies, delays))
        print("clash.yaml: {0} proxies".format(len(final_proxies)))
    else:
        print("!! 没有可用节点，clash.yaml 保留旧版")

    if u_alive:
        plain = "\n".join(u_alive)
        with open("nodes.txt", "w", encoding="utf-8", newline="\n") as f:
            f.write(plain + "\n")
        b64 = base64.b64encode(plain.encode("utf-8")).decode("ascii")
        with open("sub.txt", "w", encoding="utf-8", newline="\n") as f:
            f.write(b64 + "\n")
        print("nodes.txt: {0}（原始 {1}，TCP 筛掉 {2}）".format(
            len(u_alive), len(nodes_raw), len(nodes_raw) - len(u_alive)))
    else:
        print("!! 没有可用 URI 节点，nodes.txt / sub.txt 保留旧版")

    with open("last_update.txt", "w", encoding="utf-8", newline="\n") as f:
        f.write("updated: {0}\n"
                "raw_yaml: {1}\ntcp_yaml: {2}\nalive_yaml: {3}\n"
                "raw_uri: {4}\nalive_uri: {5}\nfilter: {6}\n".format(
                    stamp, len(proxies_raw), len(y_alive), len(final_proxies),
                    len(nodes_raw), len(u_alive),
                    "on" if delays else "tcp-only"))
        # 名次表：延迟从低到高，第 1 名就是当前最快的
        if delays:
            f.write("排名（延迟从低到高）:\n")
            for i, (n, d) in enumerate(
                    sorted(delays.items(), key=lambda kv: kv[1])[:30], 1):
                f.write("{0:>3}. {1:>5}ms  {2}\n".format(i, d, n))
    print("done at " + stamp)


if __name__ == "__main__":
    main()
