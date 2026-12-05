#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
update.py —— 自动抓取多个免费节点源，去重合并，输出：
  clash.yaml      Clash / mihomo 原生 YAML 配置（路由器直接用这个）
  nodes.txt       明文 URI 列表
  sub.txt         base64 订阅（v2rayN / 手机 App 用）
  last_update.txt 更新时间与节点数

由 .github/workflows/update.yml 定时调用，只依赖 requests 不需要，pure 标准库 + PyYAML。

换源方法：
  YAML_SOURCES  里哪一行失效就删掉那行，要加就追加一行（必须是 Clash YAML 格式）
  URI_SOURCES   是明文/base64 订阅，只影响 nodes.txt / sub.txt
  日期型的源不用改，脚本自己算今天几号。
"""

import base64
import datetime
import re
import sys
import urllib.request

try:
    import yaml
except ImportError:
    yaml = None

# ============ Clash YAML 源：产出 clash.yaml 用 ============
YAML_SOURCES = [
    "https://raw.githubusercontent.com/ripaojiedian/freenode/main/clash",
    "https://raw.githubusercontent.com/Barabama/FreeNodes/main/nodes/clashmeta.yaml",
    "https://raw.githubusercontent.com/ermaozi01/free_clash_vpn/main/subscribe/clash.yml",
    "https://raw.githubusercontent.com/free18/v2ray/main/c.yaml",
]

# ============ URI 源：产出 nodes.txt / sub.txt 用 ============
URI_SOURCES = [
    "https://raw.githubusercontent.com/ripaojiedian/freenode/main/sub",
    "https://raw.githubusercontent.com/Pawdroid/Free-servers/main/sub",
    "https://raw.githubusercontent.com/freefq/free/master/v2",
    "https://raw.githubusercontent.com/aiboboxx/v2rayfree/main/v2",
    "https://raw.githubusercontent.com/ermaozi/get_subscribe/main/subscribe/v2ray.txt",
]

# ============ 带日期的源 ============
DATE_SOURCES = [
    "https://node.freeclashnode.com/uploads/{y}/{m}/{i}-{ymd}.txt",
]
DATE_SHARDS = range(0, 5)
LOOKBACK_DAYS = 2

MAX_PROXIES = 400          # 太多了路由器健康检查扛不住
HEALTH_URL = "http://www.gstatic.com/generate_204"

SCHEMES = (
    "vmess://", "vless://", "trojan://", "ss://", "ssr://",
    "hysteria://", "hysteria2://", "hy2://", "tuic://",
)

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}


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
        print("  [uri] +{0:<4} {1}".format(hit, url))
    return out


def clean_name(name, tag):
    name = re.sub(r"\s+", " ", str(name or "")).strip()
    name = re.sub(r"[^\w\-\u4e00-\u9fa5.@ ]+", "", name)
    if not name:
        name = "node"
    return "{0}-{1}".format(tag, name[:40])


def collect_yaml_proxies():
    if yaml is None:
        print("!! 没有 PyYAML，跳过 clash.yaml 生成")
        return []
    seen, out = set(), []
    for i, url in enumerate(YAML_SOURCES):
        raw = fetch(url)
        if not raw:
            continue
        try:
            doc = yaml.safe_load(raw)
        except Exception as exc:
            print("  [yaml-fail] {0} -> {1}".format(url, exc))
            continue
        items = (doc or {}).get("proxies") or []
        tag = "s%d" % (i + 1)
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
            if len(out) >= MAX_PROXIES:
                break
        print("  [yaml] +{0:<4} {1}".format(hit, url))
        if len(out) >= MAX_PROXIES:
            break
    return out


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


def build_clash(proxies):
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
    return "# 由 update.py 自动生成，请勿手改\n" + yaml.safe_dump(
        doc, allow_unicode=True, sort_keys=False, default_flow_style=False)


def main():
    print("== Clash YAML 源 ==")
    proxies = collect_yaml_proxies()
    print("== URI 源 ==")
    nodes = collect_uris()

    now = datetime.datetime.now()
    stamp = now.strftime("%Y-%m-%d %H:%M:%S")

    if proxies:
        with open("clash.yaml", "w", encoding="utf-8", newline="\n") as f:
            f.write(build_clash(proxies))
        print("clash.yaml: {0} proxies".format(len(proxies)))
    else:
        print("!! 没抓到 YAML 节点，clash.yaml 保留旧版")

    if nodes:
        plain = "\n".join(nodes)
        with open("nodes.txt", "w", encoding="utf-8", newline="\n") as f:
            f.write(plain + "\n")
        b64 = base64.b64encode(plain.encode("utf-8")).decode("ascii")
        with open("sub.txt", "w", encoding="utf-8", newline="\n") as f:
            f.write(b64 + "\n")
        print("nodes.txt: {0}".format(len(nodes)))
    else:
        print("!! 没抓到 URI 节点，nodes.txt / sub.txt 保留旧版")

    with open("last_update.txt", "w", encoding="utf-8", newline="\n") as f:
        f.write("updated: {0}\nclash_proxies: {1}\nuri_nodes: {2}\n".format(
            stamp, len(proxies), len(nodes)))
    print("done at " + stamp)


if __name__ == "__main__":
    main()
