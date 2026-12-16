#!/usr/bin/env python3
"""Full muse-clash pipeline, run inside GitHub Actions on a schedule.

Fetch free-node sources -> build US-only candidate -> end-to-end delay test
with mihomo -> publish ONLY the verified config to main (muse.yaml).
The candidate is never committed, so the live subscription never degrades
to unverified nodes; on any failure main is left untouched and the previous
verified version keeps serving. Results are written to results/ and the
workflow publishes them to the test-results branch even on failure.

Region rule (2026-11-09 user): US ONLY. Server-IP GeoIP wins; CDN/private
results fall back to the node name's flag / Chinese name / country code;
undecidable nodes are dropped.

Dead controls are always appended to the delay test; if a control ever
reports a delay the whole run is invalid and nothing is published.
"""
import hashlib
import ipaddress
import json
import os
import re
import socket
import subprocess
import sys
import time
import traceback
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

try:
    import yaml
except ImportError:
    yaml = None

ROOT = os.getcwd()
RESULTS = os.path.join(ROOT, "results")
os.makedirs(RESULTS, exist_ok=True)
DEBUG = []
DRY_RUN = os.environ.get("PIPELINE_DRY_RUN") == "1"
IN_ACTIONS = os.environ.get("GITHUB_ACTIONS") == "true"


def log(msg):
    line = f"[{time.strftime('%H:%M:%S')}] {msg}"
    DEBUG.append(line)
    print(line, flush=True)


# ---------------------------------------------------------------- sources
SOURCES = {
    "wz": "https://raw.githubusercontent.com/wz-node/free-nodes/main/clash.yaml",
    "cheng": "https://raw.githubusercontent.com/chengaopan/AutoMergePublicNodes/master/list.yml",
    "free18": "https://raw.githubusercontent.com/free18/v2ray/main/c.yaml",
    "anaer": "https://raw.githubusercontent.com/anaer/Sub/main/clash.yaml",
    "ermaozi": "https://raw.githubusercontent.com/ermaozi/get_subscribe/main/subscribe/clash.yml",
    "nomorewalls": "https://raw.githubusercontent.com/peasoft/NoMoreWalls/master/list.yml",
    "passcro": "https://raw.githubusercontent.com/zhangkaiitugithub/passcro/main/speednodes.yaml",
}
PREFIX = {"wz": "wz", "cheng": "cheng", "free18": "free18", "anaer": "anaer",
          "ermaozi": "ermaozi", "nomorewalls": "nmw", "passcro": "pass"}
FREE18_HEALTHY = 584


def fetch_proxies(label):
    url = SOURCES[label]
    req = urllib.request.Request(url, headers={"User-Agent": "clash.meta"})
    with urllib.request.urlopen(req, timeout=30) as r:
        if r.status != 200:
            raise RuntimeError(f"HTTP {r.status}")
        text = r.read().decode("utf-8", "replace")
    data = yaml.safe_load(text)
    proxies = (data or {}).get("proxies") or []
    proxies = [p for p in proxies if isinstance(p, dict)
               and p.get("server") and p.get("port")]
    if not proxies:
        raise RuntimeError("no proxies parsed")
    return proxies


def collect_sources():
    """Five slots; wz/free18 fall back to cheng/anaer when dead or shrunk."""
    counts, chosen = {}, {}

    def try_slot(slot, primary, fallback, min_count=1):
        for label in (primary, fallback):
            if label is None:
                continue
            try:
                proxies = fetch_proxies(label)
                counts[label] = len(proxies)
                if len(proxies) >= min_count:
                    chosen[slot] = (label, proxies)
                    log(f"slot {slot}: {label} {len(proxies)}")
                    return
                log(f"slot {slot}: {label} only {len(proxies)} "
                    f"(< {min_count}), trying fallback")
            except Exception as e:
                counts[label] = 0
                log(f"slot {slot}: {label} failed: {e}")
        log(f"slot {slot}: no usable source")

    try_slot("wz", "wz", "cheng")
    try_slot("free18", "free18", "anaer", min_count=FREE18_HEALTHY)
    try_slot("ermaozi", "ermaozi", None)
    try_slot("nomorewalls", "nomorewalls", None)
    try_slot("passcro", "passcro", None)
    return counts, chosen


# ---------------------------------------------------------------- region
NA = {"US", "CA", "MX"}
EU = {"AL", "AD", "AT", "BY", "BE", "BA", "BG", "HR", "CY", "CZ", "DK", "EE",
      "FI", "FR", "DE", "GR", "HU", "IS", "IE", "IT", "XK", "LV", "LI", "LT",
      "LU", "MT", "MD", "MC", "ME", "NL", "MK", "NO", "PL", "PT", "RO", "SM",
      "RS", "SK", "SI", "ES", "SE", "CH", "UA", "GB", "VA", "JE", "GG", "IM"}
CODE3 = {"USA": "US", "CAN": "CA", "MEX": "MX", "JPN": "JP", "DEU": "DE",
         "FRA": "FR", "GBR": "GB", "NLD": "NL", "ITA": "IT", "ESP": "ES",
         "POL": "PL", "FIN": "FI", "SWE": "SE", "NOR": "NO", "DNK": "DK",
         "CHE": "CH", "AUT": "AT", "BEL": "BE", "CZE": "CZ", "PRT": "PT",
         "HUN": "HU", "BGR": "BG", "BLR": "BY", "UKR": "UA", "MDA": "MD",
         "IRL": "IE", "LVA": "LV", "LTU": "LT", "EST": "EE", "GRC": "GR",
         "ROU": "RO", "SVK": "SK", "SVN": "SI", "HRV": "HR", "SRB": "RS",
         "BIH": "BA", "ALB": "AL", "MKD": "MK", "MNE": "ME", "ISL": "IS",
         "LUX": "LU", "MLT": "MT", "CYP": "CY", "RUS": "RU", "TUR": "TR"}
CN = {"美国": "US", "加拿大": "CA", "墨西哥": "MX", "日本": "JP", "德国": "DE",
      "法国": "FR", "英国": "GB", "荷兰": "NL", "意大利": "IT", "西班牙": "ES",
      "波兰": "PL", "芬兰": "FI", "瑞典": "SE", "挪威": "NO", "丹麦": "DK",
      "瑞士": "CH", "奥地利": "AT", "比利时": "BE", "捷克": "CZ",
      "葡萄牙": "PT", "匈牙利": "HU", "保加利亚": "BG", "白俄罗斯": "BY",
      "乌克兰": "UA", "摩尔多瓦": "MD", "爱尔兰": "IE", "拉脱维亚": "LV",
      "立陶宛": "LT", "爱沙尼亚": "EE", "希腊": "GR", "罗马尼亚": "RO",
      "斯洛伐克": "SK", "斯洛文尼亚": "SI", "克罗地亚": "HR",
      "塞尔维亚": "RS", "波黑": "BA", "阿尔巴尼亚": "AL", "北马其顿": "MK",
      "黑山": "ME", "冰岛": "IS", "卢森堡": "LU", "马耳他": "MT",
      "塞浦路斯": "CY", "俄罗斯": "RU", "土耳其": "TR", "香港": "HK",
      "台湾": "TW", "新加坡": "SG", "韩国": "KR", "印度": "IN",
      "澳大利亚": "AU", "巴西": "BR"}
CDN_WORDS = {"cloudflare", "fastly", "google", "amazon", "microsoft",
             "akamai", "private"}
GEOIP_URL = ("https://github.com/MetaCubeX/meta-rules-dat/releases/"
             "download/latest/geoip.metadb")


def flag_code(name):
    ris = [c for c in name if 0x1F1E6 <= ord(c) <= 0x1F1FF]
    if len(ris) >= 2:
        return "".join(chr(ord(c) - 0x1F1E6 + 65) for c in ris[:2])
    return None


def name_country(name):
    c = flag_code(name)
    if c:
        return c
    for k, v in CN.items():
        if k in name:
            return v
    for tok in re.split(r"[^A-Za-z0-9]+", name):
        t = tok.upper()
        if t in CODE3:
            return CODE3[t]
        if len(t) == 2 and t.isalpha() and t not in ("SS", "VM", "TR", "XX"):
            if t in NA or t in EU or t in {"JP", "RU", "TR", "HK", "SG",
                                           "KR", "IN", "AU"}:
                return t
    return None


def ensure_geoip():
    """Download geoip.metadb into mihomo-data/ and return a maxminddb reader."""
    data_dir = os.path.join(ROOT, "mihomo-data")
    os.makedirs(data_dir, exist_ok=True)
    db_path = os.environ.get("GEOIP_DB") or os.path.join(data_dir,
                                                         "geoip.metadb")
    if not os.path.exists(db_path):
        log(f"downloading geoip.metadb from {GEOIP_URL}")
        req = urllib.request.Request(GEOIP_URL,
                                     headers={"User-Agent": "clash.meta"})
        with urllib.request.urlopen(req, timeout=120) as r, \
                open(db_path, "wb") as f:
            while True:
                chunk = r.read(1 << 20)
                if not chunk:
                    break
                f.write(chunk)
    log(f"geoip db: {db_path} {os.path.getsize(db_path)} bytes")
    try:
        import maxminddb
    except ImportError:
        target = os.path.join(ROOT, "pylib")
        subprocess.check_call([sys.executable, "-m", "pip", "install",
                               "-q", "--target", target, "maxminddb"])
        sys.path.insert(0, target)
        import maxminddb
    return maxminddb.open_database(db_path)


def geo_country(reader, server):
    try:
        ip = ipaddress.ip_address(server)
    except ValueError:
        try:
            infos = socket.getaddrinfo(server, None)
            ips = {i[4][0] for i in infos}
        except Exception:
            return None, "dns-fail"
        real = [x for x in ips if not x.startswith("198.18.")]
        if not real:
            return None, "fake-ip"
        ip = ipaddress.ip_address(sorted(real)[0])
    if ip.is_private or ip.is_loopback or ip.is_reserved or ip.is_link_local:
        return None, "private-ip"
    try:
        res = reader.get(str(ip))
    except Exception:
        return None, "geoip-error"
    if res is None:
        return None, "geoip-none"
    if isinstance(res, str):
        if res == "private":
            return None, "private"
        return res.upper(), "geoip"
    if isinstance(res, list):
        low = [str(x).lower() for x in res]
        if any(w in low for w in CDN_WORDS):
            return None, "cdn"
        for x in res:
            if isinstance(x, str) and len(x) == 2:
                return x.upper(), "geoip"
        return None, "geoip-list-unknown"
    return None, "geoip-unknown"


def build_candidate(chosen, reader):
    all_proxies = []
    for slot, (label, proxies) in chosen.items():
        for p in proxies:
            p = dict(p)
            p["_src"] = label
            p["_orig"] = str(p.get("name", ""))
            all_proxies.append(p)
    seen, deduped = set(), []
    for p in all_proxies:
        key = (p.get("type"), str(p.get("server")), int(p.get("port")),
               str(p.get("uuid") or p.get("password") or ""))
        if key in seen:
            continue
        seen.add(key)
        deduped.append(p)
    log(f"raw {len(all_proxies)} deduped {len(deduped)}")
    endpoints = sorted({(str(p["server"]), int(p["port"])) for p in deduped})

    def tcp(ep):
        try:
            s = socket.create_connection(ep, timeout=3)
            s.close()
            return True
        except Exception:
            return False

    with ThreadPoolExecutor(max_workers=100) as ex:
        results = list(ex.map(tcp, endpoints))
    tcp_alive = {ep for ep, ok in zip(endpoints, results) if ok}
    log(f"endpoints {len(endpoints)} tcp-ok {len(tcp_alive)}")
    kept, dropped = [], {"tcp": 0, "region": 0}
    used_names = {}
    for p in deduped:
        ep = (str(p["server"]), int(p["port"]))
        if ep not in tcp_alive:
            dropped["tcp"] += 1
            continue
        cc, method = geo_country(reader, str(p["server"]))
        if cc is None or method in ("cdn", "private", "fake-ip",
                                    "private-ip", "dns-fail"):
            cc2 = name_country(p["_orig"])
            if cc2:
                cc, method = cc2, method + "+name"
            else:
                dropped["region"] += 1
                continue
        if cc != "US":
            dropped["region"] += 1
            continue
        name = f"{PREFIX[p['_src']]}·{p['_orig']}"
        if name in used_names:
            used_names[name] += 1
            name = f"{name} ({used_names[name]})"
        else:
            used_names[name] = 0
        q = {k: v for k, v in p.items() if not k.startswith("_")}
        q["name"] = name
        kept.append(q)
    log(f"candidate kept {len(kept)} dropped {dropped}")
    return kept


# ---------------------------------------------------------------- config
HEADER = """# muse v4 —— Clash Meta (mihomo) 配置
# v4 规则(2026-11-09 用户指定): 只收美国(US)的节点;
#          地区按服务器 IP 归属判定, CDN 前置节点按节点名标注的国家判定, 无法判定地区的一律不收。
# v5 验证({date} GitHub Actions 自动更新): 候选 {cand} 个美国节点端到端测速,
#          本文件仅含测通的 {alive} 个节点(双死对照正常);
#          测通只证明节点全球真活, 不保证国内网络直连可达, 自动选择组会再筛一层。
"""


def render_config(proxies, cand_count):
    names = [p["name"] for p in proxies]
    cfg = {
        "mixed-port": 7890,
        "allow-lan": False,
        "mode": "rule",
        "log-level": "warning",
        "ipv6": False,
        "unified-delay": True,
        "tcp-concurrent": True,
        "dns": {
            "enable": True,
            "enhanced-mode": "fake-ip",
            "fake-ip-range": "198.18.0.1/16",
            "nameserver": ["223.5.5.5", "119.29.29.29"],
            "fallback": ["https://1.1.1.1/dns-query",
                         "https://8.8.8.8/dns-query"],
        },
        "proxies": proxies,
        "proxy-groups": [
            {"name": "🚀 节点选择", "type": "select",
             "proxies": ["♻️ 自动选择", "🔀 故障转移", "DIRECT"]},
            {"name": "♻️ 自动选择", "type": "url-test", "proxies": names},
            {"name": "🔀 故障转移", "type": "fallback", "proxies": names,
             "url": "https://www.gstatic.com/generate_204",
             "interval": 300, "lazy": False},
        ],
        "rules": [
            "IP-CIDR,127.0.0.0/8,DIRECT,no-resolve",
            "IP-CIDR,10.0.0.0/8,DIRECT,no-resolve",
            "IP-CIDR,172.16.0.0/12,DIRECT,no-resolve",
            "IP-CIDR,192.168.0.0/16,DIRECT,no-resolve",
            "GEOIP,CN,DIRECT",
            "MATCH,🚀 节点选择",
        ],
    }
    header = HEADER.format(
        date=time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime()),
        cand=cand_count, alive=len(proxies))
    return header + yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False)


# ---------------------------------------------------------------- delay test
API = "http://127.0.0.1:19090"
SECRET = "nt-secret"
TEST_URL = "http://www.gstatic.com/generate_204"
CONTROLS = [
    {"name": "CTRL-DEAD-UNROUTABLE", "type": "socks5",
     "server": "192.0.2.123", "port": 1080},
    {"name": "CTRL-DEAD-LOCAL", "type": "http",
     "server": "127.0.0.1", "port": 9},
]


def api_get(path, timeout=10):
    req = urllib.request.Request(API + path,
                                 headers={"Authorization": f"Bearer {SECRET}"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "replace"))


def delay_once(name, timeout_ms):
    q = urllib.parse.quote(name, safe="")
    qs = urllib.parse.urlencode({"timeout": timeout_ms, "url": TEST_URL})
    try:
        data = api_get(f"/proxies/{q}/delay?{qs}",
                       timeout=timeout_ms / 1000 + 5)
        d = data.get("delay")
        return d if isinstance(d, int) and d > 0 else None
    except Exception:
        return None


def delay_test(proxies):
    names = [p["name"] for p in proxies]
    all_proxies = proxies + CONTROLS
    test_cfg = {
        "mixed-port": 17890,
        "external-controller": "127.0.0.1:19090",
        "secret": SECRET,
        "mode": "rule",
        "log-level": "warning",
        "dns": {"enable": True, "ipv6": False,
                "nameserver": ["8.8.8.8", "1.1.1.1"]},
        "proxies": all_proxies,
        "proxy-groups": [{"name": "TEST", "type": "select",
                          "proxies": [p["name"] for p in all_proxies]}],
        "rules": ["MATCH,TEST"],
    }
    with open(os.path.join(ROOT, "test-config.yaml"), "w",
              encoding="utf-8") as f:
        yaml.safe_dump(test_cfg, f, allow_unicode=True)
    mihomo = os.path.join(ROOT, "mihomo")
    data_dir = os.path.join(ROOT, "mihomo-data")
    os.makedirs(data_dir, exist_ok=True)
    log_file = open(os.path.join(RESULTS, "mihomo.log"), "w")
    proc = subprocess.Popen([mihomo, "-f", "test-config.yaml", "-d", data_dir],
                            stdout=log_file, stderr=subprocess.STDOUT)
    try:
        up = False
        for _ in range(60):
            try:
                v = api_get("/version", timeout=3)
                log(f"mihomo up: {v}")
                up = True
                break
            except Exception:
                time.sleep(1)
        if not up:
            raise RuntimeError("mihomo API never came up")
        targets = names + [c["name"] for c in CONTROLS]
        alive = {}

        def check(name):
            d = delay_once(name, 5000)
            if d is None:
                d = delay_once(name, 6000)
            return name, d

        t0 = time.time()
        with ThreadPoolExecutor(max_workers=40) as ex:
            for name, d in ex.map(check, targets):
                if d is not None:
                    alive[name] = d
        log(f"delay sweep done in {round(time.time() - t0, 1)}s: "
            f"alive {len(alive)}/{len(targets)}")
        failed = [n for n in targets if n not in alive]
        t0 = time.time()

        def retry(name):
            return name, delay_once(name, 7000)

        with ThreadPoolExecutor(max_workers=40) as ex:
            for name, d in ex.map(retry, failed):
                if d is not None:
                    alive[name] = d
        log(f"retry done in {round(time.time() - t0, 1)}s: "
            f"failed was {len(failed)}, alive now {len(alive)}")
        controls_alive = {c["name"]: alive.get(c["name"]) for c in CONTROLS}
        valid = all(v is None for v in controls_alive.values())
        log(f"controls: {controls_alive} -> test valid: {valid}")
        alive_list = [{"name": n, "delay": alive[n]}
                      for n in names if n in alive]
        alive_list.sort(key=lambda x: x["delay"])
        return alive_list, controls_alive, valid
    finally:
        try:
            proc.terminate()
            proc.wait(timeout=10)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
        log_file.close()


# ---------------------------------------------------------------- publish
def publish_verified(text, cand_count, alive_count):
    """Validate with mihomo -t, then commit muse.yaml to main and push."""
    tmp = os.path.join(ROOT, "muse-new.yaml")
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    mihomo = os.path.join(ROOT, "mihomo")
    data_dir = os.path.join(ROOT, "mihomo-data")
    r = subprocess.run([mihomo, "-t", "-f", tmp, "-d", data_dir],
                       capture_output=True, text=True, timeout=120)
    log(f"mihomo -t rc={r.returncode}: {(r.stdout + r.stderr).strip()[-300:]}")
    if r.returncode != 0:
        return False, "mihomo -t failed"
    if DRY_RUN or not IN_ACTIONS:
        log("dry-run / not in Actions: not committing")
        return False, "dry-run"
    target = os.path.join(ROOT, "muse.yaml")
    old = ""
    if os.path.exists(target):
        old = open(target, encoding="utf-8").read()
    if hashlib.md5(old.encode()).hexdigest() == \
            hashlib.md5(text.encode()).hexdigest():
        log("muse.yaml unchanged, skip commit")
        return True, "unchanged"

    def git(*args, check=True):
        r = subprocess.run(["git"] + list(args), capture_output=True,
                           text=True, timeout=180)
        log(f"git {' '.join(args)} rc={r.returncode} "
            f"{(r.stdout + r.stderr).strip()[-200:]}")
        if check and r.returncode != 0:
            raise RuntimeError(f"git {' '.join(args)} failed")
        return r

    git("config", "user.name", "node-test")
    git("config", "user.email", "actions@users.noreply.github.com")
    git("fetch", "origin", "main")
    git("reset", "--soft", "origin/main")
    with open(target, "w", encoding="utf-8") as f:
        f.write(text)
    git("add", "muse.yaml")
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    git("commit", "-m",
        f"muse verified {alive_count} nodes (candidates {cand_count}) {stamp}")
    r = git("push", "origin", "HEAD:main", check=False)
    if r.returncode != 0:
        return False, "git push rejected"
    try:
        req = urllib.request.Request(
            "https://purge.jsdelivr.net/gh/Kailuo-bot/muse-sub@main/muse.yaml",
            headers={"User-Agent": "clash.meta"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            log(f"jsDelivr purge: HTTP {resp.status}")
    except Exception as e:
        log(f"jsDelivr purge failed (non-fatal): {e}")
    return True, "published"


def main():
    if yaml is None:
        raise RuntimeError("pyyaml missing")
    counts, chosen = collect_sources()
    if not chosen:
        raise RuntimeError("all sources failed")
    reader = ensure_geoip()
    candidates = build_candidate(chosen, reader)
    if os.environ.get("PIPELINE_STAGE") == "build":
        log("PIPELINE_STAGE=build: stopping after candidate build")
        with open(os.path.join(RESULTS, "summary.json"), "w",
                  encoding="utf-8") as f:
            json.dump({"stage": "build", "candidates": len(candidates),
                       "sources": counts}, f, ensure_ascii=False, indent=1)
        return
    if len(candidates) < 10:
        raise RuntimeError(f"only {len(candidates)} candidates, not publishing")
    alive_list, controls_alive, valid = delay_test(candidates)
    by_name = {p["name"]: p for p in candidates}
    published, reason = False, "not attempted"
    if valid and len(alive_list) >= 10:
        verified = [by_name[x["name"]] for x in alive_list]
        text = render_config(verified, len(candidates))
        published, reason = publish_verified(text, len(candidates),
                                             len(verified))
    else:
        reason = f"valid={valid} alive={len(alive_list)} (<10 or invalid)"
        log(f"not publishing: {reason}; previous verified version stays live")
    summary = {
        "tested_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "sources": counts,
        "total_tested": len(candidates),
        "alive": len(alive_list),
        "dead": len(candidates) - len(alive_list),
        "controls": controls_alive,
        "valid": valid,
        "published": published,
        "publish_reason": reason,
        "test_url": TEST_URL,
        "note": "Egress: GitHub Actions runner (real internet). "
                "Alive here means the node completed a real HTTP "
                "request through the proxy; reachability from China "
                "networks is not guaranteed by this test alone.",
    }
    with open(os.path.join(RESULTS, "summary.json"), "w",
              encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    with open(os.path.join(RESULTS, "alive.json"), "w",
              encoding="utf-8") as f:
        json.dump(alive_list, f, ensure_ascii=False, indent=1)
    with open(os.path.join(RESULTS, "alive-names.txt"), "w",
              encoding="utf-8") as f:
        f.write("\n".join(x["name"] for x in alive_list) + "\n")
    log(f"summary: {summary}")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        tb = traceback.format_exc()
        log("FATAL:\n" + tb)
        try:
            with open(os.path.join(RESULTS, "summary.json"), "w",
                      encoding="utf-8") as f:
                json.dump({
                    "tested_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                                   time.gmtime()),
                    "valid": False, "published": False,
                    "publish_reason": "fatal error, see debug.log",
                    "error_tail": tb.strip().splitlines()[-1],
                }, f, ensure_ascii=False, indent=1)
        except Exception:
            pass
    finally:
        with open(os.path.join(RESULTS, "debug.log"), "w",
                  encoding="utf-8") as f:
            f.write("\n".join(DEBUG) + "\n")
    sys.exit(0)
