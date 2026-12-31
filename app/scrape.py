"""封面刮削模块（beta）：TMDB 电影电视剧 + 内置 Metatube 番号刮削。

- 设置存数据卷 scrape.json（TMDB Key 只存这里，权限 0600，不进仓库）。
- Metatube 引擎二进制打包在镜像里（/usr/local/bin/metatube-server），
  本模块以子进程方式在本机端口拉起，面板通过 localhost 调其 API：
    GET /v1/movies/search?q=番号&fallback=true
    GET /v1/movies/{provider}/{id}?lazy=true
  响应为 {"data": ...} 信封，字段 id/number/title/provider/thumb_url/
  cover_url/big_cover_url/summary/actors/genres/director/maker/score。
- 代理：用户填旁路由 IP，自动探测常用端口；探测到的代理给 TMDB 请求
  和 Metatube 子进程（HTTP_PROXY/HTTPS_PROXY）共用。
- 直连时 TMDB 域名走内置 DoH 解析（阿里/腾讯公共 DoH）：国内普通 DNS
  常把 api.themoviedb.org 解析成污染 IP 导致超时，域名本身直连可达。
  只对 TMDB 域名生效，解析失败回退系统 DNS；URL 不变，TLS SNI/证书
  校验仍按原域名。Metatube 子进程是 Go 二进制不受此影响，靠容器
  DNS（compose 里 dns 指向旁路由）或代理出网。
- 封面逐部存「文件名-poster.jpg」、简介「文件名.nfo」（Emby 按文件名
  识别，一个目录多部片不互相覆盖）；电视剧写 poster.jpg + tvshow.nfo。
- 内置引擎另开对外端口（默认 8080）代理转发到引擎 18080，Emby 的
  Metatube 插件服务器填 http://NAS的IP:8080/ 即可联动识别，转发前
  自动拉起引擎，不用再单独跑 Metatube 容器。
"""

import difflib
import json
import math
import os
import re
import socket
import subprocess
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from xml.sax.saxutils import escape as xml_escape

import httpx
from fastapi import APIRouter
from fastapi.responses import FileResponse, HTMLResponse
from pydantic import BaseModel

from . import config

router = APIRouter()

_CFG_FILE = config.DATA_DIR / "scrape.json"
_DEFAULT_DIRS = [os.getenv("STRM_DIR", "/strm")]
_cfg = {
    "tmdb_key": "",
    "proxy_ip": "",
    "proxy_url": "",
    "auto_scrape": True,
    "make_nfo": True,
    "skip_existing": True,
    "skip_failed": True,
    "source_mode": "tmdb_first",
    "douban_cookie": "",
    "dirs": list(_DEFAULT_DIRS),
}
try:
    _saved = json.loads(_CFG_FILE.read_text(encoding="utf-8"))
    for _k in _cfg:
        if _k in _saved:
            _cfg[_k] = _saved[_k]
except Exception:
    pass

PROXY_PORTS = [7890, 1080, 8080, 3128, 10809, 20171]
MEDIA_EXTS = {".strm", ".mp4", ".mkv", ".avi", ".mov", ".wmv", ".flv",
              ".webm", ".mpg", ".mpeg", ".ts", ".m2ts", ".iso"}
POSTER_NAMES = ("poster.jpg", "poster.png", "folder.jpg", "cover.jpg")


def _save_cfg() -> None:
    _CFG_FILE.parent.mkdir(parents=True, exist_ok=True)
    _CFG_FILE.write_text(json.dumps(_cfg, ensure_ascii=False),
                         encoding="utf-8")
    try:
        os.chmod(_CFG_FILE, 0o600)
    except Exception:
        pass


_FAILED_FILE = config.DATA_DIR / "scrape-failed.json"
_failed = {}
try:
    _loaded = json.loads(_FAILED_FILE.read_text(encoding="utf-8"))
    if isinstance(_loaded, dict):
        _failed = {str(k): v for k, v in _loaded.items()
                   if isinstance(v, dict)}
except Exception:
    pass


def _save_failed() -> None:
    try:
        _FAILED_FILE.parent.mkdir(parents=True, exist_ok=True)
        _FAILED_FILE.write_text(
            json.dumps(_failed, ensure_ascii=False, indent=1),
            encoding="utf-8")
    except Exception as exc:
        print(f"[scrape] 失败记录保存失败：{exc}", flush=True)


def _record_failed(path: str, reason: str) -> None:
    with _lock:
        _failed[str(path)] = {
            "name": Path(path).name, "reason": reason or "识别失败",
            "time": time.strftime("%Y-%m-%d %H:%M:%S")}
        _save_failed()


def _clear_failed(path: str) -> None:
    with _lock:
        if _failed.pop(str(path), None) is not None:
            _save_failed()


def _prune_failed() -> int:
    """清理文件已改名/删除的记录；父目录不存在（未挂载）时保留。"""
    gone = [p for p in _failed
            if Path(p).parent.exists() and not _safe_exists(Path(p))]
    if gone:
        with _lock:
            for p in gone:
                _failed.pop(p, None)
            _save_failed()
    return len(gone)


_state = {"running": False, "stop_requested": False, "log": [],
          "results": [], "dir_stats": [],
          "stats": {"total": 0, "has_poster": 0, "pending": 0, "failed": 0}}
_lock = threading.RLock()  # _log 会在持锁代码路径里被调用，必须可重入


def _log(msg: str) -> None:
    line = f"[{time.strftime('%H:%M:%S')}] {msg}"
    print(f"[scrape] {msg}", flush=True)
    with _lock:
        _state["log"] = (_state["log"] + [line])[-300:]


METATUBE_BIN = os.getenv("METATUBE_BIN", "/usr/local/bin/metatube-server")
METATUBE_PORT = int(os.getenv("METATUBE_PORT", "18080"))
_mt_proc = None
_mt_proxy_used = None


def _mt_base() -> str:
    return f"http://127.0.0.1:{METATUBE_PORT}"


def _mt_alive() -> bool:
    try:
        with httpx.Client(timeout=2) as c:
            return c.get(_mt_base() + "/").status_code < 500
    except Exception:
        return False


def ensure_metatube():
    """确保内置 Metatube 引擎在跑。返回 (可用, 说明)。"""
    global _mt_proc, _mt_proxy_used
    proxy = _cfg.get("proxy_url") or ""
    if _mt_alive() and _mt_proxy_used == proxy:
        return True, "内置引擎运行中"
    if not Path(METATUBE_BIN).exists():
        return False, "未找到内置引擎（本地开发环境无二进制，Docker 镜像内自带）"
    if _mt_proc and _mt_proc.poll() is None:
        _mt_proc.terminate()
        try:
            _mt_proc.wait(timeout=5)
        except Exception:
            _mt_proc.kill()
    env = dict(os.environ)
    env["PORT"] = str(METATUBE_PORT)
    env["GIN_MODE"] = "release"
    if proxy:
        env["HTTP_PROXY"] = proxy
        env["HTTPS_PROXY"] = proxy
        env["http_proxy"] = proxy
        env["https_proxy"] = proxy
    env["NO_PROXY"] = "127.0.0.1,localhost"
    db = config.DATA_DIR / "metatube.db"
    db.parent.mkdir(parents=True, exist_ok=True)
    try:
        _mt_proc = subprocess.Popen(
            [METATUBE_BIN, "-dsn", str(db)],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception as exc:
        return False, f"内置引擎启动失败：{exc}"
    _mt_proxy_used = proxy
    for _ in range(30):
        if _mt_alive():
            return True, "内置引擎运行中"
        if _mt_proc.poll() is not None:
            return False, "内置引擎启动后退出，请看容器日志"
        time.sleep(0.5)
    return False, "内置引擎启动超时"


# ---- Emby 联动：对外端口代理转发到内置引擎 ----
# Emby 的 Metatube 插件服务器填 http://NAS的IP:8080/，点识别时请求
# 先到这里，转发前确保引擎已拉起（懒启动对 Emby 透明）。
METATUBE_PUBLIC_PORT = int(os.getenv("METATUBE_PUBLIC_PORT", "8080"))
_public_server = None


class _MetatubeProxyHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def _forward(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else None
        ok, msg = ensure_metatube()
        if not ok:
            payload = json.dumps({"error": msg},
                                 ensure_ascii=False).encode()
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(payload)
            return
        headers = {k: v for k, v in self.headers.items()
                   if k.lower() not in ("host", "connection",
                                        "content-length")}
        try:
            with httpx.Client(timeout=120, trust_env=False) as c:
                r = c.request(self.command, _mt_base() + self.path,
                              headers=headers, content=body)
        except Exception as exc:
            payload = json.dumps({"error": f"引擎请求失败：{exc}"},
                                 ensure_ascii=False).encode()
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(payload)
            return
        self.send_response(r.status_code)
        for k, v in r.headers.items():
            if k.lower() in ("transfer-encoding", "connection",
                             "content-length", "content-encoding"):
                continue
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(r.content)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(r.content)

    do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = do_HEAD = _forward


def start_metatube_proxy():
    """启动 Emby 联动代理端口（幂等）。返回 (可用, 说明)。"""
    global _public_server
    if not METATUBE_PUBLIC_PORT:
        return False, "Emby 联动端口已禁用（METATUBE_PUBLIC_PORT=0）"
    if _public_server is not None:
        return True, f"Emby 联动端口 {METATUBE_PUBLIC_PORT} 已开放"
    try:
        _public_server = ThreadingHTTPServer(
            ("0.0.0.0", METATUBE_PUBLIC_PORT), _MetatubeProxyHandler)
    except OSError as exc:
        return False, f"Emby 联动端口 {METATUBE_PUBLIC_PORT} 启动失败：{exc}"
    threading.Thread(target=_public_server.serve_forever,
                     daemon=True).start()
    print(f"[scrape] Emby 联动代理已监听 {METATUBE_PUBLIC_PORT} -> "
          f"内置引擎 {METATUBE_PORT}", flush=True)
    return True, f"Emby 联动端口 {METATUBE_PUBLIC_PORT} 已开放"


def _normalize_proxy_input(raw: str):
    s = (raw or "").strip()
    s = re.sub(r"^\w+://", "", s).rstrip("/")
    if ":" in s:
        host, _, port = s.rpartition(":")
        if port.isdigit():
            return host, int(port)
    return s, None


def _test_proxy(proxy_url: str) -> bool:
    try:
        with httpx.Client(proxy=proxy_url, timeout=5,
                          follow_redirects=True) as c:
            r = c.get("https://api.themoviedb.org/3/")
            return r.status_code < 500
    except Exception:
        return False


def detect_proxy(raw: str):
    host, port = _normalize_proxy_input(raw)
    if not host:
        return "", "未填代理，直连"
    ports = [port] if port else PROXY_PORTS
    for p in ports:
        try:
            with socket.create_connection((host, p), timeout=1.5):
                pass
        except Exception:
            continue
        url = f"http://{host}:{p}"
        if _test_proxy(url):
            return url, f"代理可用：{url}"
    return "", (f"在 {host} 上没探测到可用代理端口（试过 {ports}），"
                "请确认代理已开启局域网代理，或代理地址填的是带端口的完整地址")


# ---- 内置 DoH 解析：绕开 TMDB 域名 DNS 污染 ----
# 实测（2026-12-28）：旁路由 DNS 给的 IP 直连 TMDB 0.3s 通，腾讯 DoH
# 给的 IP 连不通，阿里 DoH 要走 /resolve 接口。所以不盲信任何一家：
# 系统 DNS + 两家 DoH 的候选 IP 全收集，TCP 探测 443，能通的按延迟
# 排序优先。DNS 干净的环境走系统 IP，污染的环境自动落到 DoH IP。
_DOH_HOSTS = {"api.themoviedb.org", "image.tmdb.org",
              "www.themoviedb.org", "api.tmdb.org"}
_DOH_ENDPOINTS = ["https://dns.alidns.com/resolve",
                  "https://doh.pub/dns-query"]
_doh_cache = {}          # host -> (过期时间戳, [ip, ...] 已按可达性排序)
_doh_lock = threading.Lock()
_orig_getaddrinfo = socket.getaddrinfo
_doh_installed = False


def _doh_query(host: str):
    ips = []
    for ep in _DOH_ENDPOINTS:
        try:
            with httpx.Client(timeout=5, trust_env=False) as c:
                r = c.get(ep, params={"name": host, "type": "A"},
                          headers={"Accept": "application/dns-json"})
                r.raise_for_status()
                for ans in r.json().get("Answer", []):
                    if ans.get("type") == 1 and ans.get("data"):
                        ips.append(ans["data"])
        except Exception:
            continue
    return ips


def _probe_ips(ips):
    """并行 TCP 探测 443，返回 (可达按延迟排序, 不可达)。"""
    results = {}

    def probe(ip):
        t = time.time()
        try:
            with socket.create_connection((ip, 443), timeout=2.5):
                results[ip] = time.time() - t
        except Exception:
            results[ip] = None

    threads = [threading.Thread(target=probe, args=(ip,), daemon=True)
               for ip in ips]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=3)
    ok = sorted([ip for ip in ips if results.get(ip) is not None],
                key=lambda ip: results[ip])
    bad = [ip for ip in ips if results.get(ip) is None]
    return ok, bad


def _doh_resolve(host: str):
    """候选 IP（系统 DNS + DoH）探测排序后返回；失败返回 []。"""
    now = time.time()
    with _doh_lock:
        hit = _doh_cache.get(host)
        if hit and hit[0] > now:
            return list(hit[1])
    candidates = []
    try:
        for ans in _orig_getaddrinfo(host, 443, socket.AF_INET,
                                     socket.SOCK_STREAM):
            if ans[4][0] not in candidates:
                candidates.append(ans[4][0])
    except Exception:
        pass
    for ip in _doh_query(host):
        if ip not in candidates:
            candidates.append(ip)
    if not candidates:
        return []
    ok, bad = _probe_ips(candidates[:8])
    ordered = ok + bad
    with _doh_lock:
        _doh_cache[host] = (now + 600, ordered)
    return ordered


def _doh_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    if isinstance(host, str) and host.lower() in _DOH_HOSTS \
            and family in (0, socket.AF_INET, socket.AF_UNSPEC):
        ips = _doh_resolve(host.lower())
        if ips:
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "",
                     (ip, port)) for ip in ips]
    return _orig_getaddrinfo(host, port, family, type, proto, flags)


def _install_doh() -> None:
    global _doh_installed
    if not _doh_installed:
        socket.getaddrinfo = _doh_getaddrinfo
        _doh_installed = True


_install_doh()


def _http_client(timeout: float = 20) -> httpx.Client:
    proxy = _cfg.get("proxy_url") or None
    return httpx.Client(proxy=proxy, timeout=timeout, follow_redirects=True,
                        trust_env=False,
                        headers={"User-Agent": "Emby-Assistant/1.4"})


# 日期型番号（PACO/一本道/10musume 用下划线，CARIB 用连字符）：
# 文件名常见 112126_100-PACO、PACO-112126_100、010123_001 等写法，
# 查询词统一成引擎认的日期_序号 / 日期-序号，不要把下划线改成连字符
_DATE_BRANDS_UNDERSCORE = {"PACO", "1PONDO", "10MUSUME"}
_DATE_BRANDS = _DATE_BRANDS_UNDERSCORE | {"CARIB"}


def _date_number(date: str, seq: str, brand: str = ""):
    month, day = int(date[:2]), int(date[2:4])
    if not (1 <= month <= 12 and 1 <= day <= 31):
        return None
    sep = "-" if brand.upper() == "CARIB" else "_"
    return f"{date}{sep}{seq}"


_NUMBER_PATTERNS = [
    (re.compile(r"FC2[-_ ]?PPV[-_ ]?(\d{6,8})", re.I),
     lambda m: f"FC2-PPV-{m.group(1)}"),
    (re.compile(r"FC2[-_ ]?(\d{6,8})(?!\d)", re.I),
     lambda m: f"FC2-{m.group(1)}"),
    # 品牌在后：112126_100-PACO / 010123-001-CARIB
    (re.compile(r"\b(\d{6})[-_](\d{2,4})[-_ ]"
                r"(PACO|1PONDO|10MUSUME|CARIB)\b", re.I),
     lambda m: _date_number(m.group(1), m.group(2), m.group(3))),
    # 品牌在前：PACO-112126_100 / 1PONDO010123_001 / CARIB-010123-001
    (re.compile(r"\b(PACO|1PONDO|10MUSUME|CARIB)[-_ ]?"
                r"(\d{6})[-_](\d{2,4})\b", re.I),
     lambda m: _date_number(m.group(2), m.group(3), m.group(1))),
    (re.compile(r"\b(HEYZO|MURA|KIN8)[-_ ]?(\d{3,8})", re.I),
     lambda m: f"{m.group(1).upper()}-{m.group(2)}"),
    (re.compile(r"\b([A-Z]{2,6})[-_ ](\d{2,5})\b", re.I),
     lambda m: f"{m.group(1).upper()}-{m.group(2)}"),
    (re.compile(r"\b([A-Z]{3,6})(\d{3,4})\b", re.I),
     lambda m: f"{m.group(1).upper()}-{m.group(2)}"),
    # 裸日期型：下划线保留（一本道/PACO），连字符保留（CARIB）
    (re.compile(r"\b(\d{6})_(\d{2,4})\b"),
     lambda m: _date_number(m.group(1), m.group(2))),
    (re.compile(r"\b(\d{6})-(\d{3})\b"),
     lambda m: _date_number(m.group(1), m.group(2), "CARIB")),
]
_NOT_NUMBER_PREFIX = {"MP4", "MKV", "AVI", "MOV", "ISO", "STRM", "H264",
                      "H265", "X264", "X265", "HEVC", "WEB", "HDR", "FHD",
                      "UHD", "CHS", "CHT", "ENG", "EP", "S", "SEASON"}


def extract_number(name: str):
    stem = Path(name).stem.upper()
    for pat, fmt in _NUMBER_PATTERNS:
        m = pat.search(stem)
        if not m:
            continue
        num = fmt(m)
        if not num:
            continue
        if num.split("-")[0] in _NOT_NUMBER_PREFIX:
            continue
        if re.fullmatch(r"[A-Z]{2,6}-(19|20)\d{2}", num):
            continue
        return num
    return None


_QUALITY_TAGS = re.compile(
    r"\b(2160p|1080p|720p|480p|4k|8k|hdr10?\+?|dolby|dovi|web-?dl|webrip|"
    r"bluray|blu-ray|bdrip|dvdrip|hdtv|remux|x26[45]|h\.?26[45]|hevc|avc|"
    r"aac|dts|atmos|truehd|10bit|60fps|ddp?\d(?:\.\d)?|dsnp|amzn|"
    r"hmax|atvp|pmtp|中字|国语|粤语|双语|简繁|字幕|"
    r"完结|全集|高清|超清|蓝光|杜比|全景声)\b", re.I)

# 季集标记：S02E01 / 第3集 / EP05，标记之后全是集名和噪声，整段截掉
_EPISODE_MARK = re.compile(
    r"(?:S\d{1,2}E\d{1,3}|S\d{1,2}(?=[.\s_\-\]]|$)|"
    r"第\s*\d+\s*[集话期季]|EP\d{1,3}\b)", re.I)


def parse_title(name: str):
    stem = Path(name).stem
    m_ep = _EPISODE_MARK.search(stem)
    is_tv = bool(m_ep)
    if m_ep:
        stem = stem[:m_ep.start()]
    # 年份取最后一个（《1917》这类片名本身带年份时，发行年份在后面）；
    # 年份之后通常是分辨率/来源/制作组噪声，整段截掉
    year = None
    years = list(re.finditer(r"(?:19|20)\d{2}", stem))
    if years:
        m = years[-1]
        head = stem[:m.start()].strip(" ._-[]()（）【】")
        if head:
            year = int(m.group(0))
            stem = stem[:m.start()]
        elif len(years) == 1:
            year = int(m.group(0))
            stem = stem[m.end():]
    # 画质/来源标签出现的位置起也截断（无年份命名时防噪声进片名）
    m_q = _QUALITY_TAGS.search(stem)
    if m_q and stem[:m_q.start()].strip(" ._-[]()（）【】"):
        stem = stem[:m_q.start()]
    stem = _QUALITY_TAGS.sub(" ", stem)
    stem = re.sub(r"[\[\]【】()（）._\-]+", " ", stem)
    stem = re.sub(r"\s+", " ", stem).strip()
    stem = re.sub(r"\s*(第\s*\d+\s*[集话期季]|EP?\s*\d+)$", "", stem,
                  flags=re.I).strip()
    return stem, year, is_tv


def _safe_exists(p: Path) -> bool:
    try:
        return p.exists()
    except OSError:
        return False


def _trunc_stem(media: Path, suffix: str) -> str:
    """文件名截断到 stem+suffix 不超过 240 字节（防超长文件名报错）。"""
    stem = media.stem
    budget = 240 - len(suffix.encode("utf-8"))
    raw = stem.encode("utf-8", "ignore")
    if len(raw) > budget:
        stem = raw[:budget].decode("utf-8", "ignore")
    return stem


def _poster_path(media: Path) -> Path:
    return media.parent / (_trunc_stem(media, "-poster.jpg")
                           + "-poster.jpg")


def _nfo_path(media: Path) -> Path:
    return media.parent / (_trunc_stem(media, ".nfo") + ".nfo")


def _poster_of(media: Path, generic_ok: bool = True):
    # 逐部命名优先：文件名-poster.jpg / 文件名.jpg / 文件名-thumb.jpg
    for suf in ("-poster.jpg", ".jpg", "-thumb.jpg"):
        p = media.parent / (_trunc_stem(media, suf) + suf)
        if _safe_exists(p):
            return p
    # 通用名 poster.jpg 只在一目录一部（或电视剧集目录）时算这部的封面，
    # 多片目录里通用名是别部的，不能让整目录都误判已有封面
    if generic_ok:
        for n in POSTER_NAMES:
            p = media.parent / n
            if _safe_exists(p):
                return p
    return None


def _nfo_is_empty(path: Path, media: Path) -> bool:
    """Emby 自己写的空 NFO：无 plot/outline 且标题等于文件名，
    视为缺失，补缺失时重新刮并覆盖。"""
    try:
        text = path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return False
    def tag(name):
        m = re.search(rf"<{name}>(.*?)</{name}>", text, re.S)
        return re.sub(r"<[^>]+>", "", m.group(1)).strip() if m else ""
    if tag("plot") or tag("outline"):
        return False
    title = tag("title")
    return not title or title in (media.stem, media.name)


def _nfo_of(media: Path, generic_ok: bool = True):
    p = _nfo_path(media)
    if _safe_exists(p):
        return None if _nfo_is_empty(p, media) else p
    if generic_ok:
        for n in ("movie.nfo", "tvshow.nfo"):
            p = media.parent / n
            if _safe_exists(p):
                return p
    return None


def scan_dirs(dirs):
    items = []
    for d in dirs:
        root = Path(d)
        try:
            is_dir = root.is_dir()
        except OSError:
            is_dir = False
        if not is_dir:
            _log(f"目录不存在或未挂载：{d}")
            continue
        try:
            found = sorted(root.rglob("*"))
        except OSError as exc:
            _log(f"扫描目录失败 {d}：{exc}")
            continue
        media_files = []
        for p in found:
            try:
                if p.is_file() and p.suffix.lower() in MEDIA_EXTS:
                    media_files.append(p)
            except OSError as exc:
                _log(f"跳过无法访问的文件 {p.name}：{exc}")
                continue
        parent_count = {}
        for p in media_files:
            parent_count[p.parent] = parent_count.get(p.parent, 0) + 1
        for p in media_files:
            # 电视剧集目录的通用 poster.jpg/tvshow.nfo 是整剧共用的，算有
            generic_ok = parent_count[p.parent] == 1 \
                or bool(_EPISODE_MARK.search(p.name))
            items.append({"path": str(p), "name": p.name,
                          "has_poster": _poster_of(p, generic_ok) is not None,
                          "has_nfo": _nfo_of(p, generic_ok) is not None})
    return items


def _dir_stats(dirs, results=None):
    out = []
    for d in dirs:
        items = scan_dirs([d])
        st = _stats_of(items, results or [])
        out.append({"dir": d, "total": st["total"],
                    "has_poster": st["has_poster"],
                    "pending": st["pending"],
                    "missing": not Path(d).is_dir()})
    return out


def _stats_of(items, results):
    return {"total": len(items),
            "has_poster": sum(1 for i in items if i["has_poster"]),
            "pending": sum(1 for i in items if not i["has_poster"]),
            "failed": sum(1 for r in results if r.get("status") == "failed")}


TMDB_API = "https://api.themoviedb.org/3"
TMDB_IMG = "https://image.tmdb.org/t/p/w500"


def _tmdb_auth():
    """TMDB 两种凭据都支持：32 位 API Key 走 api_key 参数，
    v4 读取访问令牌（JWT）走 Authorization Bearer。返回 (params, headers)。"""
    key = (_cfg.get("tmdb_key") or "").strip()
    if not key:
        raise RuntimeError("还没填 TMDB API Key，请在刮削设置里填写保存")
    if "." in key or len(key) > 40:
        return {}, {"Authorization": f"Bearer {key}"}
    return {"api_key": key}, {}


def _tmdb_search(title, year, is_tv):
    auth_params, auth_headers = _tmdb_auth()
    kinds = ["tv", "movie"] if is_tv else ["movie", "tv"]
    out = []
    with _http_client() as c:
        for kind in kinds:
            # 带年份先搜；剧集文件名年份常是季年份而非首播年份，
            # 搜不到再去掉年份重试，靠打分挑年份接近的
            for use_year in ([year, None] if year else [None]):
                params = {**auth_params, "query": title, "language": "zh-CN",
                          "include_adult": "false"}
                if use_year:
                    params["first_air_date_year" if kind == "tv"
                           else "year"] = use_year
                r = c.get(f"{TMDB_API}/search/{kind}", params=params,
                          headers=auth_headers)
                if r.status_code == 401:
                    raise RuntimeError(
                        "TMDB API Key 无效（401），请检查后重新保存")
                r.raise_for_status()
                results = r.json().get("results", [])
                if results:
                    break
            for it in results[:10]:
                date = it.get("release_date") or it.get("first_air_date") or ""
                out.append({
                    "source": "TMDB", "media_type": kind,
                    "id": str(it.get("id")),
                    "title": it.get("title") or it.get("name") or title,
                    "original_title": (it.get("original_title")
                                       or it.get("original_name") or ""),
                    "year": int(date[:4]) if date[:4].isdigit() else None,
                    "score": round(float(it.get("vote_average") or 0), 1),
                    "popularity": float(it.get("popularity") or 0),
                    "overview": it.get("overview") or "",
                    "poster_url": (TMDB_IMG + it["poster_path"])
                    if it.get("poster_path") else "",
                })
            if out:
                break
    return out


def _tmdb_detail(media_type, tmdb_id):
    auth_params, auth_headers = _tmdb_auth()
    with _http_client() as c:
        r = c.get(f"{TMDB_API}/{media_type}/{tmdb_id}",
                  params={**auth_params, "language": "zh-CN",
                          "append_to_response": "credits"},
                  headers=auth_headers)
        r.raise_for_status()
        it = r.json()
    date = it.get("release_date") or it.get("first_air_date") or ""
    actors = [a.get("name", "") for a in
              (it.get("credits") or {}).get("cast", [])[:10]]
    return {
        "source": "TMDB", "media_type": media_type, "id": str(it.get("id")),
        "title": it.get("title") or it.get("name") or "",
        "original_title": (it.get("original_title")
                           or it.get("original_name") or ""),
        "release_date": date,
        "studio": ", ".join(c.get("name", "") for c in
                            (it.get("production_companies")
                             or it.get("networks") or [])[:3]
                            if c.get("name")),
        "year": int(date[:4]) if date[:4].isdigit() else None,
        "score": round(float(it.get("vote_average") or 0), 1),
        "overview": it.get("overview") or "",
        "genres": [g.get("name", "") for g in it.get("genres", [])],
        "actors": actors,
        "poster_url": (TMDB_IMG + it["poster_path"])
        if it.get("poster_path") else "",
    }



# ---- 豆瓣数据源：国内直连，无官方 API，走搜索建议接口+条目页 ----
# 反爬：请求间隔限速 + 结果缓存；海报图床防盗链，下载必须带 Referer。
_DOUBAN_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
              "AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/124.0 Safari/537.36")
_douban_lock = threading.Lock()
_douban_last = [0.0]
_douban_cache = {}          # key -> (过期时间戳, 数据)


def _douban_get(url, params=None):
    with _douban_lock:
        wait = 1.2 - (time.time() - _douban_last[0])
        if wait > 0:
            time.sleep(wait)
        _douban_last[0] = time.time()
    headers = {"User-Agent": _DOUBAN_UA,
               "Referer": "https://movie.douban.com/"}
    cookie = (_cfg.get("douban_cookie") or "").strip()
    if cookie:
        headers["Cookie"] = cookie
    proxy = _cfg.get("proxy_url") or None
    with httpx.Client(proxy=proxy, timeout=20, follow_redirects=True,
                      trust_env=False, headers=headers) as c:
        r = c.get(url, params=params)
    if r.status_code in (403, 429):
        raise RuntimeError("豆瓣请求被限流（%d），请稍后再试或填豆瓣 Cookie"
                           % r.status_code)
    r.raise_for_status()
    return r


def _douban_search(title, year, is_tv):
    cache_key = ("search", title, year)
    hit = _douban_cache.get(cache_key)
    if hit and hit[0] > time.time():
        return list(hit[1])
    r = _douban_get("https://movie.douban.com/j/subject_suggest",
                    params={"q": title})
    out = []
    for it in r.json() or []:
        if it.get("type") not in ("movie", "tv"):
            continue
        y = it.get("year")
        out.append({
            "source": "豆瓣", "media_type": it.get("type") or "movie",
            "id": str(it.get("id", "")),
            "title": it.get("title") or title,
            "original_title": (it.get("original_title")
                               or it.get("sub_title") or ""),
            "year": int(y) if str(y).isdigit() else None,
            "score": "", "overview": "",
            "poster_url": it.get("img") or "",
        })
        if len(out) >= 10:
            break
    _douban_cache[cache_key] = (time.time() + 3600, list(out))
    return out


def _douban_detail(douban_id, media_type="movie"):
    cache_key = ("detail", str(douban_id))
    hit = _douban_cache.get(cache_key)
    if hit and hit[0] > time.time():
        return dict(hit[1])
    # 条目网页有反爬验证页，移动端 rexxar 接口可直连拿到完整数据
    kind = "tv" if media_type == "tv" else "movie"
    info = None
    try:
        r = _douban_get(
            f"https://m.douban.com/rexxar/api/v2/{kind}/{douban_id}")
        d = r.json()
        rating = (d.get("rating") or {}).get("value") or ""
        poster = ((d.get("pic") or {}).get("large")
                  or d.get("cover_url") or "")
        poster = re.sub(r"/view/photo/[sm]_ratio_poster/",
                        "/view/photo/l_ratio_poster/", poster)
        year = str(d.get("year") or "")
        info = {
            "source": "豆瓣", "media_type": kind, "id": str(douban_id),
            "title": d.get("title") or "",
            "original_title": d.get("original_title") or "",
            "release_date": (str(d.get("pubdate") or [ ""])[0]
                             if isinstance(d.get("pubdate"), list)
                             else str(d.get("pubdate") or ""))[:10],
            "year": int(year) if year.isdigit() else None,
            "score": rating, "overview": d.get("intro") or "",
            "genres": d.get("genres") or [],
            "actors": [a.get("name", "") for a in
                       (d.get("actors") or [])[:10]],
            "poster_url": poster,
        }
    except Exception:
        info = None
    if not info or not info.get("title"):
        # 兜底：抓条目页（填了 Cookie 时更容易过反爬）
        r = _douban_get(f"https://movie.douban.com/subject/{douban_id}/")
        html = r.text

        def grab(pat, default=""):
            m = re.search(pat, html, re.S)
            return re.sub(r"<[^>]+>", "", m.group(1)).strip() \
                if m else default

        year = grab(r'<span class="year">\((\d{4})\)</span>')
        poster = grab(r'<img src="(https://img\d+\.doubanio\.com/[^"]+)"'
                      r'[^>]*title="点击看更多海报"')
        poster = re.sub(r"/view/photo/s_ratio_poster/",
                        "/view/photo/l_ratio_poster/", poster)
        info = {
            "source": "豆瓣", "media_type": kind, "id": str(douban_id),
            "title": grab(r'<span property="v:itemreviewed">(.*?)</span>'),
            "year": int(year) if year.isdigit() else None,
            "score": grab(r'<strong class="ll rating_num" '
                          r'property="v:average">([\d.]+)</strong>'),
            "overview": re.sub(
                r"\s+", " ",
                grab(r'<span property="v:summary"[^>]*>(.*?)</span>')).strip(),
            "genres": re.findall(r'<span property="v:genre">(.*?)</span>',
                                 html),
            "actors": re.findall(
                r'<a href="/celebrity/\d+/" rel="v:starring">(.*?)</a>',
                html)[:10],
            "poster_url": poster,
        }
    _douban_cache[cache_key] = (time.time() + 86400, dict(info))
    return info


def _mt_search(number):
    ok, msg = ensure_metatube()
    if not ok:
        raise RuntimeError(msg)
    with httpx.Client(timeout=60) as c:
        r = c.get(_mt_base() + "/v1/movies/search",
                  params={"q": number, "fallback": "true"})
        if r.status_code == 404:
            return []  # 引擎没查到该番号，不是网络/代理故障
        r.raise_for_status()
        data = r.json().get("data") or []
    out = []
    for it in data[:5]:
        out.append({
            "source": "Metatube", "provider": it.get("provider", ""),
            "id": str(it.get("id", "")), "number": it.get("number", number),
            "title": it.get("title") or number,
            "score": it.get("score") or "",
            "overview": it.get("summary") or "",
            "poster_url": it.get("cover_url") or it.get("thumb_url") or "",
        })

    def norm(s):
        return re.sub(r"[^A-Z0-9]", "", str(s).upper())

    out.sort(key=lambda x: norm(x["number"]) != norm(number))
    return out


def _mt_detail(provider, mid):
    ok, msg = ensure_metatube()
    if not ok:
        raise RuntimeError(msg)
    with httpx.Client(timeout=60) as c:
        r = c.get(f"{_mt_base()}/v1/movies/{provider}/{mid}",
                  params={"lazy": "true"})
        r.raise_for_status()
        it = r.json().get("data") or {}
    date = str(it.get("release_date") or "")
    return {
        "source": "Metatube", "provider": provider, "id": mid,
        "number": it.get("number", ""), "title": it.get("title") or "",
        "release_date": date, "studio": it.get("maker") or "",
        "director": it.get("director") or "",
        "year": int(date[:4]) if date[:4].isdigit() else None,
        "score": it.get("score") or "", "overview": it.get("summary") or "",
        "genres": it.get("genres") or [], "actors": it.get("actors") or [],
        "poster_url": it.get("big_cover_url") or it.get("cover_url")
        or it.get("thumb_url") or "",
    }


def _download_poster(url, dest, info=None) -> bool:
    if not url:
        return False
    urls = [url]
    # 番号封面优先走内置引擎图片接口（裁剪/防盗链），路径必须带
    # provider/id：/v1/images/primary/{provider}/{id}?url=...
    if info and info.get("source") == "Metatube" \
            and info.get("provider") and info.get("id"):
        urls.insert(0, _mt_base() + "/v1/images/primary/"
                    + urllib.parse.quote(str(info["provider"]), safe="")
                    + "/" + urllib.parse.quote(str(info["id"]), safe="")
                    + "?url=" + urllib.parse.quote(url, safe=""))
    for u in urls:
        try:
            if u.startswith(_mt_base()):
                with httpx.Client(timeout=30) as c:
                    r = c.get(u)
            else:
                headers = {}
                if "doubanio.com" in u:
                    headers = {"User-Agent": _DOUBAN_UA,
                               "Referer": "https://movie.douban.com/"}
                with _http_client(timeout=30) as c:
                    r = c.get(u, headers=headers)
            if r.status_code == 200 and len(r.content) > 1024:
                dest.write_bytes(r.content)
                return True
        except Exception:
            continue
    return False


def _write_nfo(media, info) -> None:
    is_tv = info.get("media_type") == "tv"
    root = "tvshow" if is_tv else "movie"
    title = str(info.get("title") or "")
    number = str(info.get("number") or "")
    # 番号标题加番号前缀，对齐 Emby Metatube 插件格式
    if number and not title.upper().startswith(number.upper()):
        title = f"{number} {title}".strip()
    date = str(info.get("release_date") or "")[:10]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        date = ""
    overview = str(info.get("overview") or "")
    # FC2 等源站 summary 恒空，插件用「配信開始日 日期」当简介兜底
    outline = overview or (f"配信開始日 {date}"
                           if number and date else "")
    parts = [f"<{root}>",
             f"  <title>{xml_escape(title)}</title>"]
    original = str(info.get("original_title") or "")
    if original and original != title:
        parts.append(f"  <originaltitle>{xml_escape(original)}"
                     "</originaltitle>")
    if number:
        parts.append("  <uniqueid type=\"metatube\">"
                     f"{xml_escape(number)}</uniqueid>")
    if info.get("year"):
        parts.append(f"  <year>{info['year']}</year>")
    if date:
        parts.append(f"  <premiered>{date}</premiered>")
        parts.append(f"  <releasedate>{date}</releasedate>")
    if info.get("score"):
        parts.append(f"  <rating>{info['score']}</rating>")
    if outline:
        parts.append(f"  <outline>{xml_escape(outline)}</outline>")
    if overview:
        parts.append(f"  <plot>{xml_escape(overview)}</plot>")
    elif outline:
        parts.append(f"  <plot>{xml_escape(outline)}</plot>")
    if info.get("studio"):
        parts.append(f"  <studio>{xml_escape(str(info['studio']))}"
                     "</studio>")
    if info.get("director"):
        parts.append("  <director>"
                     f"{xml_escape(str(info['director']))}</director>")
    for g in info.get("genres") or []:
        parts.append(f"  <genre>{xml_escape(str(g))}</genre>")
    for a in info.get("actors") or []:
        parts.append(f"  <actor><name>{xml_escape(str(a))}</name></actor>")
    parts.append(f"</{root}>")
    # 电视剧写 tvshow.nfo（整剧一份）；电影/番号逐部写「文件名.nfo」
    dest = media.parent / "tvshow.nfo" if is_tv else _nfo_path(media)
    dest.write_text("\n".join(parts), encoding="utf-8")


def _apply_result(media, info):
    # 电视剧封面整剧一份 poster.jpg；电影/番号逐部「文件名-poster.jpg」
    dest = media.parent / "poster.jpg" \
        if info.get("media_type") == "tv" else _poster_path(media)
    got = _download_poster(info.get("poster_url", ""), dest, info)
    if _cfg.get("make_nfo"):
        try:
            _write_nfo(media, info)
        except Exception as exc:
            _log(f"{media.name} NFO 写入失败：{exc}")
    return {"path": str(media), "name": media.name,
            "title": info.get("title") or media.stem,
            "source": info.get("source", ""), "score": info.get("score", ""),
            "year": info.get("year"), "number": info.get("number", ""),
            "status": "ok" if got else "failed",
            "message": "刮削成功" if got else "匹配到了但封面下载失败",
            "poster": "/api/scrape/poster?path="
            + urllib.parse.quote(str(media)) if got else "",
            "_info": info}


def _fail(media, title, source, message, number=""):
    return {"path": str(media), "name": media.name, "status": "failed",
            "title": title, "source": source, "score": "",
            "number": number, "message": message}


# ---- 候选打分：标题相似度 + 年份 + 类型，最高分过阈值直接下 ----
# 旧逻辑多结果且年份对不上就「待确认」，英文剧名文件名没年份，
# 每集都卡住。文件名剧名和 TMDB 原名通常完全一致，打分能稳选。
_MATCH_THRESHOLD = 60.0


def _norm_title(s: str) -> str:
    return re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "", str(s or "").lower())


def _title_similarity(query: str, cand: dict) -> float:
    q = _norm_title(query)
    if not q:
        return 0.0
    best = 0.0
    for name in (cand.get("title"), cand.get("original_title")):
        n = _norm_title(name)
        if not n:
            continue
        if n == q:
            return 1.0
        sim = difflib.SequenceMatcher(None, q, n).ratio()
        if q in n or n in q:
            # 一方包含另一方（如带季名/副标题），按长度比给高分
            sim = max(sim, 0.75 + 0.25 * min(len(q), len(n))
                      / max(len(q), len(n)))
        best = max(best, sim)
    return best


def _score_candidate(query, year, is_tv, cand) -> float:
    score = _title_similarity(query, cand) * 70
    if year and cand.get("year"):
        diff = abs(int(cand["year"]) - int(year))
        if diff == 0:
            score += 15
        elif diff == 1:
            score += 5
        else:
            score -= min(20, diff * 4)
    want = "tv" if is_tv else "movie"
    score += 10 if cand.get("media_type") == want else -15
    pop = cand.get("popularity") or 0
    if pop:
        score += min(5.0, math.log10(pop + 1) * 2)
    if cand.get("poster_url"):
        score += 3
    return score


def _pick_best(cands, title, year, is_tv):
    """返回 (最佳候选或 None, 最高分)。候选按分排序并写入 match_score。"""
    scored = sorted(
        ((_score_candidate(title, year, is_tv, c), c) for c in cands),
        key=lambda x: -x[0])
    for s, c in scored:
        c["match_score"] = round(s, 1)
    if not scored:
        return None, 0.0
    top_score, top = scored[0]
    return (top if top_score >= _MATCH_THRESHOLD else None), top_score


def scrape_one(path, query="", pick=None):
    media = Path(path)
    if not _safe_exists(media):
        return _fail(media, media.stem, "", "文件不存在")
    number = None
    try:
        if pick:
            if pick.get("source") == "Metatube":
                info = _mt_detail(pick["provider"], pick["id"])
            elif pick.get("source") == "豆瓣":
                info = _douban_detail(pick["id"], pick.get("media_type", "movie"))
                info["media_type"] = pick.get("media_type", "movie")
            else:
                info = _tmdb_detail(pick.get("media_type", "movie"),
                                    pick["id"])
            return _apply_result(media, info)
        # 带季集标记的是电视剧，不走番号识别（防剧名里的字母数字误判）
        number = None if _EPISODE_MARK.search(media.name) \
            else extract_number(query or media.name)
        if number:
            cands = _mt_search(number)
            if not cands:
                return _fail(media, number, "Metatube",
                             f"没查到番号 {number}", number)
            top = cands[0]
            info = _mt_detail(top["provider"], top["id"]) \
                if top.get("provider") and top.get("id") else top
            return _apply_result(media, info)
        title, year, is_tv = parse_title(query or media.name)
        if query:
            title = re.sub(r"(19|20)\d{2}", "", query).strip() or query
        if not title:
            return _fail(media, media.stem, "", "识别不出片名，请手动搜索")
        mode = _cfg.get("source_mode") or "tmdb_first"
        order = {"tmdb_first": ["TMDB", "豆瓣"],
                 "douban_first": ["豆瓣", "TMDB"],
                 "tmdb_only": ["TMDB"], "douban_only": ["豆瓣"]}.get(
                     mode, ["TMDB", "豆瓣"])
        errors = []
        multi = None
        for src in order:
            try:
                cands = (_tmdb_search(title, year, is_tv)
                         if src == "TMDB"
                         else _douban_search(title, year, is_tv))
            except Exception as exc:
                errors.append(f"{src}：{exc}")
                continue
            if not cands:
                errors.append(f"{src} 没查到《{title}》")
                continue
            top, top_score = _pick_best(cands, title, year, is_tv)
            if top is None and not query:
                # 最高分都不过阈值：先记下，再试下一个数据源，
                # 都不行才报待确认（手动搜索时直接取最高分）
                if multi is None:
                    multi = {"path": path, "name": media.name,
                             "status": "multi", "title": title,
                             "source": src, "score": "",
                             "message": "多个结果待确认",
                             "candidates": cands}
                errors.append(f"{src} 匹配度不足（最高 {top_score:.0f} 分）")
                continue
            if top is None:
                top = max(cands, key=lambda c: c.get("match_score", 0))
            if src == "TMDB":
                info = _tmdb_detail(top["media_type"], top["id"])
            else:
                info = _douban_detail(top["id"], top.get("media_type", "movie"))
                info["media_type"] = top.get("media_type", "movie")
                if not info.get("poster_url"):
                    info["poster_url"] = top.get("poster_url", "")
                if not info.get("title"):
                    info["title"] = top.get("title", title)
            return _apply_result(media, info)
        if multi is not None:
            return multi
        return _fail(media, title, order[0], "；".join(errors))
    except httpx.HTTPStatusError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            if number:
                return _fail(media, number, "Metatube",
                             f"没查到番号 {number}", number)
            return _fail(media, media.stem, "", "没查到（404）")
        return _fail(media, media.stem, "",
                     f"网络请求失败（检查代理设置）：{exc}")
    except httpx.HTTPError as exc:
        return _fail(media, media.stem, "",
                     f"网络请求失败（检查代理设置）：{exc}")
    except Exception as exc:
        return _fail(media, media.stem, "", str(exc))


def run_scrape(only_missing=False, dirs=None, retry_failed=False) -> None:
    with _lock:
        if _state["running"]:
            return
        _state["running"] = True
        _state["stop_requested"] = False
        _state["results"] = []
    try:
        use_dirs = dirs or list(_cfg.get("dirs") or _DEFAULT_DIRS)
        items = scan_dirs(use_dirs)
        _log(f"扫描 {use_dirs}，共 {len(items)} 部")
        pruned = _prune_failed()
        if pruned:
            _log(f"清理失败记录 {pruned} 条（文件已改名/删除）")
        skip_failed_on = bool(_cfg.get("skip_failed", True)) \
            and not retry_failed
        if skip_failed_on and _failed:
            _log(f"失败记录 {len(_failed)} 部，本次跳过"
                 "（点「补缺失」重试）")
        ok = fail = skip = skip_failed = 0
        stopped = False
        # 同一部剧只刮一次：剧名 -> {dir, info}，后续集直接跳过；
        # 集在不同目录（如分季文件夹）时复用已刮信息补封面，不再搜索
        tv_done = {}
        for it in items:
            with _lock:
                if _state["stop_requested"]:
                    stopped = True
            if stopped:
                break
            media = Path(it["path"])
            show_title, _y, is_tv = parse_title(it["name"])
            show_key = _norm_title(show_title) \
                if is_tv and show_title else None
            if show_key and show_key in tv_done:
                done = tv_done[show_key]
                if done.get("info") and not it["has_poster"] \
                        and str(media.parent) != done.get("dir"):
                    res = _apply_result(media, done["info"])
                    info = res.pop("_info", None)
                    with _lock:
                        _state["results"].append(res)
                    if res["status"] == "ok":
                        ok += 1
                        _clear_failed(it["path"])
                        _log(f"{it['name']} → 同剧《{show_title}》已刮，"
                             "复用封面")
                    else:
                        fail += 1
                        _record_failed(it["path"],
                                       res.get("message", "识别失败"))
                        _log(f"{it['name']} → "
                             f"{res.get('message', '识别失败')}")
                else:
                    skip += 1
                    _log(f"{it['name']} → 同剧《{show_title}》已刮，跳过")
                continue
            needs_nfo = bool(_cfg.get("make_nfo")) \
                and not it.get("has_nfo")
            if it["has_poster"] and not (only_missing and needs_nfo) \
                    and (_cfg.get("skip_existing")
                         or only_missing or show_key):
                # 已有封面的剧整剧跳过，后续集不再逐集判断
                if show_key:
                    tv_done[show_key] = {"dir": str(media.parent),
                                         "info": None}
                skip += 1
                _clear_failed(it["path"])
                continue
            if skip_failed_on and it["path"] in _failed:
                if show_key:
                    tv_done[show_key] = {"dir": str(media.parent),
                                         "info": None}
                skip_failed += 1
                continue
            res = scrape_one(it["path"])
            info = res.pop("_info", None)
            if show_key:
                tv_done[show_key] = {"dir": str(media.parent),
                                     "info": info
                                     if res["status"] == "ok" else None}
            with _lock:
                _state["results"].append(res)
            if res["status"] == "ok":
                ok += 1
                _clear_failed(it["path"])
                _log(f"{it['name']} → {res['source']} 匹配成功，"
                     "封面已保存")
            elif res["status"] == "multi":
                _record_failed(it["path"], res.get("message", "多个结果待确认"))
                _log(f"{it['name']} → 多个结果待确认")
            else:
                fail += 1
                _record_failed(it["path"], res.get("message", "识别失败"))
                _log(f"{it['name']} → {res.get('message', '识别失败')}")
        ds = _dir_stats(use_dirs, _state["results"])
        final_stats = _stats_of(scan_dirs(use_dirs), _state["results"])
        with _lock:
            _state["stats"] = final_stats
            merged = {x["dir"]: x for x in _state["dir_stats"]}
            for x in ds:
                merged[x["dir"]] = x
            _state["dir_stats"] = list(merged.values())
        if stopped:
            _log(f"已停止刮削：成功 {ok}，失败 {fail}，跳过 {skip}，"
                 f"失败跳过 {skip_failed}")
        else:
            _log(f"完成：成功 {ok}，失败 {fail}，跳过 {skip}，"
                 f"失败跳过 {skip_failed}")
    finally:
        with _lock:
            _state["running"] = False
            _state["stop_requested"] = False


def auto_scrape_after_sync() -> None:
    if not _cfg.get("auto_scrape"):
        return
    threading.Thread(target=run_scrape, kwargs={"only_missing": True},
                     daemon=True).start()


class SettingsIn(BaseModel):
    tmdb_key: str = ""
    proxy_ip: str = ""
    auto_scrape: bool = True
    make_nfo: bool = True
    skip_existing: bool = True
    skip_failed: bool = True
    source_mode: str = "tmdb_first"
    douban_cookie: str = ""
    dirs: list = []


class RunIn(BaseModel):
    only_missing: bool = False
    dirs: list = []
    save_dirs: bool = True


class ItemIn(BaseModel):
    path: str
    query: str = ""
    pick: dict | None = None


def _public_settings():
    key = _cfg.get("tmdb_key") or ""
    return {"has_tmdb_key": bool(key),
            "tmdb_key_masked": ("••••••••" + key[-4:]) if key else "",
            "proxy_ip": _cfg.get("proxy_ip", ""),
            "proxy_url": _cfg.get("proxy_url", ""),
            "auto_scrape": bool(_cfg.get("auto_scrape")),
            "make_nfo": bool(_cfg.get("make_nfo")),
            "skip_existing": bool(_cfg.get("skip_existing")),
            "skip_failed": bool(_cfg.get("skip_failed", True)),
            "failed_count": len(_failed),
            "source_mode": _cfg.get("source_mode") or "tmdb_first",
            "has_douban_cookie": bool(_cfg.get("douban_cookie")),
            "dirs": list(_cfg.get("dirs") or _DEFAULT_DIRS)}


@router.get("/api/scrape/settings")
def get_settings():
    running = _mt_alive()
    proxy_ok, proxy_msg = start_metatube_proxy()
    return {"ok": True, "settings": _public_settings(),
            "metatube": {"running": running,
                         "public_port": METATUBE_PUBLIC_PORT,
                         "proxy_ok": proxy_ok,
                         "message": ("内置引擎运行中" if running else ""),
                         "proxy_message": proxy_msg}}


@router.post("/api/scrape/settings")
def save_settings(body: SettingsIn):
    key = body.tmdb_key.strip()
    if key and not key.startswith("•"):
        _cfg["tmdb_key"] = key
    _cfg["proxy_ip"] = body.proxy_ip.strip()
    _cfg["auto_scrape"] = body.auto_scrape
    _cfg["make_nfo"] = body.make_nfo
    _cfg["skip_existing"] = body.skip_existing
    _cfg["skip_failed"] = body.skip_failed
    if body.source_mode in ("tmdb_first", "douban_first",
                            "tmdb_only", "douban_only"):
        _cfg["source_mode"] = body.source_mode
    cookie = body.douban_cookie.strip()
    if cookie and not cookie.startswith("•"):
        _cfg["douban_cookie"] = cookie
    dirs = [str(d).strip() for d in body.dirs if str(d).strip()]
    if dirs:
        _cfg["dirs"] = dirs
    _save_cfg()
    return {"ok": True, "message": "设置已保存",
            "settings": _public_settings()}


@router.post("/api/scrape/proxy-test")
def proxy_test(body: SettingsIn):
    url, msg = detect_proxy(body.proxy_ip)
    _cfg["proxy_ip"] = body.proxy_ip.strip()
    _cfg["proxy_url"] = url
    _save_cfg()
    return {"ok": bool(url) or not body.proxy_ip.strip(),
            "proxy_url": url, "message": msg}


def _persist_dirs(raw) -> list:
    dirs = [str(d).strip() for d in (raw or []) if str(d).strip()]
    if dirs and dirs != _cfg.get("dirs"):
        _cfg["dirs"] = dirs
        _save_cfg()
    return dirs


@router.post("/api/scrape/scan")
def scan(body: RunIn):
    if body.save_dirs:
        dirs = _persist_dirs(body.dirs) \
            or list(_cfg.get("dirs") or _DEFAULT_DIRS)
    else:
        dirs = [str(d).strip() for d in body.dirs if str(d).strip()] \
            or list(_cfg.get("dirs") or _DEFAULT_DIRS)
    ds = _dir_stats(dirs, _state["results"])
    stats = {"total": sum(x["total"] for x in ds),
             "has_poster": sum(x["has_poster"] for x in ds),
             "pending": sum(x["pending"] for x in ds),
             "failed": sum(1 for r in _state["results"]
                           if r.get("status") == "failed")}
    with _lock:
        _state["stats"] = stats
        merged = {x["dir"]: x for x in _state["dir_stats"]}
        for x in ds:
            merged[x["dir"]] = x
        _state["dir_stats"] = list(merged.values())
    missing = [x["dir"] for x in ds if x["missing"]]
    return {"ok": True, "stats": stats, "dir_stats": ds,
            "missing_dirs": missing,
            "message": (f"目录不存在或未挂载：{missing}" if missing else "")}


@router.post("/api/scrape/run")
def run(body: RunIn):
    if _state["running"]:
        return {"ok": False, "message": "刮削正在进行中"}
    if body.save_dirs:
        dirs = _persist_dirs(body.dirs) or None
    else:
        dirs = [str(d).strip() for d in body.dirs if str(d).strip()] or None
    threading.Thread(target=run_scrape,
                     kwargs={"only_missing": body.only_missing,
                             "dirs": dirs,
                             "retry_failed": body.only_missing},
                     daemon=True).start()
    return {"ok": True, "message": "已开始刮削"}


@router.post("/api/scrape/stop")
def stop():
    with _lock:
        if not _state["running"]:
            return {"ok": False, "message": "没有正在进行的刮削"}
        already = _state["stop_requested"]
        _state["stop_requested"] = True
    if not already:
        _log("收到停止请求，当前片刮完即停")
    return {"ok": True, "message": "正在停止，当前片刮完即停"}


@router.get("/api/scrape/status")
def status():
    with _lock:
        return {"ok": True, "running": _state["running"],
                "stop_requested": _state["stop_requested"],
                "log": list(_state["log"]),
                "results": list(_state["results"]),
                "dir_stats": list(_state["dir_stats"]),
                "stats": dict(_state["stats"])}


@router.post("/api/scrape/item")
def item(body: ItemIn):
    res = scrape_one(body.path, query=body.query, pick=body.pick)
    res.pop("_info", None)
    if res["status"] == "ok":
        _clear_failed(body.path)
    else:
        _record_failed(body.path, res.get("message", "识别失败"))
    with _lock:
        _state["results"] = [r for r in _state["results"]
                             if r.get("path") != body.path] + [res]
    _log(f"{Path(body.path).name} → {res.get('message', '')}")
    return {"ok": res["status"] == "ok", "result": res}


@router.post("/api/scrape/skip")
def skip(body: ItemIn):
    with _lock:
        _state["results"] = [r for r in _state["results"]
                             if r.get("path") != body.path]
    return {"ok": True, "message": "已跳过"}


@router.get("/api/scrape/poster")
def poster(path: str):
    media = Path(path)
    try:
        roots = [Path(d).resolve() for d in (_cfg.get("dirs") or _DEFAULT_DIRS)]
        resolved = str(media.resolve())
    except OSError:
        return HTMLResponse("无封面", status_code=404)
    allowed = any(resolved == str(r) or resolved.startswith(str(r) + os.sep)
                  for r in roots)
    p = _poster_of(media) if allowed else None
    if not p:
        return HTMLResponse("无封面", status_code=404)
    return FileResponse(p, media_type="image/jpeg")


@router.get("/scrape", response_class=HTMLResponse)
def scrape_page():
    from .main import APP_VERSION
    from .theme import SHELL_CSS, THEME_CSS, THEME_JS, sidebar_html, \
        topbar_html
    return (SCRAPE_PAGE.replace("__APP_VERSION__", APP_VERSION)
            .replace("__THEME_CSS__", THEME_CSS + SHELL_CSS)
            .replace("__TOPBAR__", topbar_html("🎬", update=True))
            .replace("__SIDEBAR__", sidebar_html("scrape"))
            .replace("__THEME_JS__", THEME_JS)
            .replace("__APP_VERSION__", APP_VERSION))


SCRAPE_PAGE = r"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Emby-Assistant · 封面刮削</title>
<link rel="icon" type="image/png" href="/favicon.ico">
<style>
:root{--blue:#2563eb;--ink:#0f172a;--muted:#64748b;--line:#e2e8f0;--bg:#eef2f7;
--radius:18px;--shadow:0 10px 30px rgba(15,23,42,.08),0 2px 6px rgba(15,23,42,.05)}
*{box-sizing:border-box}
body{margin:0;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;color:var(--ink);
background:radial-gradient(900px 420px at 85% -80px,rgba(6,182,212,.20),transparent 60%),
radial-gradient(800px 400px at -10% 0,rgba(37,99,235,.16),transparent 55%),var(--bg);min-height:100vh}
.wrap{max-width:1100px;margin:0 auto;padding:28px 16px 56px}
.ver{font-size:12px;font-weight:700;color:#0f172a;background:#fde68a;border-radius:999px;
padding:3px 10px;vertical-align:middle;margin-left:8px;white-space:nowrap}
.card{background:#fff;border:1px solid rgba(226,232,240,.9);border-radius:var(--radius);
padding:20px 20px 18px;margin-bottom:16px;box-shadow:var(--shadow)}
.card-head{display:flex;align-items:center;gap:10px;margin-bottom:6px}
.card-head .ic{width:34px;height:34px;border-radius:10px;display:flex;align-items:center;
justify-content:center;font-size:17px;background:#eff6ff}
.card-head h2{font-size:16.5px;margin:0;font-weight:700}
.card-head .desc{margin-left:auto;font-size:12.5px;color:var(--muted)}
.desc2{color:var(--muted);font-size:13px;margin-bottom:8px}
label{display:block;font-size:13.5px;font-weight:600;color:#334155;margin:14px 0 7px}
input[type="text"],input[type="password"],select{width:100%;padding:12px 14px;font-size:15px;
border:1.5px solid #cbd5e1;border-radius:12px;outline:none;background:#f8fafc;font-family:inherit}
select:focus{border-color:var(--blue);background:#fff;box-shadow:0 0 0 4px rgba(37,99,235,.14)}
input:focus{border-color:var(--blue);background:#fff;box-shadow:0 0 0 4px rgba(37,99,235,.14)}
button{background:linear-gradient(120deg,var(--blue),#0284c7);color:#fff;border:0;border-radius:11px;
padding:12px 22px;font-size:15px;font-weight:600;cursor:pointer;
box-shadow:0 6px 16px rgba(37,99,235,.25);transition:.15s;font-family:inherit}
button:hover:not(:disabled){transform:translateY(-1px)}
button:disabled{background:#94a3b8;box-shadow:none;cursor:wait}
button.ghost{background:#eef2ff;color:#1d4ed8;border:1px solid #c7d2fe;box-shadow:none}
button.danger{background:#dc2626;color:#fff;border:1px solid #dc2626;
box-shadow:0 6px 16px rgba(220,38,38,.25)}
button.danger:disabled{background:#94a3b8;border-color:#94a3b8;box-shadow:none;cursor:not-allowed}
.cols{display:flex;gap:14px;flex-wrap:wrap}.cols>div{flex:1;min-width:230px}
.inline{display:flex;gap:8px}.inline input{flex:1}.inline button{flex:none}
.mt-ok{padding:12px 14px;border:1px solid #bbf7d0;border-radius:12px;background:#f0fdf4;
color:#166534;font-weight:600;font-size:15px}
.mt-bad{padding:12px 14px;border:1px solid #fecaca;border-radius:12px;background:#fef2f2;
color:#991b1b;font-weight:600;font-size:15px}
.switches{display:flex;gap:12px;flex-wrap:wrap;margin-top:16px;align-items:center}
.switch{display:flex;align-items:center;gap:10px;font-size:14.5px;font-weight:600;color:#334155;
background:#f8fafc;border:1px solid #e2e8f0;border-radius:12px;padding:11px 15px;cursor:pointer}
.sw{width:46px;height:26px;border-radius:999px;background:#cbd5e1;position:relative;flex:none;transition:.15s}
.sw::after{content:"";position:absolute;left:3px;top:3px;width:20px;height:20px;border-radius:50%;
background:#fff;box-shadow:0 1px 4px rgba(0,0,0,.25);transition:.15s}
.sw.on{background:linear-gradient(120deg,#2563eb,#0284c7)}
.sw.on::after{left:23px}
.msg{margin-top:12px;font-size:14px;color:#2563eb;min-height:20px;line-height:1.6}
.dir-row{display:flex;gap:8px;margin-bottom:10px;align-items:center;flex-wrap:wrap}
.dir-row input{flex:1;min-width:160px}.dir-row button{flex:none;padding:11px 16px}
.dir-stat{font-size:14px;color:#475569;white-space:nowrap}
.dir-stat b{font-size:16px;font-weight:800}
.dir-stat .n-total{color:#1d4ed8}.dir-stat .n-pending{color:#ea580c}
body[data-theme="dark"] .dir-stat{color:#94a3b8}
body[data-theme="dark"] .dir-stat .n-total{color:#60a5fa}
body[data-theme="dark"] .dir-stat .n-pending{color:#fb923c}
.stat{display:flex;gap:14px;margin-top:16px;flex-wrap:wrap}
.stat div{flex:1;min-width:130px;background:#f8fafc;border:1px solid #e2e8f0;
border-radius:12px;padding:14px;text-align:center}
.stat b{font-size:24px;display:block}.stat span{font-size:12.5px;color:var(--muted)}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(190px,1fr));gap:14px}
.item{border:1px solid #e2e8f0;border-radius:12px;overflow:hidden;background:#f8fafc}
.poster{height:190px;display:flex;align-items:center;justify-content:center;
background:linear-gradient(160deg,#334155,#64748b);color:#e2e8f0;font-size:15px;
text-align:center;padding:10px;word-break:break-all}
.poster img{width:100%;height:100%;object-fit:cover}
.meta{padding:10px 12px;font-size:13px;color:var(--muted)}
.meta b{display:block;font-size:14px;color:var(--ink);margin-bottom:3px;word-break:break-all}
.tag{display:inline-block;font-size:11.5px;padding:2px 9px;border-radius:999px;margin-top:6px;font-weight:600}
.tag.ok{background:#dcfce7;color:#166534}.tag.warn{background:#fef9c3;color:#854d0e}
.tag.bad{background:#fee2e2;color:#991b1b}
.ops{margin-top:9px;display:flex;gap:6px;flex-wrap:wrap}
.ops button{flex:1;padding:7px 4px;border-radius:8px;font-size:12.5px;white-space:nowrap}
.cands{margin-top:8px;display:flex;flex-direction:column;gap:5px}
.cands button{text-align:left;font-size:12.5px;padding:7px 9px}
#log{background:#0f172a;color:#6ee7b7;border-radius:12px;padding:14px 16px;
font-family:Consolas,monospace;font-size:13px;line-height:1.7;white-space:pre-wrap;
word-break:break-all;max-height:320px;overflow:auto}
.footer{text-align:center;color:#94a3b8;font-size:12.5px;margin-top:6px}
.footer a{color:#2563eb;text-decoration:none}
body[data-theme="dark"] .stat div,body[data-theme="dark"] .switch,
body[data-theme="dark"] .item{background:#0f172a;border-color:#1e293b}
body[data-theme="dark"] .meta b{color:#e2e8f0}
body[data-theme="dark"] button.ghost{background:#1e293b;color:#e2e8f0;border-color:#334155}
body[data-theme="dark"] .mt-ok{background:#052e16;border-color:#166534;color:#86efac}
body[data-theme="dark"] .mt-bad{background:#450a0a;border-color:#991b1b;color:#fca5a5}
body[data-theme="dark"] #log{background:#050a16}
body[data-theme="orange"] .stat div,body[data-theme="orange"] .switch,
body[data-theme="orange"] .item{background:#fffaf3;border-color:#fde2c4}
body[data-theme="orange"] .meta b{color:#3f2a17}
body[data-theme="orange"] #log{background:#2b1a0e;color:#fcd9a8}
__THEME_CSS__
</style></head><body>
__TOPBAR__
__SIDEBAR__
<div class="wrap">
<div class="card">
<div class="card-head"><div class="ic">⚙️</div><h2>刮削设置</h2>
<span class="desc">生成 STRM 时自动刮削，也可以对已有目录手动补刮</span></div>
<div class="cols">
<div><label>TMDB API Key（电影电视剧）</label>
<div class="inline"><input type="password" id="tmdbKey" placeholder="填入 TMDB API Key">
<button onclick="saveSettings()">💾 保存</button></div></div>
<div><label>Metatube 番号刮削（已内置）</label>
<div class="mt-ok" id="mtState">✅ 内置引擎运行中 · Emby 联动：插件服务器填 http://NAS的IP:8080/</div></div>
<div><label>代理地址</label>
<div class="inline"><input type="text" id="proxyIp" placeholder="一般不用填，空着就是直连">
<button class="ghost" onclick="testProxy()">测试连接</button></div></div>
</div>
<div class="msg" id="proxyMsg"></div>
<div class="cols">
<div><label>电影电视剧数据源</label>
<select id="sourceMode">
<option value="tmdb_first">TMDB 优先，豆瓣兜底</option>
<option value="tmdb_only">只用 TMDB</option>
<option value="douban_only">只用豆瓣</option>
<option value="douban_first">豆瓣优先，TMDB 兜底</option>
</select></div>
<div><label>豆瓣 Cookie（可选，填了更稳）</label>
<input type="password" id="doubanCookie" placeholder="不填也能刮，抓多了可能被限"></div>
</div>
<div class="switches">
<div class="switch" onclick="toggleSw('autoScrape')"><div class="sw" id="swAuto"></div>生成 STRM 时自动刮削</div>
<div class="switch" onclick="toggleSw('makeNfo')"><div class="sw" id="swNfo"></div>同时生成 NFO 简介</div>
<div class="switch" onclick="toggleSw('skipExisting')"><div class="sw" id="swSkip"></div>已有封面跳过</div>
<div class="switch" onclick="toggleSw('skipFailed')"><div class="sw" id="swSkipFailed"></div>失败过的下次跳过</div>
<button style="margin-left:auto" onclick="saveSettings()">💾 保存设置</button>
</div>
<div class="msg" id="setMsg"></div>
</div>
<div class="card">
<div class="card-head"><div class="ic">▶️</div><h2>手动刮削</h2>
<span class="desc">填容器内路径，改完自动保存 · 每个网盘单独扫、单独刮</span></div>
<div id="dirList"></div>
<div style="display:flex;gap:10px;margin-top:4px">
<button class="ghost" onclick="addDir('')">＋ 添加目录</button>
<button class="run-btn" style="margin-left:auto" onclick="runAll()">全部刮削</button>
<button class="danger" id="stopBtn" onclick="stopScrape()" disabled>⏹ 停止刮削</button>
</div>
<div class="msg" id="runMsg"></div>
</div>
<div class="card">
<div class="card-head"><div class="ic">📋</div><h2>刮削日志</h2></div>
<div id="log">暂无日志</div>
</div>
<div class="footer">Emby-Assistant · 封面刮削 beta ·
<a href="https://github.com/czw12599/Emby-Assistant" target="_blank" rel="noopener">github.com/czw12599/Emby-Assistant</a></div>
</div>
</main>
</div>
<script>
let S={autoScrape:true,makeNfo:true,skipExisting:true,skipFailed:true};
function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
function renderSw(){swAuto.className='sw'+(S.autoScrape?' on':'');
swNfo.className='sw'+(S.makeNfo?' on':'');swSkip.className='sw'+(S.skipExisting?' on':'');
swSkipFailed.className='sw'+(S.skipFailed?' on':'')}
function toggleSw(k){S[k]=!S[k];renderSw()}
function addDir(v){const d=document.createElement('div');d.className='dir-row';
d.innerHTML='<input type="text" class="dir-input" placeholder="填容器内路径，如 /115网盘">'
+'<span class="dir-stat">影片 <b class="n-total">-</b> · 待刮 <b class="n-pending">-</b></span>'
+'<button class="run-btn btn-scrape">刮削</button>'
+'<button class="ghost run-btn btn-missing">补缺失</button>'
+'<button class="ghost btn-scan">扫描</button>'
+'<button class="ghost btn-del">删除</button>';
const inp=d.querySelector('input');inp.value=v||'';
inp.addEventListener('blur',autoSaveDirs);
inp.addEventListener('keydown',e=>{if(e.key==='Enter'){e.preventDefault();inp.blur()}});
d.querySelector('.btn-del').onclick=()=>{d.remove();autoSaveDirs()};
d.querySelector('.btn-scan').onclick=()=>scanOne(d);
d.querySelector('.btn-scrape').onclick=()=>runOne(d,false);
d.querySelector('.btn-missing').onclick=()=>runOne(d,true);
dirList.appendChild(d)}
function dirs(){return [...document.querySelectorAll('.dir-input')].map(i=>i.value.trim()).filter(Boolean)}
function payload(){return {tmdb_key:tmdbKey.value.trim(),proxy_ip:proxyIp.value.trim(),
auto_scrape:S.autoScrape,make_nfo:S.makeNfo,skip_existing:S.skipExisting,skip_failed:S.skipFailed,
source_mode:sourceMode.value,douban_cookie:doubanCookie.value.trim(),dirs:dirs()}}
async function loadSettings(){const j=await (await fetch('/api/scrape/settings')).json();
const s=j.settings;S={autoScrape:s.auto_scrape,makeNfo:s.make_nfo,skipExisting:s.skip_existing,skipFailed:s.skip_failed!==false};
renderSw();proxyIp.value=s.proxy_ip||'';
tmdbKey.placeholder=s.has_tmdb_key?('已保存 '+s.tmdb_key_masked+'，留空不改'):'填入 TMDB API Key';
sourceMode.value=s.source_mode||'tmdb_first';
doubanCookie.placeholder=s.has_douban_cookie?'已保存，留空不改':'不填也能刮，抓多了可能被限';
if(s.proxy_url)proxyMsg.textContent='当前代理：'+s.proxy_url;
dirList.innerHTML='';(s.dirs&&s.dirs.length?s.dirs:['/strm']).forEach(addDir);scanDirs(true);
if(j.metatube){const port=j.metatube.public_port||8080;
const link='Emby 联动：Metatube 插件服务器填 http://NAS的IP:'+port+'/';
if(!j.metatube.proxy_ok){mtState.className='mt-bad';
mtState.textContent='⚠️ '+j.metatube.proxy_message}
else if(!j.metatube.running){mtState.className='mt-ok';
mtState.textContent='✅ 内置引擎待命（刮番号/Emby 识别时自动拉起）· '+link}
else{mtState.className='mt-ok';
mtState.textContent='✅ 内置引擎运行中 · '+link}}}
let autoSaveTimer=null,autoSaveResolve=null;
function autoSaveDirs(){clearTimeout(autoSaveTimer);
if(autoSaveResolve)autoSaveResolve();
return new Promise(res=>{autoSaveResolve=res;
autoSaveTimer=setTimeout(async()=>{try{
const j=await (await fetch('/api/scrape/settings',{method:'POST',
headers:{'Content-Type':'application/json'},body:JSON.stringify(payload())})).json();
runMsg.textContent='目录已保存';setMsg.textContent=j.message||'设置已保存';
}catch(e){runMsg.textContent='目录保存失败，请点保存设置重试'}
autoSaveResolve=null;res()},150)})}
async function saveSettings(){setMsg.textContent='保存中…';
const j=await (await fetch('/api/scrape/settings',{method:'POST',
headers:{'Content-Type':'application/json'},body:JSON.stringify(payload())})).json();
setMsg.textContent=j.message||'已保存';tmdbKey.value='';doubanCookie.value='';loadSettings()}
async function testProxy(){proxyMsg.textContent='探测中，挨个试常用端口…';
const j=await (await fetch('/api/scrape/proxy-test',{method:'POST',
headers:{'Content-Type':'application/json'},body:JSON.stringify(payload())})).json();
proxyMsg.textContent=j.message}
function renderDirStats(list){if(!list)return;const byDir={};
list.forEach(x=>byDir[x.dir]=x);
document.querySelectorAll('.dir-row').forEach(row=>{
const v=row.querySelector('.dir-input').value.trim();const x=byDir[v];if(!x)return;
row.querySelector('.n-total').textContent=x.missing?'目录不存在':x.total;
row.querySelector('.n-pending').textContent=x.missing?'-':x.pending})}
async function scanDirs(silent){if(!silent){await autoSaveDirs();runMsg.textContent='扫描中…'}
try{const j=await (await fetch('/api/scrape/scan',{method:'POST',
headers:{'Content-Type':'application/json'},
body:JSON.stringify({only_missing:false,dirs:dirs()})})).json();
renderDirStats(j.dir_stats);
if(!silent)runMsg.textContent=j.message||'扫描完成'}catch(e){
if(!silent)runMsg.textContent='扫描失败'}}
async function scanOne(row){await autoSaveDirs();
const v=row.querySelector('.dir-input').value.trim();
if(!v){runMsg.textContent='先填目录路径';return}
runMsg.textContent='扫描 '+v+' 中…';
const j=await (await fetch('/api/scrape/scan',{method:'POST',
headers:{'Content-Type':'application/json'},
body:JSON.stringify({only_missing:false,dirs:[v],save_dirs:false})})).json();
renderDirStats(j.dir_stats);runMsg.textContent=j.message||('扫描完成：'+v)}
let stopping=false;
function setRunning(r){document.querySelectorAll('.run-btn').forEach(b=>b.disabled=r);
stopBtn.disabled=!r||stopping}
async function stopScrape(){stopping=true;stopBtn.disabled=true;
runMsg.textContent='正在停止，当前片刮完即停…';
try{const j=await (await fetch('/api/scrape/stop',{method:'POST'})).json();
runMsg.textContent=j.message||'正在停止，当前片刮完即停…';
if(j&&j.ok===false){stopping=false;setRunning(false)}}catch(e){
runMsg.textContent='停止请求失败，请重试';stopping=false;stopBtn.disabled=false}
poll()}
async function startRun(onlyMissing,dirArr,saveDirs,label){
await autoSaveDirs();stopping=false;setRunning(true);runMsg.textContent=label+'刮削中…';
const j=await (await fetch('/api/scrape/run',{method:'POST',
headers:{'Content-Type':'application/json'},
body:JSON.stringify({only_missing:onlyMissing,dirs:dirArr,save_dirs:saveDirs})})).json();
if(j&&j.ok===false){runMsg.textContent=j.message||'刮削正在进行中';setRunning(false)}
poll()}
function runAll(){startRun(false,dirs(),true,'全部目录')}
function runOne(row,onlyMissing){
const v=row.querySelector('.dir-input').value.trim();
if(!v){runMsg.textContent='先填目录路径';return}
startRun(onlyMissing,[v],false,v+' ')}
async function poll(){const j=await (await fetch('/api/scrape/status')).json();
renderDirStats(j.dir_stats);
log.textContent=(j.log&&j.log.length)?j.log.join('\n'):'暂无日志';
log.scrollTop=log.scrollHeight;
if(j.running){if(j.stop_requested)stopping=true;setRunning(true);setTimeout(poll,1500)}
else{const wasStopping=stopping;stopping=false;setRunning(false);
if(runMsg.textContent.includes('刮削中')||runMsg.textContent.includes('正在停止'))
runMsg.textContent=wasStopping?'已停止刮削':'刮削完成'}}
async function copyText(text){
  try{await navigator.clipboard.writeText(text);return true}catch(e){}
  try{const ta=document.createElement('textarea');ta.value=text;
    ta.style.position='fixed';ta.style.opacity='0';document.body.appendChild(ta);
    ta.select();const ok=document.execCommand('copy');ta.remove();return ok;
  }catch(e){return false}
}
async function checkUpdate(){
  const info=document.getElementById('updateInfo');
  info.textContent='正在检查 …';
  try{
    const j=await (await fetch('/api/update-check')).json();
    if(!j.ok){info.textContent='检查失败：'+(j.message||'');return}
    if(!j.has_update){info.textContent='已是最新版 v'+j.current;return}
    const copied=await copyText(j.update_command);
    info.textContent='发现新版 v'+j.latest+'（当前 v'+j.current+'）'+
      (copied?'，拉取命令已复制':'，命令：'+j.update_command);
  }catch(e){info.textContent='检查失败：'+e}
}
document.getElementById('btnUpdate').onclick=checkUpdate;
loadSettings();poll();
</script>
__THEME_JS__
</body></html>
"""
