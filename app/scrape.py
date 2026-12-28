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
- 封面存 STRM 同目录 poster.jpg，可选生成 movie.nfo / tvshow.nfo。
"""

import json
import os
import re
import socket
import subprocess
import threading
import time
import urllib.parse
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


_state = {"running": False, "log": [], "results": [],
          "stats": {"total": 0, "has_poster": 0, "pending": 0, "failed": 0}}
_lock = threading.Lock()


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
                "请确认 NaiLink 已开启局域网代理")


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
                        headers={"User-Agent": "magnet-115-strm/1.4"})


_NUMBER_PATTERNS = [
    (re.compile(r"FC2[-_ ]?PPV[-_ ]?(\d{6,8})", re.I),
     lambda m: f"FC2-PPV-{m.group(1)}"),
    (re.compile(r"\b(HEYZO|CARIB|1PONDO|10MUSUME|PACO|MURA|KIN8)"
                r"[-_ ]?(\d{3,8}(?:[-_]\d{2,4})?)", re.I),
     lambda m: f"{m.group(1).upper()}-{m.group(2).replace('_', '-')}"),
    (re.compile(r"\b([A-Z]{2,6})[-_ ](\d{2,5})\b", re.I),
     lambda m: f"{m.group(1).upper()}-{m.group(2)}"),
    (re.compile(r"\b([A-Z]{3,6})(\d{3,4})\b", re.I),
     lambda m: f"{m.group(1).upper()}-{m.group(2)}"),
    (re.compile(r"\b(\d{6})[-_](\d{3})\b"),
     lambda m: f"{m.group(1)}-{m.group(2)}"),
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
        if num.split("-")[0] in _NOT_NUMBER_PREFIX:
            continue
        if re.fullmatch(r"[A-Z]{2,6}-(19|20)\d{2}", num):
            continue
        return num
    return None


_QUALITY_TAGS = re.compile(
    r"\b(2160p|1080p|720p|480p|4k|8k|hdr10?\+?|dolby|dovi|web-?dl|webrip|"
    r"bluray|blu-ray|bdrip|dvdrip|hdtv|remux|x26[45]|h\.?26[45]|hevc|avc|"
    r"aac|dts|atmos|truehd|10bit|60fps|中字|国语|粤语|双语|简繁|字幕|"
    r"完结|全集|高清|超清|蓝光|杜比|全景声)\b", re.I)


def parse_title(name: str):
    stem = Path(name).stem
    is_tv = bool(re.search(r"S\d{1,2}E\d{1,3}|第\s*\d+\s*[集季]",
                           stem, re.I))
    year = None
    m = re.search(r"(19|20)\d{2}", stem)
    if m:
        year = int(m.group(0))
        stem = stem[:m.start()] + " " + stem[m.end():]
    stem = re.sub(r"S\d{1,2}E\d{1,3}.*$", " ", stem, flags=re.I)
    stem = _QUALITY_TAGS.sub(" ", stem)
    stem = re.sub(r"[\[\]【】()（）._\-]+", " ", stem)
    stem = re.sub(r"\s+", " ", stem).strip()
    stem = re.sub(r"\s*(第\s*\d+\s*[集季]|EP?\s*\d+)$", "", stem, flags=re.I)
    return stem, year, is_tv


def _safe_exists(p: Path) -> bool:
    try:
        return p.exists()
    except OSError:
        return False


def _poster_of(media: Path):
    # 封面统一存同目录 poster.jpg（Emby 可识别），不拼超长文件名
    for n in POSTER_NAMES:
        p = media.parent / n
        if _safe_exists(p):
            return p
    for suf in ("-poster.jpg", ".jpg", "-thumb.jpg"):
        name = media.stem + suf
        if len(name.encode("utf-8", "ignore")) > 240:
            continue
        p = media.parent / name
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
        for p in found:
            try:
                if p.is_file() and p.suffix.lower() in MEDIA_EXTS:
                    items.append({"path": str(p), "name": p.name,
                                  "has_poster": _poster_of(p) is not None})
            except OSError as exc:
                _log(f"跳过无法访问的文件 {p.name}：{exc}")
                continue
    return items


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
            params = {**auth_params, "query": title, "language": "zh-CN",
                      "include_adult": "false"}
            if year:
                params["first_air_date_year" if kind == "tv" else "year"] = year
            r = c.get(f"{TMDB_API}/search/{kind}", params=params,
                      headers=auth_headers)
            if r.status_code == 401:
                raise RuntimeError("TMDB API Key 无效（401），请检查后重新保存")
            r.raise_for_status()
            for it in r.json().get("results", [])[:5]:
                date = it.get("release_date") or it.get("first_air_date") or ""
                out.append({
                    "source": "TMDB", "media_type": kind,
                    "id": str(it.get("id")),
                    "title": it.get("title") or it.get("name") or title,
                    "year": int(date[:4]) if date[:4].isdigit() else None,
                    "score": round(float(it.get("vote_average") or 0), 1),
                    "overview": it.get("overview") or "",
                    "poster_url": (TMDB_IMG + it["poster_path"])
                    if it.get("poster_path") else "",
                })
            if out:
                break
    out.sort(key=lambda x: (x["year"] != year if year else False,
                            -x["score"]))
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
        "year": int(date[:4]) if date[:4].isdigit() else None,
        "score": round(float(it.get("vote_average") or 0), 1),
        "overview": it.get("overview") or "",
        "genres": [g.get("name", "") for g in it.get("genres", [])],
        "actors": actors,
        "poster_url": (TMDB_IMG + it["poster_path"])
        if it.get("poster_path") else "",
    }


def _mt_search(number):
    ok, msg = ensure_metatube()
    if not ok:
        raise RuntimeError(msg)
    with httpx.Client(timeout=60) as c:
        r = c.get(_mt_base() + "/v1/movies/search",
                  params={"q": number, "fallback": "true"})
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
        "year": int(date[:4]) if date[:4].isdigit() else None,
        "score": it.get("score") or "", "overview": it.get("summary") or "",
        "genres": it.get("genres") or [], "actors": it.get("actors") or [],
        "poster_url": it.get("big_cover_url") or it.get("cover_url")
        or it.get("thumb_url") or "",
    }


def _download_poster(url, dest_dir, info=None) -> bool:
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
                with _http_client(timeout=30) as c:
                    r = c.get(u)
            if r.status_code == 200 and len(r.content) > 1024:
                (dest_dir / "poster.jpg").write_bytes(r.content)
                return True
        except Exception:
            continue
    return False


def _write_nfo(media, info) -> None:
    is_tv = info.get("media_type") == "tv"
    root = "tvshow" if is_tv else "movie"
    parts = [f"<{root}>",
             f"  <title>{xml_escape(str(info.get('title') or ''))}</title>"]
    if info.get("number"):
        parts.append("  <uniqueid type=\"metatube\">"
                     f"{xml_escape(str(info['number']))}</uniqueid>")
    if info.get("year"):
        parts.append(f"  <year>{info['year']}</year>")
    if info.get("score"):
        parts.append(f"  <rating>{info['score']}</rating>")
    if info.get("overview"):
        parts.append(f"  <plot>{xml_escape(str(info['overview']))}</plot>")
    for g in info.get("genres") or []:
        parts.append(f"  <genre>{xml_escape(str(g))}</genre>")
    for a in info.get("actors") or []:
        parts.append(f"  <actor><name>{xml_escape(str(a))}</name></actor>")
    parts.append(f"</{root}>")
    name = "tvshow.nfo" if is_tv else "movie.nfo"
    (media.parent / name).write_text("\n".join(parts), encoding="utf-8")


def _apply_result(media, info):
    got = _download_poster(info.get("poster_url", ""), media.parent, info)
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
            + urllib.parse.quote(str(media)) if got else ""}


def _fail(media, title, source, message, number=""):
    return {"path": str(media), "name": media.name, "status": "failed",
            "title": title, "source": source, "score": "",
            "number": number, "message": message}


def scrape_one(path, query="", pick=None):
    media = Path(path)
    if not _safe_exists(media):
        return _fail(media, media.stem, "", "文件不存在")
    try:
        if pick:
            if pick.get("source") == "Metatube":
                info = _mt_detail(pick["provider"], pick["id"])
            else:
                info = _tmdb_detail(pick.get("media_type", "movie"),
                                    pick["id"])
            return _apply_result(media, info)
        number = extract_number(query or media.name)
        if number:
            cands = _mt_search(number)
            if not cands:
                return _fail(media, number, "Metatube",
                             f"Metatube 没查到番号 {number}", number)
            top = cands[0]
            info = _mt_detail(top["provider"], top["id"]) \
                if top.get("provider") and top.get("id") else top
            return _apply_result(media, info)
        title, year, is_tv = parse_title(query or media.name)
        if query:
            title = re.sub(r"(19|20)\d{2}", "", query).strip() or query
        if not title:
            return _fail(media, media.stem, "", "识别不出片名，请手动搜索")
        cands = _tmdb_search(title, year, is_tv)
        if not cands:
            return _fail(media, title, "TMDB", f"TMDB 没查到《{title}》")
        top = cands[0]
        if len(cands) > 1 and not (year and top.get("year") == year) \
                and not query:
            return {"path": path, "name": media.name, "status": "multi",
                    "title": title, "source": "TMDB", "score": "",
                    "message": "多个结果待确认", "candidates": cands}
        info = _tmdb_detail(top["media_type"], top["id"])
        return _apply_result(media, info)
    except httpx.HTTPError as exc:
        return _fail(media, media.stem, "",
                     f"网络请求失败（检查代理设置）：{exc}")
    except Exception as exc:
        return _fail(media, media.stem, "", str(exc))


def run_scrape(only_missing=False, dirs=None) -> None:
    with _lock:
        if _state["running"]:
            return
        _state["running"] = True
        _state["results"] = []
    try:
        use_dirs = dirs or list(_cfg.get("dirs") or _DEFAULT_DIRS)
        items = scan_dirs(use_dirs)
        _log(f"扫描 {use_dirs}，共 {len(items)} 部")
        ok = fail = skip = 0
        for it in items:
            if it["has_poster"] and (_cfg.get("skip_existing")
                                     or only_missing):
                skip += 1
                continue
            res = scrape_one(it["path"])
            with _lock:
                _state["results"].append(res)
            if res["status"] == "ok":
                ok += 1
                _log(f"{it['name']} → {res['source']} 匹配成功，"
                     "poster.jpg 已保存")
            elif res["status"] == "multi":
                _log(f"{it['name']} → 多个结果待确认")
            else:
                fail += 1
                _log(f"{it['name']} → {res.get('message', '识别失败')}")
        with _lock:
            _state["stats"] = _stats_of(scan_dirs(use_dirs),
                                        _state["results"])
        _log(f"完成：成功 {ok}，失败 {fail}，跳过 {skip}")
    finally:
        with _lock:
            _state["running"] = False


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
    dirs: list = []


class RunIn(BaseModel):
    only_missing: bool = False
    dirs: list = []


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
            "dirs": list(_cfg.get("dirs") or _DEFAULT_DIRS)}


@router.get("/api/scrape/settings")
def get_settings():
    running = _mt_alive()
    return {"ok": True, "settings": _public_settings(),
            "metatube": {"running": running,
                         "message": "内置引擎运行中" if running else ""}}


@router.post("/api/scrape/settings")
def save_settings(body: SettingsIn):
    key = body.tmdb_key.strip()
    if key and not key.startswith("•"):
        _cfg["tmdb_key"] = key
    _cfg["proxy_ip"] = body.proxy_ip.strip()
    _cfg["auto_scrape"] = body.auto_scrape
    _cfg["make_nfo"] = body.make_nfo
    _cfg["skip_existing"] = body.skip_existing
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
    dirs = _persist_dirs(body.dirs) \
        or list(_cfg.get("dirs") or _DEFAULT_DIRS)
    items = scan_dirs(dirs)
    stats = _stats_of(items, _state["results"])
    with _lock:
        _state["stats"] = stats
    missing = [d for d in dirs if not Path(d).is_dir()]
    return {"ok": True, "stats": stats, "missing_dirs": missing,
            "message": (f"目录不存在或未挂载：{missing}" if missing else "")}


@router.post("/api/scrape/run")
def run(body: RunIn):
    if _state["running"]:
        return {"ok": False, "message": "刮削正在进行中"}
    dirs = _persist_dirs(body.dirs) or None
    threading.Thread(target=run_scrape,
                     kwargs={"only_missing": body.only_missing,
                             "dirs": dirs}, daemon=True).start()
    return {"ok": True, "message": "已开始刮削"}


@router.get("/api/scrape/status")
def status():
    with _lock:
        return {"ok": True, "running": _state["running"],
                "log": list(_state["log"]),
                "results": list(_state["results"]),
                "stats": dict(_state["stats"])}


@router.post("/api/scrape/item")
def item(body: ItemIn):
    res = scrape_one(body.path, query=body.query, pick=body.pick)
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
<title>magnet-115-strm · 封面刮削</title>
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
input[type="text"],input[type="password"]{width:100%;padding:12px 14px;font-size:15px;
border:1.5px solid #cbd5e1;border-radius:12px;outline:none;background:#f8fafc}
input:focus{border-color:var(--blue);background:#fff;box-shadow:0 0 0 4px rgba(37,99,235,.14)}
button{background:linear-gradient(120deg,var(--blue),#0284c7);color:#fff;border:0;border-radius:11px;
padding:12px 22px;font-size:15px;font-weight:600;cursor:pointer;
box-shadow:0 6px 16px rgba(37,99,235,.25);transition:.15s;font-family:inherit}
button:hover:not(:disabled){transform:translateY(-1px)}
button:disabled{background:#94a3b8;box-shadow:none;cursor:wait}
button.ghost{background:#eef2ff;color:#1d4ed8;border:1px solid #c7d2fe;box-shadow:none}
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
.dir-row{display:flex;gap:8px;margin-bottom:8px}.dir-row input{flex:1}.dir-row button{flex:none}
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
<div class="mt-ok" id="mtState">✅ 内置引擎运行中</div></div>
<div><label>代理地址（填旁路由 IP，自动探测端口）</label>
<div class="inline"><input type="text" id="proxyIp" placeholder="例如 192.168.110.3">
<button class="ghost" onclick="testProxy()">测试连接</button></div></div>
</div>
<div class="msg" id="proxyMsg"></div>
<div class="switches">
<div class="switch" onclick="toggleSw('autoScrape')"><div class="sw" id="swAuto"></div>生成 STRM 时自动刮削</div>
<div class="switch" onclick="toggleSw('makeNfo')"><div class="sw" id="swNfo"></div>同时生成 NFO 简介</div>
<div class="switch" onclick="toggleSw('skipExisting')"><div class="sw" id="swSkip"></div>已有封面跳过</div>
<button style="margin-left:auto" onclick="saveSettings()">💾 保存设置</button>
</div>
<div class="msg" id="setMsg"></div>
</div>
<div class="card">
<div class="card-head"><div class="ic">▶️</div><h2>手动刮削</h2>
<span class="desc">程序自动分类：番号走 Metatube，片名走 TMDB</span></div>
<label>STRM 目录（可添加多个，填容器内路径，改完自动保存）</label>
<div id="dirList"></div>
<button class="ghost" onclick="addDir('')">＋ 添加目录</button>
<div class="switches">
<button id="btnRun" onclick="runScrape(false)">开始刮削</button>
<button class="ghost" id="btnMissing" onclick="runScrape(true)">只补缺失封面</button>
<button class="ghost" onclick="scanDirs()">扫描统计</button>
</div>
<div class="stat">
<div><b id="stTotal">-</b><span>目录内影片</span></div>
<div><b id="stHas">-</b><span>已有封面</span></div>
<div><b id="stPending">-</b><span>待刮削</span></div>
<div><b id="stFailed">-</b><span>识别失败</span></div>
</div>
<div class="msg" id="runMsg"></div>
</div>
<div class="card">
<div class="card-head"><div class="ic">🖼️</div><h2>刮削结果预览</h2>
<span class="desc">刮完先在这里看，错的点改名重刮</span></div>
<div class="grid" id="grid"><div class="desc2">暂无结果，先点开始刮削。</div></div>
</div>
<div class="card">
<div class="card-head"><div class="ic">📋</div><h2>刮削日志</h2></div>
<div id="log">暂无日志</div>
</div>
<div class="footer">magnet-115-strm · 封面刮削 beta ·
<a href="https://github.com/czw12599/magnet-115-strm" target="_blank" rel="noopener">github.com/czw12599/magnet-115-strm</a></div>
</div>
</main>
</div>
<script>
let S={autoScrape:true,makeNfo:true,skipExisting:true};
function esc(s){return String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
function renderSw(){swAuto.className='sw'+(S.autoScrape?' on':'');
swNfo.className='sw'+(S.makeNfo?' on':'');swSkip.className='sw'+(S.skipExisting?' on':'')}
function toggleSw(k){S[k]=!S[k];renderSw()}
function addDir(v){const d=document.createElement('div');d.className='dir-row';
d.innerHTML='<input type="text" class="dir-input" placeholder="例如 /115网盘"><button class="ghost">删除</button>';
const inp=d.querySelector('input');inp.value=v||'';
inp.addEventListener('blur',autoSaveDirs);
inp.addEventListener('keydown',e=>{if(e.key==='Enter'){e.preventDefault();inp.blur()}});
d.querySelector('button').onclick=()=>{d.remove();autoSaveDirs()};
dirList.appendChild(d)}
function dirs(){return [...document.querySelectorAll('.dir-input')].map(i=>i.value.trim()).filter(Boolean)}
function payload(){return {tmdb_key:tmdbKey.value.trim(),proxy_ip:proxyIp.value.trim(),
auto_scrape:S.autoScrape,make_nfo:S.makeNfo,skip_existing:S.skipExisting,dirs:dirs()}}
async function loadSettings(){const j=await (await fetch('/api/scrape/settings')).json();
const s=j.settings;S={autoScrape:s.auto_scrape,makeNfo:s.make_nfo,skipExisting:s.skip_existing};
renderSw();proxyIp.value=s.proxy_ip||'';
tmdbKey.placeholder=s.has_tmdb_key?('已保存 '+s.tmdb_key_masked+'，留空不改'):'填入 TMDB API Key';
if(s.proxy_url)proxyMsg.textContent='当前代理：'+s.proxy_url;
dirList.innerHTML='';(s.dirs&&s.dirs.length?s.dirs:['/strm']).forEach(addDir);
if(j.metatube&&!j.metatube.running){mtState.className='mt-bad';
mtState.textContent='⚠️ 内置引擎未运行（刮番号时自动拉起）'}}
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
setMsg.textContent=j.message||'已保存';tmdbKey.value='';loadSettings()}
async function testProxy(){proxyMsg.textContent='探测中，挨个试常用端口…';
const j=await (await fetch('/api/scrape/proxy-test',{method:'POST',
headers:{'Content-Type':'application/json'},body:JSON.stringify(payload())})).json();
proxyMsg.textContent=j.message}
async function scanDirs(){await autoSaveDirs();runMsg.textContent='扫描中…';
const j=await (await fetch('/api/scrape/scan',{method:'POST',
headers:{'Content-Type':'application/json'},
body:JSON.stringify({only_missing:false,dirs:dirs()})})).json();
renderStats(j.stats);runMsg.textContent=j.message||'扫描完成'}
function renderStats(st){if(!st)return;stTotal.textContent=st.total;stHas.textContent=st.has_poster;
stPending.textContent=st.pending;stFailed.textContent=st.failed}
async function runScrape(onlyMissing){await autoSaveDirs();btnRun.disabled=true;btnMissing.disabled=true;
runMsg.textContent='刮削中…';
await fetch('/api/scrape/run',{method:'POST',headers:{'Content-Type':'application/json'},
body:JSON.stringify({only_missing:onlyMissing,dirs:dirs()})});poll()}
function tagOf(r){if(r.status==='ok')return '<span class="tag ok">刮削成功</span>';
if(r.status==='multi')return '<span class="tag warn">多结果待确认</span>';
return '<span class="tag bad">识别失败</span>'}
function renderResults(list){if(!list||!list.length)return;
grid.innerHTML=list.map((r,i)=>{
const poster=r.poster?'<img src="'+esc(r.poster)+'&t='+Date.now()+'">':esc(r.title||r.name);
const sub=[r.source,r.year,r.score?('评分 '+r.score):''].filter(Boolean).join(' · ');
let cands='';
if(r.candidates&&r.candidates.length){cands='<div class="cands">'+r.candidates.map((c,ci)=>
'<button class="ghost" onclick="pickCand('+i+','+ci+')">'+esc(c.title)+
(c.year?' ('+c.year+')':'')+' · 评分 '+esc(c.score)+'</button>').join('')+'</div>'}
return '<div class="item"><div class="poster">'+poster+'</div><div class="meta"><b>'+
esc(r.title||r.name)+'</b>'+esc(sub||r.name)+'<br>'+tagOf(r)+
(r.message&&r.status!=='ok'?'<br>'+esc(r.message):'')+cands+
'<div class="ops"><button class="ghost" onclick="rescrape('+i+')">改名重刮</button>'+
'<button class="ghost" onclick="manualSearch('+i+')">手动搜索</button>'+
'<button class="ghost" onclick="skipItem('+i+')">跳过</button></div></div></div>'}).join('')}
let lastResults=[];
async function poll(){const j=await (await fetch('/api/scrape/status')).json();
lastResults=j.results||[];renderStats(j.stats);renderResults(lastResults);
log.textContent=(j.log&&j.log.length)?j.log.join('\n'):'暂无日志';
log.scrollTop=log.scrollHeight;
if(j.running){setTimeout(poll,1500)}else{btnRun.disabled=false;btnMissing.disabled=false;
if(lastResults.length)runMsg.textContent='刮削完成'}}
async function itemAction(body){const j=await (await fetch('/api/scrape/item',{method:'POST',
headers:{'Content-Type':'application/json'},body:JSON.stringify(body)})).json();
runMsg.textContent=(j.result&&j.result.message)||'';poll();return j}
function rescrape(i){const r=lastResults[i];const q=prompt('输入正确片名或番号',r.number||r.title||'');
if(q)itemAction({path:r.path,query:q})}
function manualSearch(i){const r=lastResults[i];const q=prompt('手动搜索：输入片名或番号','');
if(q)itemAction({path:r.path,query:q})}
function pickCand(i,ci){const r=lastResults[i];
itemAction({path:r.path,pick:r.candidates[ci]})}
async function skipItem(i){await fetch('/api/scrape/skip',{method:'POST',
headers:{'Content-Type':'application/json'},
body:JSON.stringify({path:lastResults[i].path})});poll()}
loadSettings();poll();
</script>
__THEME_JS__
</body></html>
"""
