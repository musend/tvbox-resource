# -*- coding: utf-8 -*-
"""
星空传媒(星空无限传媒) TVBox Python 视频源
数据来源(实测 2026-12-20, 非官网, 无需登录/VIP):
- 主线: 91麻豆采集站 91md.me 苹果CMS分类 type_id=6「星空传媒」约1261条, 标题多为星空无限传媒; 关键词「星空无限传媒」约1178条。
- 备用: 155资源 155api.com / 星夜 xyezy.com 按关键词检索。
- 官网: 公开搜索未核实到可达的星空无限传媒官网, 搜索结果多为SEO仿站/同名正规传媒, 未采用。采集API与m3u8均游客直连验证200, 全片可播。
- 支持: 首页/分类/翻页/搜索/详情/播放(m3u8直链, master解析多清晰度), 多线路自动切换。
- 只用标准库(requests可用时优先), 不下载视频, 无账号/密钥, extend可传自定义采集API基址逗号分隔。
优化(2026-12-20): 搜索多线并发合并; 首页主线对冲竞速(主线1s未回才并发备用线, 首个成功胜出,
记住上次成功/失败线路); 详情多清晰度并发解析master且流式截断读取; 首页/分类/搜索5分钟、
详情/清晰度2分钟进程内缓存(播放址不长缓存防过期); 连接池复用; 单次超时由15s降为连接2s+读4s
(m3u8读3s), 慢站靠竞速与缓存兜底, 死线路不再等满15s。
"""
import copy
import html as _html
import json
import queue
import re
import sys
import threading
import time
import urllib.parse
import urllib.request

try:
    from base.spider import Spider as _BaseSpider
except Exception:  # 本地测试 / 无 TVBox 运行时
    class _BaseSpider(object):
        pass

try:
    import requests  # type: ignore
    _SESSION = requests.Session()  # 连接池复用, 省重复 TLS 握手
    _adapter = requests.adapters.HTTPAdapter(pool_connections=8, pool_maxsize=16,
                                             max_retries=0)
    _SESSION.mount("https://", _adapter)
    _SESSION.mount("http://", _adapter)
except Exception:
    requests = None
    _SESSION = None

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")

BRAND = "星空传媒"
# 线路: (标识, 显示名, API基址, 模式) 模式 = ("t", 分类id) 或 ("wd", 品牌关键词)
LINES = [
    ('91md', '星空传媒·91麻豆', 'https://91md.me/api.php/provide/vod/', ('t', 6)),
    ('91mdwd', '星空无限传媒·91麻豆', 'https://91md.me/api.php/provide/vod/', ('wd', '星空无限传媒')),
    ('155api', '星空传媒·155备用', 'https://155api.com/api.php/provide/vod/', ('wd', '星空传媒')),
    ('xyezy', '星空传媒·星夜备用', 'https://xyezy.com/api.php/provide/vod/', ('wd', '星空传媒')),
]
# TVBox 分类 tid -> 线路下标 (全部线路都暴露为分类, 主线在前)
CATEGORIES = [(str(i), line[1]) for i, line in enumerate(LINES)]

# 超时: (连接, 读)。原15s死线路等满; 4s读对正常采集站足够(实测单线约0.5-1s),
# 再短易误判慢站, 靠竞速/缓存而非极短超时提速。
API_TIMEOUT = (2.0, 4.0)
M3U8_TIMEOUT = (2.0, 3.0)
HEDGE_DELAY = 1.0       # 首页主线超过此秒未返回, 才并发启动备用线竞速
SEARCH_DEADLINE = 5.5   # 搜索合并最长等待, 超时线路按失败处理
LIST_TTL = 300          # 首页/分类/搜索缓存 5 分钟
DETAIL_TTL = 120        # 详情含播放址, 只缓存 2 分钟防过期
DOWN_TTL = 45           # 线路失败后降级时长(秒), 期间优先用上次成功线路

# 进程内缓存: TVBox 可能重建 Spider 实例, 故放模块级共享
_CACHE = {}
_CACHE_LOCK = threading.Lock()
_LAST_OK = {}    # BRAND -> 上次成功线路基址
_DOWN_UNTIL = {}  # 基址 -> 降级到期时间戳


def _cache_get(key):
    now = time.time()
    with _CACHE_LOCK:
        item = _CACHE.get(key)
        if item and item[0] > now:
            return copy.deepcopy(item[1])
        if item:
            _CACHE.pop(key, None)
    return None


def _cache_put(key, value, ttl):
    with _CACHE_LOCK:
        if len(_CACHE) >= 256:  # 防无限增长: 清过期, 仍满则清最早一半
            now = time.time()
            for k in [k for k, v in _CACHE.items() if v[0] <= now]:
                _CACHE.pop(k, None)
            if len(_CACHE) >= 256:
                for k in list(_CACHE)[:128]:
                    _CACHE.pop(k, None)
        _CACHE[key] = (time.time() + ttl, copy.deepcopy(value))


def _note_ok(base):
    _LAST_OK[BRAND] = base
    _DOWN_UNTIL.pop(base, None)


def _note_fail(base):
    _DOWN_UNTIL[base] = time.time() + DOWN_TTL


def _clean(text):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(text))
    return re.sub(r"\s+", " ", _html.unescape(text)).strip()


class Spider(_BaseSpider):
    def __init__(self):
        self.lines = list(LINES)
        self.host = None  # 最近一次成功的 API 基址

    def _sig(self):
        return (BRAND, tuple(ln[2] for ln in self.lines))

    # ---------- TVBox 接口 ----------
    def getName(self):
        return BRAND

    def init(self, extend=""):
        if extend:
            try:
                ext = json.loads(extend) if extend.strip().startswith("{") else None
            except Exception:
                ext = None
            raw = (ext or {}).get("apis") if isinstance(ext, dict) else extend
            if raw:
                apis = [a.strip() for a in str(raw).split(",") if a.strip()]
                if apis:  # 自定义基址替换主线, 备用线保留
                    _, name, _, mode = self.lines[0]
                    self.lines = [("custom%d" % i, name, a, mode)
                                  for i, a in enumerate(apis)] + self.lines[1:]
        return None

    def homeContent(self, filter=False):
        result = {"class": [{"type_id": tid, "type_name": name}
                            for tid, name in CATEGORIES]}
        videos = self._line_page(0, 1)[0]
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        return {"list": self._line_page(0, 1)[0]}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        try:
            idx = int(tid)
        except Exception:
            idx = 0
        if idx < 0 or idx >= len(self.lines):
            idx = 0
        videos, pagecount, total = self._line_page(idx, pg)
        return {"page": pg, "pagecount": pagecount,
                "limit": len(videos) or 30, "total": total, "list": videos}

    def searchContent(self, key, quick=False, pg="1"):
        pg = max(1, int(pg or 1))
        key = str(key).strip()
        cache_key = ("search", self._sig(), key, pg)
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        # 多线并发请求, 结果仍按原线路顺序合并去重(顺序不变)
        results = self._concurrent(
            [lambda ln=ln: self._api(ln[2], {"ac": "videolist", "wd": key,
                                              "pg": pg})
             for ln in self.lines], SEARCH_DEADLINE)
        brand_all, raw_all, pagecount, total = [], [], pg, 0
        responded = False
        for i, line in enumerate(self.lines):
            data = results.get(i)
            if not data:
                continue
            responded = True
            for x in data.get("list", []):
                if self._is_junk(x):
                    continue
                v = self._vod(line, x)
                is_brand = v.pop("_brand", False) or BRAND[:2] in v["vod_name"]
                (brand_all if is_brand else raw_all).append(v)
            pagecount = max(pagecount, int(data.get("pagecount") or pg))
            total += int(data.get("total") or 0)
        merged, seen = [], set()
        for v in brand_all + raw_all:  # 品牌相关在前, 其余结果垫后
            if v["vod_name"] not in seen:
                seen.add(v["vod_name"])
                merged.append(v)
        result = {"page": pg, "pagecount": pagecount,
                  "limit": len(merged) or 30, "total": total, "list": merged}
        if responded:  # 全线无响应不缓存, 避免把故障结果缓存5分钟
            _cache_put(cache_key, result, LIST_TTL)
        return result

    def detailContent(self, ids):
        raw = str(ids[0]).strip() if ids else ""
        cache_key = ("detail", self._sig(), raw)
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        # vod_id 形如 "<线路标识>:<数字id>"; 无前缀时多线竞速尝试
        candidates = []
        if ":" in raw:
            tag, vid = raw.split(":", 1)
            candidates = [(ln, vid) for ln in self.lines if ln[0] == tag]
        if not candidates:
            vid = raw.split(":")[-1]
            # 无前缀id在各线含义不同, 保持原线路顺序优先(对冲竞速兜底慢/死线),
            # 不用上次成功线路改序, 避免串到别线的同号视频
            candidates = [(ln, vid) for ln in self.lines]
        candidates = [(ln, vid) for ln, vid in candidates if vid.isdigit()]
        if not candidates:
            return {"list": []}

        def job(line, vid):
            data = self._api(line[2], {"ac": "detail", "ids": vid})
            items = (data or {}).get("list") or []
            if items:
                vod = self._detail(line, items[0])
                if vod and vod.get("vod_play_url"):
                    return (line, vod)
            return None

        # 带线路前缀时只有一条候选(该id只属于该线); 无前缀时对冲竞速
        won = self._race([lambda ln=ln, v=vid: job(ln, v)
                          for ln, vid in candidates],
                         hedge=1.2 if len(candidates) > 1 else 0.0)
        if won:
            line, vod = won[1]
            self.host = line[2]
            result = {"list": [vod]}
            _cache_put(cache_key, result, DETAIL_TTL)
            return result
        return {"list": []}

    def playerContent(self, flag, id, vipFlags=None):
        url = str(id).strip()
        headers = {"User-Agent": UA,
                   "Referer": self._origin(self.host or self.lines[0][2]) + "/"}
        if ".m3u8" in url or url.startswith("http"):
            return {"parse": 0, "playUrl": "", "url": url, "header": headers}
        return {"parse": 1, "playUrl": "", "url": url, "header": headers}

    def localProxy(self, param):
        return None

    def isVideoFormat(self, url):
        return ".m3u8" in str(url)

    def manualVideoCheck(self):
        return False

    def destroy(self):
        return None

    # ---------- 并发工具 ----------
    def _preferred_order(self, indices):
        """上次成功线路最前, 降级中线路最后, 其余保持原顺序。"""
        now = time.time()
        last_ok = _LAST_OK.get(BRAND)

        def rank(i):
            base = self.lines[i][2]
            if base == last_ok:
                return 0
            return 2 if _DOWN_UNTIL.get(base, 0) > now else 1
        return sorted(indices, key=lambda i: (rank(i), i))

    @staticmethod
    def _concurrent(jobs, deadline):
        """全部并发执行, 返回 {下标: 结果}; 超过 deadline 未回的按失败丢弃。"""
        results, q = {}, queue.Queue()

        def run(i, fn):
            try:
                q.put((i, fn()))
            except Exception:
                q.put((i, None))
        for i, fn in enumerate(jobs):
            threading.Thread(target=run, args=(i, fn), daemon=True).start()
        end = time.time() + deadline
        while len(results) < len(jobs):
            left = end - time.time()
            if left <= 0:
                break
            try:
                i, r = q.get(timeout=left)
                results[i] = r
            except queue.Empty:
                break
        return results

    @staticmethod
    def _race(jobs, hedge=0.0, deadline=6.5):
        """竞速: 先启动第一个, hedge 秒未成功(或已失败)再并发其余,
        首个真值结果胜出; 全失败返回 None。返回 (下标, 结果)。"""
        if not jobs:
            return None
        q = queue.Queue()
        started = [False] * len(jobs)

        def start(i):
            started[i] = True

            def run():
                try:
                    q.put((i, jobs[i]()))
                except Exception:
                    q.put((i, None))
            threading.Thread(target=run, daemon=True).start()

        start(0)
        end = time.time() + deadline
        hedge_at = time.time() + hedge
        finished = 0
        while finished < len(jobs):
            now = time.time()
            if now >= end:
                break
            wait = min(end - now, 0.05)
            if not all(started):
                wait = min(wait, max(0.0, hedge_at - now))
            try:
                i, r = q.get(timeout=wait)
                finished += 1
                if r:
                    return (i, r)
                if not all(started):  # 已启动的失败了, 立即启动其余
                    for j in range(len(jobs)):
                        if not started[j]:
                            start(j)
            except queue.Empty:
                if not all(started) and time.time() >= hedge_at:
                    for j in range(len(jobs)):
                        if not started[j]:
                            start(j)
        return None

    # ---------- 采集站 API ----------
    def _line_page(self, idx, pg):
        cache_key = ("page", self._sig(), idx, pg)
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached

        def fetch(i):
            line = self.lines[i]
            mode, value = line[3]
            params = {"ac": "videolist", "pg": pg}
            params["t" if mode == "t" else "wd"] = value
            data = self._api(line[2], params)
            if not (data and data.get("list")):
                return None
            videos = []
            for x in data["list"]:
                if self._is_junk(x):
                    continue
                v = self._vod(line, x)
                v.pop("_brand", None)
                videos.append(v)
            if not videos:
                return None
            return (line, videos, int(data.get("pagecount") or pg),
                    int(data.get("total") or len(videos)))

        if idx == 0:
            # 首页: 主线优先(内容不变), 1s未回或主线降级中则备用线并发竞速,
            # 备用线内部按上次成功优先。主线慢/死时不再串行等满超时。
            backups = self._preferred_order(
                [i for i in range(len(self.lines)) if i != 0])
            main_down = _DOWN_UNTIL.get(self.lines[0][2], 0) > time.time()
            order = (backups + [0]) if main_down else ([0] + backups)
            won = self._race([lambda i=i: fetch(i) for i in order],
                             hedge=0.0 if main_down else HEDGE_DELAY)
            result = won[1] if won else None
        else:
            # 非首页分类对应指定线路目录, 不换线(保持分类内容), 只靠短超时+缓存
            result = fetch(idx)
        if not result:
            return [], pg, 0
        line, videos, pagecount, total = result
        self.host = line[2]
        out = (videos, pagecount, total)
        _cache_put(cache_key, out, LIST_TTL)
        return out

    def _api(self, base, params):
        url = base + ("&" if "?" in base else "?") + urllib.parse.urlencode(params)
        body = self._fetch(url)
        if not body:
            _note_fail(base)
            return None
        try:
            data = json.loads(body)
        except Exception:
            _note_fail(base)
            return None
        if isinstance(data, dict):
            _note_ok(base)
            return data
        _note_fail(base)
        return None

    def _fetch(self, url, referer=None, timeout=API_TIMEOUT, max_bytes=None):
        headers = {"User-Agent": UA,
                   "Accept": "application/json,text/html,*/*",
                   "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"}
        if referer:
            headers["Referer"] = referer
        if _SESSION is not None:
            try:
                resp = _SESSION.get(url, headers=headers, timeout=timeout,
                                    stream=bool(max_bytes))
                if resp.status_code != 200:
                    resp.close()
                    return ""
                if max_bytes:  # 只读头部判定 playlist 类型, 不等整表下载完
                    chunks, size = [], 0
                    for chunk in resp.iter_content(16384):
                        chunks.append(chunk)
                        size += len(chunk)
                        if size >= max_bytes:
                            break
                    resp.close()
                    return b"".join(chunks).decode("utf-8", "ignore")
                resp.encoding = "utf-8"  # 固定编码, 免 apparent_encoding 猜测开销
                return resp.text
            except Exception:
                return ""
        try:
            req = urllib.request.Request(url, headers=headers)
            total = sum(timeout) if isinstance(timeout, tuple) else timeout
            with urllib.request.urlopen(req, timeout=total) as resp:
                if resp.status != 200:
                    return ""
                raw = resp.read(max_bytes) if max_bytes else resp.read()
                return raw.decode("utf-8", "ignore")
        except Exception:
            return ""

    @staticmethod
    def _origin(url):
        p = urllib.parse.urlparse(url)
        return "%s://%s" % (p.scheme, p.netloc)

    @staticmethod
    def _is_junk(x):
        """采集站里的广告/占位条目 (标题带 HTML 残片或 example.com 播放址)。"""
        name = str(x.get("vod_name") or "")
        url = str(x.get("vod_play_url") or "")
        return ("&quot" in name or '">' in name or "example.com" in url)

    # ---------- 数据转换 ----------
    def _vod(self, line, x):
        mode, value = line[3]
        return {
            "vod_id": "%s:%s" % (line[0], x.get("vod_id")),
            "vod_name": _clean(x.get("vod_name")) or str(x.get("vod_id")),
            "vod_pic": _html.unescape(str(x.get("vod_pic") or "")),
            "vod_remarks": _clean(x.get("vod_remarks") or x.get("vod_duration")),
            "_brand": mode == "t" and str(x.get("type_id")) == str(value),
        }

    def _detail(self, line, x):
        play_from = str(x.get("vod_play_from") or BRAND)
        play_url = str(x.get("vod_play_url") or "")
        froms = play_from.split("$$$")
        urls = play_url.split("$$$")
        # 先并发解析所有 m3u8 的多清晰度(去重), 再组装, 不逐集串行请求
        m3u8s = []
        for chunk in urls:
            for ep in chunk.split("#"):
                if not ep.strip():
                    continue
                name, _, url = ep.partition("$")
                if not url:
                    url = name
                url = _html.unescape(url.strip())
                if ".m3u8" in url and "example.com" not in url \
                        and url not in m3u8s:
                    m3u8s.append(url)
        variant_map = {}
        if m3u8s:
            got = self._concurrent(
                [lambda u=u: self._variants(u, line[2]) for u in m3u8s],
                deadline=4.0)
            variant_map = {u: got.get(i) or [] for i, u in enumerate(m3u8s)}
        out_from, out_url = [], []
        for i, chunk in enumerate(urls):
            episodes = []
            for ep in chunk.split("#"):
                if not ep.strip():
                    continue
                name, _, url = ep.partition("$")
                if not url:  # 无集名, 整段是地址
                    name, url = "HD", name
                url = _html.unescape(url.strip())
                if "example.com" in url:
                    continue
                if ".m3u8" in url:
                    variants = variant_map.get(url) or []
                    if variants:
                        episodes.extend("%s$%s" % (lb, u) for lb, u in variants)
                        continue
                    if name in ("第01集", "第1集", "播放", ""):
                        name = "HD"
                episodes.append("%s$%s" % (_clean(name) or "HD", url))
            if episodes:
                label = froms[i] if i < len(froms) and froms[i] else BRAND
                out_from.append(label)
                out_url.append("#".join(episodes))
        if not out_url:
            return None
        return {
            "vod_id": "%s:%s" % (line[0], x.get("vod_id")),
            "vod_name": _clean(x.get("vod_name")),
            "vod_pic": _html.unescape(str(x.get("vod_pic") or "")),
            "vod_actor": _clean(x.get("vod_actor")),
            "vod_director": _clean(x.get("vod_director")),
            "vod_class": _clean(x.get("vod_class") or x.get("type_name")),
            "vod_year": str(x.get("vod_year") or ""),
            "vod_area": _clean(x.get("vod_area")),
            "vod_content": _clean(x.get("vod_content") or x.get("vod_blurb")),
            "vod_play_from": "$$$".join(out_from),
            "vod_play_url": "$$$".join(out_url),
        }

    def _variants(self, master, api_base):
        """master m3u8 -> [(720P,url),...] 高到低; media playlist 返回 []。
        只流式读前64KB判定(master表很小, 变体行在表头), 不等整表。"""
        cache_key = ("variants", master)
        cached = _cache_get(cache_key)
        if cached is not None:
            return cached
        body = self._fetch(master, referer=self._origin(api_base) + "/",
                           timeout=M3U8_TIMEOUT, max_bytes=65536)
        variants = []
        if "#EXT-X-STREAM-INF" in body:
            lines = [ln.strip() for ln in body.splitlines() if ln.strip()]
            for i, line in enumerate(lines):
                if line.startswith("#EXT-X-STREAM-INF"):
                    m = re.search(r"RESOLUTION=\d+x(\d+)", line)
                    height = int(m.group(1)) if m else 0
                    if i + 1 < len(lines) and not lines[i + 1].startswith("#"):
                        url = urllib.parse.urljoin(master, lines[i + 1])
                        variants.append((height,
                                         "%dP" % height if height else "HD",
                                         url))
            variants.sort(key=lambda v: v[0], reverse=True)
            variants = [(lb, u) for _, lb, u in variants]
        if body:  # 请求失败不缓存, 避免把故障缓存2分钟
            _cache_put(cache_key, variants, DETAIL_TTL)
        return variants


if __name__ == "__main__":
    spider = Spider()
    spider.init("")
    home = spider.homeContent()
    print("classes:", [c["type_name"] for c in home.get("class", [])])
    print("home list:", len(home.get("list", [])),
          home["list"][0]["vod_name"][:60] if home.get("list") else "-")
    print("host:", spider.host)
    cat = spider.categoryContent("0", 2)
    print("category0 p2:", len(cat["list"]), "pagecount:", cat["pagecount"],
          "total:", cat["total"])
    search = spider.searchContent("小灵", False, 1)
    print("search 小灵:", len(search["list"]),
          search["list"][0]["vod_name"][:60] if search["list"] else "-")
    target = (home.get("list") or cat["list"] or [{}])[0].get("vod_id", "")
    if target:
        detail = spider.detailContent([target])
        if detail["list"]:
            vod = detail["list"][0]
            print("detail:", vod["vod_id"], vod["vod_name"][:60])
            print("play_from:", vod["vod_play_from"])
            print("play_url:", vod["vod_play_url"][:300])
            first = vod["vod_play_url"].split("#")[0].split("$", 1)[-1]
            play = spider.playerContent(vod["vod_play_from"], first)
            print("player:", play["parse"], play["url"][:200],
                  "m3u8:", ".m3u8" in play["url"], "header:", play["header"])
        else:
            print("detail: empty for", target)
    sys.exit(0)
