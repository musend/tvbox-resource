# -*- coding: utf-8 -*-
"""
CK百货情侣自拍 TVBox (OK影视 / CatVod) Python 视频源（自写，素人自拍系）

- 数据来源: https://ckbh1.xyz/api.php/provide/vod 公开苹果CMS (MacCMS) 采集接口
  (ac=list/detail, t 分类, wd 搜索, ids 详情), 免登录, 不要 VIP,
  无账号/cookie/token, 不下载视频。
- 只展示素人自拍系分类 情侣自拍; 其他分类不展示。
- 安全过滤: 分类/标题/标签含未成年、非自愿、偷拍、泄露私密影像等指向的条目不展示;
  需要积分/密码播放的条目不展示。
- 支持: 首页分类+推荐 / 分类翻页 / 搜索(只保留素人自拍系分类结果) / 详情 / 多线路多集播放。
- extend 可传自定义接口地址覆盖默认地址。只用标准库。
"""
import html as _html
import json
import re
import urllib.parse
import urllib.request

try:
    from base.spider import Spider as _BaseSpider
except Exception:
    class _BaseSpider(object):
        pass

UA = ("Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36")
SITE_NAME = "CK百货情侣自拍"
DEFAULT_API = "https://ckbh1.xyz/api.php/provide/vod"
TIMEOUT = 8  # 优化: 原12s, 现连接3s/读取8s
ALLOWED_TYPES = {'27': '情侣自拍'}
BLOCKED_WORDS = ("偷拍", "流出", "泄密", "泄露", "私拍", "网曝", "黑料",
                 "未成年", "萝莉", "幼女", "少女", "学生", "强奸", "迷奸",
                 "乱伦", "换脸", "监控", "曝光", "OnlyFans")


def _clean(text):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(text))
    return re.sub(r"\s+", " ", _html.unescape(text)).strip()


class Spider(_BaseSpider):
    def __init__(self):
        self.api = DEFAULT_API

    def getName(self):
        return SITE_NAME

    def init(self, extend=""):
        ext = str(extend or "").strip()
        if ext.startswith("http"):
            self.api = ext.rstrip("/")
        return None

    _session = None

    def _get(self, params):
        # 速度优化: requests Session 复用连接(keep-alive), 连接3s/读取8s超时;
        # 无 requests 时回退 urllib(8s)。部分站点对 urllib 断连, requests 可达。
        url = self.api.rstrip("/") + "/?" + urllib.parse.urlencode(params)
        try:
            import requests
            if Spider._session is None:
                Spider._session = requests.Session()
            resp = Spider._session.get(url, headers={"User-Agent": UA},
                                       timeout=(3, 8))
            data = resp.json()
            return data if isinstance(data, dict) else {}
        except ImportError:
            pass
        except Exception:
            return {}
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                data = json.loads(resp.read().decode("utf-8", "ignore"))
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _blocked(self, item):
        text = " ".join(str(item.get(k) or "") for k in
                        ("vod_name", "vod_tag", "vod_class", "type_name"))
        return any(w in text for w in BLOCKED_WORDS)

    def _allowed(self, item):
        if str(item.get("type_id") or "") not in ALLOWED_TYPES:
            return False
        if self._blocked(item):
            return False
        try:
            if int(item.get("vod_points_play") or 0) > 0:
                return False
        except Exception:
            pass
        if item.get("vod_pwd_play"):
            return False
        return bool(item.get("vod_id"))

    def _vod(self, item):
        return {
            "vod_id": str(item.get("vod_id") or ""),
            "vod_name": _clean(item.get("vod_name")),
            "vod_pic": str(item.get("vod_pic") or "").replace(
                "://ckbhjpg2.top/", "://ckbh1.xyz/"),
            "vod_remarks": _clean(item.get("vod_remarks")),
            "vod_year": str(item.get("vod_year") or ""),
            "vod_area": _clean(item.get("vod_area")),
            "type_name": _clean(item.get("type_name")),
        }

    def _videos(self, data):
        return [self._vod(i) for i in (data.get("list") or []) if self._allowed(i)]

    def _home_videos(self):
        # 优化: 首页列表缓存60s, homeContent/homeVideoContent 共用, 不重复请求
        import time as _time
        cache = getattr(self, "_home_cache", None)
        if cache and _time.time() - cache[0] < 60:
            return cache[1]
        first_tid = next(iter(ALLOWED_TYPES))
        videos = self._videos(self._get({"ac": "detail", "t": first_tid, "pg": 1}))
        self._home_cache = (_time.time(), videos)
        return videos

    def homeContent(self, filter=False):
        classes = [{"type_id": tid, "type_name": name}
                   for tid, name in ALLOWED_TYPES.items()]
        videos = self._home_videos()
        result = {"class": classes}
        if videos:
            result["list"] = videos
        return result

    def homeVideoContent(self):
        return {"list": self._home_videos()}

    def categoryContent(self, tid, pg, filter=False, extend=None):
        pg = max(1, int(pg or 1))
        if str(tid) not in ALLOWED_TYPES:
            return {"page": pg, "pagecount": 1, "limit": 20, "total": 0, "list": []}
        data = self._get({"ac": "detail", "t": str(tid), "pg": pg})
        videos = self._videos(data)
        return {
            "page": int(data.get("page") or pg),
            "pagecount": int(data.get("pagecount") or 1),
            "limit": int(data.get("limit") or 20),
            "total": int(data.get("total") or len(videos)),
            "list": videos,
        }

    def searchContent(self, key, quick=False, pg="1"):
        pg = max(1, int(pg or 1))
        word = str(key or "").strip()
        if not word:
            return {"page": pg, "pagecount": 1, "limit": 20, "total": 0, "list": []}
        # 搜索结果跨分类, 只保留素人自拍系分类, 最多扫 8 页
        # 优化: 分批并发(每批4页)代替逐页串行, 慢搜索从20s+降到数秒
        from concurrent.futures import ThreadPoolExecutor
        videos = []
        pagecount = 1
        p = pg
        while p < pg + 8:
            batch = list(range(p, min(p + 4, pg + 8)))
            with ThreadPoolExecutor(max_workers=4) as pool:
                datas = list(pool.map(
                    lambda pp: self._get({"ac": "list", "wd": word, "pg": pp}),
                    batch))
            done = False
            for data in datas:
                pagecount = int(data.get("pagecount") or 1)
                videos.extend(self._videos(data))
                if len(videos) >= 20:
                    done = True
            p += 4
            if done or p > pagecount:
                break
        return {"page": pg, "pagecount": pagecount, "limit": 20,
                "total": len(videos), "list": videos[:20]}

    def detailContent(self, ids):
        vod_id = str(ids[0]).strip() if ids else ""
        if not vod_id:
            return {"list": []}
        data = self._get({"ac": "detail", "ids": vod_id})
        items = data.get("list") or []
        if not items or not self._allowed(items[0]):
            return {"list": []}
        item = items[0]
        vod = self._vod(item)
        vod.update({
            "vod_actor": _clean(item.get("vod_actor")),
            "vod_director": _clean(item.get("vod_director")),
            "vod_content": _clean(item.get("vod_content") or item.get("vod_blurb")),
            "vod_play_from": str(item.get("vod_play_from") or "播放"),
            "vod_play_url": str(item.get("vod_play_url") or ""),
        })
        if not vod["vod_play_url"]:
            return {"list": []}
        return {"list": [vod]}

    def playerContent(self, flag, id, vipFlags=None):
        return {"parse": 0, "playUrl": "", "url": str(id).strip(),
                "header": {"User-Agent": UA}}

    def localProxy(self, param):
        return None

    def isVideoFormat(self, url):
        u = str(url).lower()
        return ".m3u8" in u or ".mp4" in u

    def manualVideoCheck(self):
        return False

    def destroy(self):
        return None
