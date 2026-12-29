# -*- coding: utf-8 -*-
# 国产传媒缺失厂牌聚合源（51吃瓜系分类页）：免登录、免VIP，公开页面结构解析。
# 播放页 points>0 的需积分条目直接过滤，不展示播放地址。
import re, html, urllib.parse
try:
    from base.spider import Spider as BaseSpider
except Exception:
    class BaseSpider(object):
        pass

BLOCK = ["未成年", "萝莉", "幼女", "儿童", "偷拍", "泄露", "流出", "非自愿",
         "迷奸", "强奸", "强暴", "轮奸", "下药", "捡尸", "积分", "密码",
         "会员专享", "VIP专享", "付费解锁"]
HOST = "https://www.xflooow8ys11.cc"
# 仅分配未被同包其他新源占用的厂牌；SWAG/JVID/逼哩逼哩为付费登录平台，不收
CATS = [("猫爪影像", "204"), ("PsychoPorn色控", "216"), ("MINI传媒", "217"),
        ("微啪&陌丽影像", "218"), ("乌鸦传媒", "220"), ("爱妃传媒", "224"),
        ("肉肉传媒", "225"), ("鲸鱼传媒", "226"), ("开心鬼传媒", "229"),
        ("涩会传媒", "232"), ("胖子传媒", "233"), ("桃视频", "235")]

_SES = None
def _session():
    global _SES
    import requests
    if _SES is None:
        _SES = requests.Session()
    return _SES

class Spider(BaseSpider):
    def getName(self):
        return "国产传媒·51传媒系列"
    def init(self, extend=""):
        pass
    def _get(self, url):
        headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
                   "Referer": HOST + "/"}
        try:
            import requests
            r = _session().get(url, headers=headers, timeout=(3, 10))
            r.encoding = "utf-8"
            return r.text
        except Exception:
            import urllib.request, gzip
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                return raw.decode("utf-8", "ignore")
    def _ok(self, title):
        return title and not any(b in title for b in BLOCK)
    def _list(self, text):
        text = html.unescape(text)
        out, seen = [], set()
        for m in re.finditer(r'href="/voddetail/(\d+)/"\s+title="([^"]+)"', text):
            vid, title = m.group(1), m.group(2).strip()
            if vid in seen or not self._ok(title):
                continue
            seen.add(vid)
            pic = ""
            pm = re.search(r'<a class="thumbnail" href="/voddetail/%s/"><img src="([^"]+)"' % vid, text)
            if pm:
                pic = urllib.parse.urljoin(HOST, pm.group(1))
            out.append({"vod_id": vid, "vod_name": title, "vod_pic": pic, "vod_remarks": ""})
        return out
    def homeContent(self, filter):
        return {"class": [{"type_id": cid, "type_name": name} for name, cid in CATS]}
    def homeVideoContent(self):
        return {"list": self.categoryContent(CATS[0][1], "1", False, {})["list"]}
    def categoryContent(self, tid, pg, filter, extend):
        pg = int(pg or 1)
        url = ("%s/vodtype/%s/" % (HOST, tid)) if pg == 1 else ("%s/vodtype/%s-%d/" % (HOST, tid, pg))
        text = html.unescape(self._get(url))
        pm = re.search(r"当前\d+/(\d+)页", text)
        lst = self._list(text)
        return {"list": lst, "page": pg, "pagecount": int(pm.group(1)) if pm else pg,
                "limit": len(lst) or 20, "total": 9999}
    def detailContent(self, ids):
        vid = str(ids[0])
        text = html.unescape(self._get("%s/voddetail/%s/" % (HOST, vid)))
        tm = re.search(r'property="og:title"\s+content="([^"]+)"', text) or re.search(r"<title>([^<]+)</title>", text)
        title = tm.group(1).strip() if tm else vid
        if not self._ok(title):
            return {"list": []}
        pm = re.search(r'property="og:image"\s+content="([^"]+)"', text)
        ptext = self._get("%s/vodplay/%s-1-1/" % (HOST, vid))
        points = re.search(r'"points"\s*:\s*(\d+)', ptext)
        if points and int(points.group(1)) > 0:
            return {"list": []}
        mm = re.search(r'"url"\s*:\s*"(https?:\\?/\\?/[^"]+\.m3u8[^"]*)"', ptext)
        play = mm.group(1).replace("\\/", "/") if mm else ""
        return {"list": [{"vod_id": vid, "vod_name": title,
                          "vod_pic": pm.group(1) if pm else "",
                          "vod_play_from": "51传媒系列",
                          "vod_play_url": ("播放$" + play) if play else ""}]}
    def searchContent(self, key, quick, pg="1"):
        text = self._get("%s/vodsearch/%s-------------/" % (HOST, urllib.parse.quote(key)))
        return {"list": self._list(text), "page": 1, "pagecount": 1, "limit": 20, "total": 9999}
    def playerContent(self, flag, id, vipFlags):
        return {"parse": 0, "playUrl": "", "url": id,
                "header": {"User-Agent": "Mozilla/5.0", "Referer": HOST + "/"}}
    def localProxy(self, param):
        return [404, "text/plain", b"", {}]
    def destroy(self):
        pass
    def isVideoFormat(self, url):
        return ".m3u8" in url or ".mp4" in url
    def manualVideoCheck(self):
        return False
