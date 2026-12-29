# -*- coding: utf-8 -*-
# 国产传媒缺失厂牌聚合源（恐怖姐分类页）：免登录、免VIP，公开页面结构解析。
import re, html, urllib.parse
try:
    from base.spider import Spider as BaseSpider
except Exception:
    class BaseSpider(object):
        pass

BLOCK = ["未成年", "萝莉", "幼女", "儿童", "偷拍", "泄露", "流出", "非自愿",
         "迷奸", "强奸", "强暴", "轮奸", "下药", "捡尸", "积分", "密码",
         "会员专享", "VIP专享", "付费解锁"]
HOST = "https://www.kongbujie.com"
# 仅分配本站独有/未被同包其他新源占用的厂牌，避免同一聚合分类重复做源
CATS = [("起点传媒", "14"), ("CCAV成人头条", "15"), ("渡边传媒", "16"),
        ("红斯灯影像", "18"), ("葫芦影业", "22")]  # 情欲国潮(types-19)实测站内为空，不收

_SES = None
def _session():
    global _SES
    import requests
    if _SES is None:
        _SES = requests.Session()
    return _SES

class Spider(BaseSpider):
    def getName(self):
        return "国产传媒·恐怖姐"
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
        for m in re.finditer(r'href="\?vodss-(\d+)\.html"', text):
            vid = m.group(1)
            if vid in seen:
                continue
            window = text[m.end():m.end() + 1200]
            im = re.search(r"<img[^>]+>", window)
            if not im:
                continue
            tag = im.group(0)
            am = re.search(r'alt="([^"]*)"', tag)
            sm = re.search(r'src="([^"]+)"', tag)
            title = am.group(1).strip() if am else ""
            if not self._ok(title):
                continue
            seen.add(vid)
            out.append({"vod_id": vid, "vod_name": title,
                        "vod_pic": urllib.parse.urljoin(HOST, sm.group(1)) if sm else "",
                        "vod_remarks": ""})
        return out
    def homeContent(self, filter):
        return {"class": [{"type_id": cid, "type_name": name} for name, cid in CATS]}
    def homeVideoContent(self):
        return {"list": self.categoryContent(CATS[0][1], "1", False, {})["list"]}
    def categoryContent(self, tid, pg, filter, extend):
        pg = int(pg or 1)
        url = ("%s/?types-%s_.html" % (HOST, tid)) if pg == 1 else ("%s/?types-%s___-%d.html" % (HOST, tid, pg))
        text = self._get(url)
        pages = [int(x) for x in re.findall(r'types-%s___-(\d+)\.html' % tid, text)]
        lst = self._list(text)
        return {"list": lst, "page": pg, "pagecount": max(pages) if pages else pg,
                "limit": len(lst) or 20, "total": 9999}
    def detailContent(self, ids):
        vid = str(ids[0])
        text = html.unescape(self._get("%s/?vodss-%s.html" % (HOST, vid)))
        tm = re.search(r'property="og:title"\s+content="([^"]+)"', text) or re.search(r"<title>([^<]+)</title>", text)
        title = tm.group(1).strip() if tm else vid
        if not self._ok(title):
            return {"list": []}
        pm = re.search(r'property="og:image"\s+content="([^"]+)"', text)
        play = ""
        ptext = self._get("%s/?plays-%s-1-1.html" % (HOST, vid))
        mm = re.search(r'"play_url"\s*:\s*"([^"]+\.m3u8[^"]*)"', ptext) or re.search(r'"(https?://[^"]+\.m3u8[^"]*)"', ptext)
        if mm:
            play = mm.group(1).replace("\\/", "/")
        return {"list": [{"vod_id": vid, "vod_name": title,
                          "vod_pic": pm.group(1) if pm else "",
                          "vod_play_from": "恐怖姐",
                          "vod_play_url": ("播放$" + play) if play else ""}]}
    def searchContent(self, key, quick, pg="1"):
        text = self._get("%s/?search.html&keyword=%s" % (HOST, urllib.parse.quote(key)))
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
