import io
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import MagicMock, patch

import pytest
from scrapy.http.request import Request
from scrapy.settings import Settings
from scrapy.spiders import Spider
from scrapy.utils.test import get_crawler

from scrapy_webarchive.downloadermiddlewares import WaczMiddleware
from scrapy_webarchive.wacz.storages import HttpZipStorageHandler, ZipStorageHandlerFactory

from .. import get_test_data_path


@pytest.fixture(scope="module")
def http_wacz_server():
    buf = io.BytesIO()
    with zipfile.ZipFile(get_test_data_path("warc_1_1", "quotes.wacz"), "r") as zin:
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_STORED) as zout:
            for item in zin.infolist():
                zout.writestr(item.filename, zin.read(item.filename), compress_type=zipfile.ZIP_STORED)
    data = buf.getvalue()

    class RangeHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/no-range.wacz":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(data)
                return
            start_s, end_s = self.headers["Range"].replace("bytes=", "").split("-")
            start, end = int(start_s), min(int(end_s), len(data) - 1)
            chunk = data[start : end + 1]
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
            self.send_header("Content-Length", str(len(chunk)))
            self.end_headers()
            self.wfile.write(chunk)

        def log_message(self, format, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), RangeHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


def test_http_wacz_middleware_read(http_wacz_server: str):
    crawler = get_crawler(Spider)
    spider = crawler._create_spider("quotes")
    settings = Settings({"SW_WACZ_SOURCE_URI": f"{http_wacz_server}/quotes.wacz", "SW_WACZ_CRAWL": True})
    mw = WaczMiddleware(settings, crawler.stats, spider.name)
    mw.spider_opened(spider)

    assert mw.process_request(Request("https://quotes.toscrape.com/tag/love/"), spider).status == 200
    assert mw.process_request(Request("http://www.example.com/"), spider).status == 404


def test_https_factory_dispatch():
    with patch.object(HttpZipStorageHandler, "_get_zip_metadata", return_value={}):
        handler = ZipStorageHandlerFactory.get_handler("https://example.com/archive.wacz", MagicMock())
        assert isinstance(handler, HttpZipStorageHandler)
        assert handler.uri == "https://example.com/archive.wacz"


def test_http_no_range_support_raises(http_wacz_server: str):
    with pytest.raises(ValueError, match="HTTP Range requests not supported"):
        ZipStorageHandlerFactory.get_handler(f"{http_wacz_server}/no-range.wacz", Settings())
