import json
import os
import tempfile
import zipfile
from unittest import mock

import pytest
from scrapy.exceptions import NotConfigured
from scrapy.http import Request, Response
from scrapy.pipelines.files import FSFilesStore, FTPFilesStore, GCSFilesStore, S3FilesStore
from scrapy.utils.test import get_crawler

from scrapy_webarchive.extensions import WaczExporter


class TestWaczExporterExtension:
    def test_archive_export_uri_invalid_raises_not_configured(self):
        crawler = get_crawler(settings_dict={})
        with pytest.raises(NotConfigured):
            WaczExporter.from_crawler(crawler)

    @mock.patch('scrapy_webarchive.extensions.S3FilesStore.__init__', return_value=None)
    @mock.patch('scrapy_webarchive.extensions.GCSFilesStore.__init__', return_value=None)
    @mock.patch('scrapy_webarchive.extensions.FTPFilesStore.__init__', return_value=None)
    @mock.patch('scrapy_webarchive.extensions.FSFilesStore.__init__', return_value=None)
    def test_get_store(self, *args):
        crawler = get_crawler(settings_dict={"SW_EXPORT_URI": "/tmp/scrapy-webarchive/wacz/"})
        crawler.spider = crawler._create_spider("quotes")
        extension = WaczExporter.from_crawler(crawler)
        assert isinstance(extension.store, FSFilesStore)
    
        crawler = get_crawler(settings_dict={"SW_EXPORT_URI": "s3://scrapy-webarchive/wacz/"})
        crawler.spider = crawler._create_spider("quotes")
        extension = WaczExporter.from_crawler(crawler)
        assert isinstance(extension.store, S3FilesStore)

        crawler = get_crawler(settings_dict={"SW_EXPORT_URI": "gs://scrapy-webarchive/wacz/"})
        crawler.spider = crawler._create_spider("quotes")
        extension = WaczExporter.from_crawler(crawler)
        assert isinstance(extension.store, GCSFilesStore)

        crawler = get_crawler(settings_dict={"SW_EXPORT_URI": "ftp://scrapy-webarchive/wacz/"})
        crawler.spider = crawler._create_spider("quotes")
        extension = WaczExporter.from_crawler(crawler)
        assert isinstance(extension.store, FTPFilesStore)

    def test_response_downloaded(self):
        crawler = get_crawler(settings_dict={"SW_EXPORT_URI": "/tmp/scrapy-webarchive/wacz/"})
        crawler.spider = crawler._create_spider("quotes")
        extension = WaczExporter.from_crawler(crawler)
        extension.writer = mock.Mock()

        # Call the method under test
        request = Request("http://example.com")
        response = Response(request.url)
        extension.response_downloaded(response, request, crawler.spider)

        # Verify that the WARC date was set in request meta
        assert "WARC-Date" in request.meta

        # Verify that the response and request were written to the WARC file
        extension.writer.write_response.assert_called_once()
        extension.writer.write_request.assert_called_once()

        # Verify that the stats were incremented correctly
        assert extension.stats._stats['webarchive/exporter/response_written'] == 1
        assert extension.stats._stats['webarchive/exporter/request_written'] == 1

    def test_default_temp_dir_avoids_cwd(self, tmp_path, monkeypatch):
        cwd_dir = tmp_path / "cwd"
        cwd_dir.mkdir()
        export_dir = tmp_path / "export"
        export_dir.mkdir()
        sys_tmp = tmp_path / "sys_tmp"
        sys_tmp.mkdir()

        monkeypatch.chdir(cwd_dir)
        monkeypatch.setattr(tempfile, "tempdir", str(sys_tmp))

        crawler = get_crawler(settings_dict={"SW_EXPORT_URI": f"{export_dir}/", "ROBOTSTXT_OBEY": True})
        crawler.spider = crawler._create_spider("quotes")
        extension = WaczExporter.from_crawler(crawler)

        assert os.path.commonpath([str(sys_tmp), extension.writer.warc_fname]) == str(sys_tmp)
        assert os.path.commonpath([str(sys_tmp), extension.wacz_creator.cdxj_fname]) == str(sys_tmp)

        extension.spider_opened()
        request = Request("http://example.com/")
        response = Response(request.url, body=b"<html>hello</html>", headers={b"Content-Type": b"text/html"})
        extension.response_downloaded(response, request, crawler.spider)
        assert list(cwd_dir.iterdir()) == []

        extension.spider_closed(crawler.spider)
        assert list(cwd_dir.iterdir()) == []
        assert list(sys_tmp.iterdir()) == []

        wacz_files = list(export_dir.glob("*.wacz"))
        assert len(wacz_files) == 1
        with zipfile.ZipFile(wacz_files[0]) as zf:
            names = zf.namelist()
            warc_basename = os.path.basename(extension.writer.warc_fname)
            assert f"archive/{warc_basename}" in names
            assert "indexes/index.cdxj" in names
            assert "datapackage.json" in names
            datapackage = json.loads(zf.read("datapackage.json").decode("utf-8"))
            assert datapackage["mainPageUrl"] == "http://example.com/"
            cdxj_lines = [line for line in zf.read("indexes/index.cdxj").decode("utf-8").splitlines() if line]
            assert len(cdxj_lines) == 1
            cdxj_json = json.loads(cdxj_lines[0].split(" ", 2)[2])
            assert cdxj_json["filename"] == warc_basename

    def test_custom_temp_dir_setting(self, tmp_path, monkeypatch):
        cwd_dir = tmp_path / "cwd"
        cwd_dir.mkdir()
        export_dir = tmp_path / "export"
        export_dir.mkdir()
        custom_tmp = tmp_path / "custom_tmp" / "nested"

        monkeypatch.chdir(cwd_dir)

        crawler = get_crawler(
            settings_dict={
                "SW_EXPORT_URI": f"{export_dir}/",
                "SW_TEMP_DIR": str(custom_tmp),
                "ROBOTSTXT_OBEY": True,
            }
        )
        crawler.spider = crawler._create_spider("quotes")
        extension = WaczExporter.from_crawler(crawler)

        assert os.path.commonpath([str(custom_tmp), extension.writer.warc_fname]) == str(custom_tmp)
        assert os.path.commonpath([str(custom_tmp), extension.wacz_creator.cdxj_fname]) == str(custom_tmp)

        extension.spider_opened()
        request = Request("http://example.com/")
        response = Response(request.url, body=b"<html>hello</html>", headers={b"Content-Type": b"text/html"})
        extension.response_downloaded(response, request, crawler.spider)
        extension.spider_closed(crawler.spider)

        assert list(cwd_dir.iterdir()) == []
        assert list(custom_tmp.iterdir()) == []
        assert len(list(export_dir.glob("*.wacz"))) == 1
