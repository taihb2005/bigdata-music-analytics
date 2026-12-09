"""Read published batch results and Delta recommendations over HTTP."""
import argparse
import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from common.env import load_env, require_env

from batch.common.config import USER_RECOMMENDATIONS_TABLE
from .catalog import RUN_ID, Settings
from .delta_recommendations import DeltaRecommendationStore
from .parquet import GoldStore


class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def integer_param(query, name, default, low, high):
    try:
        value = int(query.get(name, [default])[0])
    except ValueError:
        raise ApiError(400, f"{name} phải là số nguyên") from None
    if not low <= value <= high:
        raise ApiError(400, f"{name} phải trong khoảng {low}..{high}")
    return value


def _derive_recommendation_store(store):
    if store is None or not hasattr(store, "settings"):
        return None
    load_env()
    rec_prefix = require_env("MINIO_GOLD_ALS_PREFIX")
    return DeltaRecommendationStore(store.settings.with_prefix(rec_prefix),
                                    cache_seconds=DeltaRecommendationStore.SERVING_CACHE_SECONDS)


class GoldReader:
    def __init__(self, store, rec_store=None):
        self.store = store
        self.rec_store = rec_store if rec_store is not None else _derive_recommendation_store(store)
        self._bpr_store = None
        self._bpr_lock = threading.Lock()

    def bpr_store(self):
        """Một kho BPR dùng chung cho mọi request, để giữ được bảng đã đọc trong RAM (xem DeltaRecommendationStore)."""
        with self._bpr_lock:
            if self._bpr_store is None:
                self._bpr_store = DeltaRecommendationStore(
                    Settings.for_bpr_recommendations(), algorithm="bpr",
                    cache_seconds=DeltaRecommendationStore.SERVING_CACHE_SECONDS,
                )
            return self._bpr_store

    def _route_recommendations(self, tail_parts, query):
        if len(tail_parts) > 1:
            raise ApiError(404, "Không có đường dẫn này")
        algorithm = query.get("algorithm", ["als"])[0]
        if algorithm not in ("als", "bpr"):
            raise ApiError(400, "algorithm phải là als hoặc bpr")
        run = query.get("run_id", [None])[0]
        if run is not None and not RUN_ID.fullmatch(run):
            raise ApiError(400, "run_id không hợp lệ")
        limit = integer_param(query, "limit", 100, 1, 1000)
        offset = integer_param(query, "offset", 0, 0, 2**63 - 1)
        try:
            rec_store = self.rec_store
            if algorithm == "bpr":
                rec_store = self.bpr_store()
            if rec_store is None:
                raise ApiError(503, "API chưa cấu hình kho Gold")
            manifest = rec_store.manifest(run) if run else rec_store.latest()
            if manifest is None:
                raise ApiError(
                    404,
                    "Không tìm thấy lần xuất gợi ý Gold" if run else "Chưa có lần xuất gợi ý Gold hoàn tất",
                )
            if not tail_parts:
                return manifest
            table = tail_parts[0]
            if table == "users":
                users = rec_store.users()
                return {"algorithm": manifest.get("algorithm"), "run_id": manifest.get("run_id"),
                        "total": len(users), "users": users}
            if table not in manifest["tables"]:
                raise ApiError(404, "Không có bảng này trong lần xuất gợi ý Gold đã chọn")
            user_id = query.get("user_id", [""])[0].strip()
            if user_id and table != USER_RECOMMENDATIONS_TABLE:
                raise ApiError(400, "Bảng này không có bộ lọc user_id")
            return rec_store.page(
                manifest,
                table,
                offset,
                limit,
                user_id=user_id or None,
            )
        except ApiError:
            raise
        except Exception as exc:
            logging.error("Gold recommendations storage error: %s", type(exc).__name__)
            raise ApiError(503, "Chưa đọc được dữ liệu gợi ý Gold từ MinIO") from exc

    def route(self, path, query):
        raw_parts = [p for p in path.strip("/").split("/") if p]
        if raw_parts == ["health"]:
            return {"status": "ok", "service": "batch-gold"}
        if raw_parts[:3] == ["batch", "gold", "recommendations"]:
            return self._route_recommendations([unquote(p) for p in raw_parts[3:]], query)
        if raw_parts[:2] != ["batch", "gold"] or len(raw_parts) > 3:
            raise ApiError(404, "Không có đường dẫn này")
        if self.store is None:
            raise ApiError(503, "API chưa cấu hình kho Gold")
        run = query.get("run_id", [None])[0]
        if run is not None and not RUN_ID.fullmatch(run):
            raise ApiError(400, "run_id không hợp lệ")
        limit = integer_param(query, "limit", 100, 1, 1000)
        offset = integer_param(query, "offset", 0, 0, 2**63-1)
        try:
            manifest = self.store.manifest(run) if run else self.store.latest()
            if manifest is None:
                raise ApiError(404, "Không tìm thấy lần xuất Gold" if run else "Chưa có lần xuất Gold hoàn tất")
            if len(raw_parts) == 2:
                return manifest
            table = unquote(raw_parts[2])
            if table not in manifest["tables"]:
                raise ApiError(404, "Không có bảng này trong lần xuất Gold đã chọn")
            user_id = query.get("user_id", [""])[0].strip()
            peer = query.get("peer", [""])[0].strip()
            if user_id and table not in ("user_genre_top", "genre_diversity", "genre_similarity"):
                raise ApiError(400, "Bảng này không có bộ lọc user_id")
            if peer and (not user_id or table != "genre_similarity" or peer == user_id):
                raise ApiError(400, "Chọn hai user khác nhau trong bảng so sánh gu")
            return self.store.page(manifest, table, offset, limit, user_id=user_id, peer=peer)
        except ApiError:
            raise
        except Exception as exc:
            logging.error("Gold storage error: %s", type(exc).__name__)
            raise ApiError(503, "Chưa đọc được dữ liệu Gold từ MinIO") from exc


def make_handler(reader):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            try:
                result = reader.route(url.path, parse_qs(url.query))
                status = 200
            except ApiError as exc:
                result = {"error": str(exc)}
                status = exc.status
            body = json.dumps(result, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return Handler


def _warm_recommendations(load):
    try:
        load()
    except Exception as exc:  # noqa: BLE001 (request sau sẽ thử lại và báo lỗi)
        logging.warning("Chưa đọc sẵn được bảng gợi ý: %s", type(exc).__name__)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    # The shared serving command supplies these options even in the Gold profile.
    parser.add_argument("--redis-url", help=argparse.SUPPRESS)
    parser.add_argument("--hbase-host", help=argparse.SUPPRESS)
    args = parser.parse_args()
    load_env()
    try:
        store = GoldStore(Settings.from_env())
        rec_store = DeltaRecommendationStore(Settings.for_als_recommendations(),
                                             cache_seconds=DeltaRecommendationStore.SERVING_CACHE_SECONDS)
    except ValueError as exc:
        logging.error("Gold configuration error: %s", exc)
        store = None
        rec_store = None
    reader = GoldReader(store, rec_store)
    # Đọc sẵn hai bảng gợi ý (chậm qua mạng) để request đầu không phải chờ.
    for load in ((lambda: reader.rec_store and reader.rec_store.latest()), (lambda: reader.bpr_store().latest())):
        threading.Thread(target=_warm_recommendations, args=(load,), daemon=True).start()
    with ThreadingHTTPServer((args.host, args.port), make_handler(reader)) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
