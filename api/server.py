"""Start the Gold HTTP API with python -m api.server.

The reader, handler and main function exported to stream.api.server retain
the legacy stream interface. The serving command starts batch.gold.api.

Các đường dẫn của speed layer (chạy bằng python -m stream.api.server):
  GET /health
  GET /users?q=<chuỗi>&model=bpr|als&limit=1000      danh sách user (nhiều lượt nghe trước), quét Redis ở nền
  GET /users/<username>/analytics?top=10&recent=10   thống kê của user (Redis)
  GET /users/<username>/trend?n=20                   xu hướng N lượt nghe gần nhất (Redis)
  GET /users/<username>/events?limit=20              scrobble mới nhất (HBase)
  GET /users/<username>/recommendations?k=10         gợi ý bài nghe tiếp, dựa vào bài vừa nghe (Redis)
      &rerank=bpr|als|none&rerank_weight=0.3           trộn với model của batch (mặc định BPR, 0.3)
      &record=0                                         không ghi lại danh sách đã gợi ý (mặc định có ghi)
  POST /users/<username>/recommendations/click       {"track_id": "t:...", "shown": [...]}: phạt bài được bấm, bài đứng trên bị tính "bỏ qua"
  GET /global/top?kind=tracks|artists|albums&window=5m|15m|1h|6h|24h&k=10[&end=<epoch>]

Không có `end` thì "bây giờ" là bucket mới nhất có dữ liệu (đúng khi replay dữ liệu cũ).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.ids import user_key


class ApiError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


def _int_param(query: dict[str, list[str]], name: str, default: int, low: int, high: int) -> int:
    raw = query.get(name, [str(default)])[0]
    try:
        value = int(raw)
    except ValueError:
        raise ApiError(400, f"{name} phải là số nguyên") from None
    if not low <= value <= high:
        raise ApiError(400, f"{name} phải trong khoảng {low}..{high}")
    return value


def _float_param(query: dict[str, list[str]], name: str, default: float, low: float, high: float) -> float:
    raw = query.get(name, [str(default)])[0]
    try:
        value = float(raw)
    except ValueError:
        raise ApiError(400, f"{name} phải là số") from None
    if not low <= value <= high:
        raise ApiError(400, f"{name} phải trong khoảng {low}..{high}")
    return value


class PooledHBaseReader:
    """Đọc HBase từ API qua happybase.ConnectionPool.

    ThreadingHTTPServer xử lý request song song, mà một happybase.Connection không dùng chung giữa các
    luồng được. Pool cấp cho mỗi luồng một kết nối riêng và tự mở lại kết nối hỏng (HBase khởi động lại).

    Truyền `factory` để tạo pool lúc cần: happybase.ConnectionPool kết nối thử NGAY trong __init__, nên tạo
    pool lúc API khởi động mà HBase chưa lên (ví dụ Docker khởi động lại cả stack) sẽ hỏng tới khi khởi động
    lại API. Tạo không được thì lần gọi sau thử lại.
    """

    def __init__(self, pool=None, factory=None) -> None:
        if pool is None and factory is None:
            raise ValueError("cần pool hoặc factory")
        self._pool = pool
        self._factory = factory
        self._lock = threading.Lock()

    @property
    def pool(self):
        if self._pool is None:
            with self._lock:
                if self._pool is None:
                    self._pool = self._factory()
        return self._pool

    def available(self) -> bool:
        """HBase kết nối được chưa (tạo pool nếu chưa có); dùng cho /health."""
        try:
            return self.pool is not None
        except Exception:  # noqa: BLE001
            return False

    def recent_events(self, username: str, limit: int = 20):
        from stream.storage.hbase_store import HBaseStore

        # Gặp kết nối hỏng (HBase/Thrift khởi động lại, socket rỗi bị đóng), pool thay kết nối mới nhưng
        # vẫn ném lỗi cho lần gọi đó; thử lại một lần để người dùng không thấy 503 thoáng qua.
        for attempt in range(2):
            try:
                with self.pool.connection() as connection:
                    return HBaseStore(connection=connection).recent_events(username, limit)
            except Exception:  # noqa: BLE001
                if attempt == 1:
                    raise
        return []


class UserDirectory:
    """Danh sách user cho UI chọn, quét Redis trong luồng nền và giữ trong bộ nhớ.

    Quét cả keyspace (list_users) mất cỡ chục giây, lâu hơn timeout của UI, nên request chỉ đọc bản đã có.
    Bản cũ hơn `max_age` giây vẫn được trả ngay, đồng thời quét lại ở nền; chưa có bản nào thì báo 503.
    """

    def __init__(self, load, max_age: float = 600, clock=time.time) -> None:
        self._load = load
        self.max_age = max_age
        self.clock = clock
        self._lock = threading.Lock()
        self._users: list[dict] | None = None
        self._built_at: float | None = None
        self._error: str | None = None
        self._thread: threading.Thread | None = None

    @property
    def building(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def refresh(self, wait: bool = False) -> None:
        """Quét lại ở nền (bỏ qua nếu đang quét); `wait` để chờ xong (dùng trong test)."""
        with self._lock:
            if not self.building:
                self._thread = threading.Thread(target=self._run, name="user-directory", daemon=True)
                self._thread.start()
            thread = self._thread
        if wait:
            thread.join()

    def _run(self) -> None:
        try:
            users = self._load()
        except Exception as exc:  # noqa: BLE001 (Redis lỗi: giữ bản cũ, lần gọi sau thử lại)
            self._error = str(exc)
            return
        self._users, self._built_at, self._error = users, self.clock(), None

    def snapshot(self) -> tuple[list[dict], float]:
        users, built_at = self._users, self._built_at
        if users is None or self.clock() - built_at > self.max_age:
            self.refresh()
        if users is None:
            detail = f" (lần trước lỗi: {self._error})" if self._error else ""
            raise ApiError(503, f"Đang tạo danh sách user, thử lại sau ít phút{detail}")
        return users, built_at


class AnalyticsReader:
    """Gom các lần đọc MinIO Gold / Redis / HBase thành các hàm trả về dict (tách khỏi HTTP để test)."""

    def __init__(
        self,
        redis_client,
        store=None,
        clock=time.time,
        gold_store=None,
        gold_rec_store=None,
    ) -> None:
        self.redis = redis_client
        self.store = store
        self.clock = clock
        self.gold = gold_store
        self.users = None
        if redis_client is not None:
            from stream.storage.redis_reader import list_users

            self.users = UserDirectory(lambda: list_users(redis_client), clock=clock)
        if gold_rec_store is not None:
            self.gold_rec = gold_rec_store
        elif gold_store is not None:
            from batch.gold.api import _derive_recommendation_store

            self.gold_rec = _derive_recommendation_store(gold_store)
        else:
            self.gold_rec = None

    def _call_redis(self, fn, *args, **kwargs):
        if self.redis is None:
            raise ApiError(503, "Redis chưa sẵn sàng")
        try:
            return fn(self.redis, *args, **kwargs)
        except ApiError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ApiError(503, f"Redis chưa sẵn sàng: {exc}") from exc

    def route(self, path: str, query: dict[str, list[str]]):
        parts = [unquote(part) for part in path.strip("/").split("/") if part]
        if parts == ["health"]:
            available = getattr(self.store, "available", None)
            hbase = self.store is not None and (available() if callable(available) else True)
            return {"status": "ok", "hbase": hbase}
        if parts == ["users"]:
            if self.users is None:
                raise ApiError(503, "Redis chưa sẵn sàng")
            users, built_at = self.users.snapshot()
            text = query.get("q", [""])[0].strip().lower()
            model = query.get("model", [""])[0].strip().lower()
            if model and model not in {"bpr", "als"}:
                raise ApiError(400, "model phải là bpr hoặc als")
            matched = [user for user in users
                       if text in user["username"] and (not model or model in user["models"])]
            return {"total": len(matched), "built_at": int(built_at), "building": self.users.building,
                    "users": matched[:_int_param(query, "limit", 1000, 1, 20000)]}
        if parts[:3] == ["batch", "gold", "recommendations"]:
            return self.gold_recommendations_result(parts[3:], query)
        if parts[:2] == ["batch", "gold"]:
            return self.gold_result(parts[2:], query)
        if len(parts) == 3 and parts[0] == "users":
            from stream.storage.redis_reader import read_user_analytics, read_user_trend

            username = parts[1]
            if parts[2] == "analytics":
                data = self._call_redis(
                    read_user_analytics,
                    username,
                    top=_int_param(query, "top", 10, 1, 100),
                    recent=_int_param(query, "recent", 10, 0, 50),
                )
            elif parts[2] == "recommendations":
                from stream.processing.recommend_store import DEFAULT_RERANK_WEIGHT, record_served, recommend

                rerank = query.get("rerank", ["bpr"])[0].strip().lower()
                if rerank in {"", "none", "off"}:
                    rerank = None
                elif rerank not in {"bpr", "als"}:
                    raise ApiError(400, "rerank phải là bpr, als hoặc none")
                mode = query.get("mode", [None])[0]
                if mode is not None and mode not in {"bpr", "als", "realtime"}:
                    raise ApiError(400, "mode phải là bpr, als hoặc realtime")
                if mode is not None:
                    rerank = None if mode == "realtime" else mode
                data = recommend(
                    self.redis, username,
                    k=_int_param(query, "k", 10, 1, 50), anchors=_int_param(query, "anchors", 5, 1, 20),
                    per_artist=_int_param(query, "per_artist", 2, 1, 10),
                    rerank_model=rerank,
                    rerank_weight=_float_param(query, "rerank_weight", DEFAULT_RERANK_WEIGHT, 0.0, 1.0),
                    now=self.clock(),
                    factor_scores={} if mode == "realtime" else None,
                    fallback_model=mode is None,
                )
                # Ghi lại bài đã gợi ý: nếu sau đó user nghe đúng bài này (scrobble về qua Kafka), speed
                # coi là bấm nghe gợi ý và phạt bài đó (recommend_store.update_recommendation_state).
                if query.get("record", ["1"])[0] not in {"0", "false", "no"}:
                    record_served(self.redis, username, [item["track_id"] for item in data["items"]], now=self.clock())
            elif parts[2] == "trend":
                data = self._call_redis(read_user_trend, username, n=_int_param(query, "n", 20, 1, 50))
            elif parts[2] == "events":
                if self.store is None:
                    raise ApiError(503, "HBase chưa sẵn sàng")
                limit = _int_param(query, "limit", 20, 1, 200)
                try:
                    events = self.store.recent_events(username, limit)
                except Exception as exc:  # noqa: BLE001 (HBase/Thrift lỗi: báo 503, không phải 500)
                    raise ApiError(503, f"HBase lỗi: {exc}") from exc
                data = {"username": user_key(username), "events": events}
            else:
                raise ApiError(404, "Không có đường dẫn này")
            if data is None:
                raise ApiError(404, f"Chưa có dữ liệu cho user {username}")
            return data
        if parts == ["global", "top"]:
            from stream.processing.realtime_store import WINDOWS
            from stream.storage.redis_reader import read_global

            kind = query.get("kind", ["tracks"])[0]
            window = query.get("window", ["1h"])[0]
            if kind not in {"tracks", "artists", "albums"}:
                raise ApiError(400, "kind phải là tracks, artists hoặc albums")
            if window not in WINDOWS:
                raise ApiError(400, f"window phải là một trong {sorted(WINDOWS)}")
            end = _int_param(query, "end", 0, 0, 10**11) or None
            return self._call_redis(
                read_global,
                kind,
                window,
                k=_int_param(query, "k", 10, 1, 100),
                end_epoch=end,
                now=self.clock(),
            )
        raise ApiError(404, "Không có đường dẫn này")

    def gold_recommendations_result(self, parts, query):
        if self.gold_rec is None:
            raise ApiError(503, "API chưa cấu hình kho Gold")
        from batch.common.config import (
            RECOMMENDATION_TABLES,
            USER_RECOMMENDATIONS_TABLE,
        )
        from batch.gold.catalog import RUN_ID

        if len(parts) > 1 or (parts and parts[0] not in RECOMMENDATION_TABLES):
            raise ApiError(404, "Không có bảng gợi ý Gold này")
        run = query.get("run_id", [None])[0]
        if run is not None and not RUN_ID.fullmatch(run):
            raise ApiError(400, "run_id không hợp lệ")
        limit = _int_param(query, "limit", 100, 1, 1000)
        offset = _int_param(query, "offset", 0, 0, 2**63 - 1)
        try:
            manifest = self.gold_rec.manifest(run) if run else self.gold_rec.latest()
            if manifest is None:
                raise ApiError(
                    404,
                    "Chưa có lần xuất gợi ý Gold hoàn tất" if not run else "Không tìm thấy lần xuất gợi ý Gold",
                )
            if not parts:
                return manifest
            table = parts[0]
            user_id = query.get("user_id", [""])[0].strip()
            if user_id and table != USER_RECOMMENDATIONS_TABLE:
                raise ApiError(400, "Bảng này không có bộ lọc user_id")
            return self.gold_rec.page(
                manifest,
                table,
                offset,
                limit,
                user_id=user_id or None,
            )
        except ApiError:
            raise
        except Exception as exc:
            print(f"Gold recommendations storage error: {type(exc).__name__}", file=sys.stderr)
            raise ApiError(503, "Chưa đọc được dữ liệu gợi ý Gold từ MinIO") from exc

    def post(self, path: str, body: dict) -> dict:
        parts = [unquote(part) for part in path.strip("/").split("/") if part]
        if len(parts) == 4 and parts[0] == "users" and parts[2:] == ["recommendations", "click"]:
            from stream.processing.recommend_store import record_click, track_key

            track_id = str(body.get("track_id", "")).strip()
            if not track_id.startswith("t:"):
                raise ApiError(400, "Cần track_id dạng t:<hash> (lấy từ danh sách gợi ý)")
            # Bài gợi ý nào cũng có rec:track:<id> (recommend bỏ bài thiếu metadata), nên không có khóa này
            # nghĩa là track_id gõ sai/bịa: không ghi phạt rác vào Redis.
            if not self._call_redis(lambda client, key: client.exists(key), track_key(track_id)):
                raise ApiError(404, f"Không có bài {track_id}")
            # `shown`: danh sách gợi ý user đang thấy (theo hạng); các bài đứng trên bài được bấm bị tính "bỏ qua".
            # Không gửi thì lấy từ lần gợi ý đã ghi (served) nếu có.
            shown = body.get("shown")
            if shown is not None and (not isinstance(shown, list) or len(shown) > 100
                                      or not all(isinstance(item, str) for item in shown)):
                raise ApiError(400, "shown phải là danh sách track_id (tối đa 100)")
            now = self.clock()
            skipped = record_click(self.redis, parts[1], track_id, shown=shown, at=now)
            return {"username": user_key(parts[1]), "track_id": track_id, "penalized_at": int(now),
                    "skipped": skipped}
        raise ApiError(404, "Không có đường dẫn này")

    def gold_result(self, parts, query):
        if self.gold is None:
            raise ApiError(503, "API chưa cấu hình kho Gold")
        from batch.gold.catalog import RUN_ID, TABLES

        if len(parts) > 1 or (parts and parts[0] not in TABLES):
            raise ApiError(404, "Không có bảng Gold này")
        run = query.get("run_id", [None])[0]
        if run is not None and not RUN_ID.fullmatch(run):
            raise ApiError(400, "run_id không hợp lệ")
        limit = _int_param(query, "limit", 100, 1, 1000)
        offset = _int_param(query, "offset", 0, 0, 2**63 - 1)
        try:
            manifest = self.gold.manifest(run) if run else self.gold.latest()
            if manifest is None:
                raise ApiError(404, "Chưa có lần xuất Gold hoàn tất" if not run else "Không tìm thấy lần xuất Gold")
            if not parts:
                return manifest
            table = parts[0]
            user_id = query.get("user_id", [""])[0].strip()
            peer = query.get("peer", [""])[0].strip()
            if user_id and table not in ("user_genre_top", "genre_diversity", "genre_similarity"):
                raise ApiError(400, "Bảng này không có bộ lọc user_id")
            if peer and (not user_id or table != "genre_similarity" or peer == user_id):
                raise ApiError(400, "Chọn hai user khác nhau trong bảng so sánh gu")
            return self.gold.page(manifest, table, offset, limit, user_id=user_id or None, peer=peer or None)
        except ApiError:
            raise
        except Exception as exc:
            print(f"Gold storage error: {type(exc).__name__}", file=sys.stderr)
            raise ApiError(503, "Chưa đọc được dữ liệu Gold từ MinIO") from exc


def make_handler(reader: AnalyticsReader):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 (tên do http.server quy định)
            parsed = urlparse(self.path)
            self._respond(lambda: reader.route(parsed.path, parse_qs(parsed.query)))

        def do_POST(self) -> None:  # noqa: N802
            def handle():
                length = int(self.headers.get("Content-Length") or 0)
                if length > 64 * 1024:
                    raise ApiError(413, "Body quá lớn")
                try:
                    body = json.loads(self.rfile.read(length) or b"{}")
                except ValueError:
                    raise ApiError(400, "Body phải là JSON") from None
                if not isinstance(body, dict):
                    raise ApiError(400, "Body phải là JSON object")
                return reader.post(urlparse(self.path).path, body)
            self._respond(handle)

        def _respond(self, handle) -> None:
            try:
                payload, status = handle(), 200
            except ApiError as exc:
                payload, status = {"error": exc.message}, exc.status
            except Exception as exc:  # noqa: BLE001 (lỗi hạ tầng: trả 500 thay vì làm chết server)
                payload, status = {"error": f"Lỗi nội bộ: {exc}"}, 500
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            sys.stderr.write("api: " + (format % args) + "\n")

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--redis-url", default=os.getenv("REDIS_URL", "redis://localhost:6380/0"))
    parser.add_argument("--hbase-host", default=os.getenv("HBASE_HOST", "localhost"))
    parser.add_argument("--hbase-port", type=int, default=int(os.getenv("HBASE_THRIFT_PORT", "9090")))
    parser.add_argument("--hbase-pool-size", type=int, default=4)
    args = parser.parse_args()

    from redis import Redis

    from common.env import load_env
    from stream.storage.redis_utils import redis_password

    load_env()
    redis_client = Redis.from_url(args.redis_url, password=redis_password(), decode_responses=True)
    try:
        import happybase

        # Tạo pool lúc cần (xem PooledHBaseReader): HBase chưa lên lúc khởi động thì /events trả 503 và tự
        # dùng được khi HBase lên, không phải khởi động lại API.
        store = PooledHBaseReader(factory=lambda: happybase.ConnectionPool(
            args.hbase_pool_size, host=args.hbase_host, port=args.hbase_port, autoconnect=False))
    except Exception as exc:  # noqa: BLE001
        print(f"Không dùng được HBase ({exc}); /events sẽ trả 503.")
        store = None
    gold = None
    gold_rec = None
    try:
        from batch.gold.catalog import Settings
        from batch.gold.delta_recommendations import DeltaRecommendationStore
        from batch.gold.parquet import GoldStore

        gold = GoldStore(Settings.from_env())
        gold_rec = DeltaRecommendationStore(Settings.for_als_recommendations())
    except (ImportError, ValueError) as exc:
        print(f"Gold API chưa sẵn sàng ({type(exc).__name__})", file=sys.stderr)
    reader = AnalyticsReader(redis_client, store, gold_store=gold, gold_rec_store=gold_rec)
    reader.users.refresh()  # quét sẵn danh sách user để UI mở lần đầu không phải chờ
    server = ThreadingHTTPServer((args.host, args.port), make_handler(reader))
    print(f"API nghe ở http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    from batch.gold.api import main as serve_gold

    serve_gold()
