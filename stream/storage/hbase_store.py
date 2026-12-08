from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from typing import Any

from common.bronze_event import event_username
from common.fact_listen import FACT_LISTEN_FIELDS, to_fact_listen_stream as to_fact_listen
from common.ids import user_key
from stream.common.metadata_common import build_metadata_requests


TABLE_FAMILIES: dict[str, dict[str, dict[str, Any]]] = {
    "music_user_profile": {"profile": {}, "stats": {}, "control": {}},
    "music_scrobble_events": {"event": {}, "ref": {}, "control": {}},
    "fact_listen": {"d": {}},
    "music_track_metadata": {"info": {}, "stats": {}, "tags": {}, "wiki": {}, "control": {}},
    "music_artist_metadata": {"info": {}, "stats": {}, "similar": {}, "tags": {}, "bio": {}, "control": {}},
    "music_album_metadata": {"info": {}, "stats": {}, "tracks": {}, "wiki": {}, "control": {}},
    "music_user_track_stats": {"stats": {}, "control": {}},
    "music_user_artist_stats": {"stats": {}, "control": {}},
    "music_user_album_stats": {"stats": {}, "control": {}},
    "music_user_metrics_realtime": {"window": {}, "metric": {}, "state": {}, "control": {}},
    "music_late_events": {"event": {}, "control": {}},
    "music_metadata_failures": {"request": {}, "error": {}, "control": {}},
}

# Bảng tăng theo thời gian (mỗi lượt nghe / mỗi user-ngày một dòng) có TTL; bảng profile, metadata, stats chỉ
# tăng theo số user/bài nên giữ mãi. Lịch sử dài hạn nằm ở batch (Silver), speed chỉ cần dữ liệu gần đây.
# TTL của HBase tính từ lúc ghi cell (không phải lúc nghe). Mặc định 30 ngày, bằng thời gian giữ khóa theo
# ngày trên Redis; đổi bằng HBASE_EVENT_TTL_DAYS (0 = không TTL).
TTL_TABLES = ("music_scrobble_events", "fact_listen", "music_late_events", "music_user_metrics_realtime")
NO_TTL = 2_147_483_647  # giá trị HBase dùng cho TTL => 'FOREVER'


def event_ttl_seconds() -> int:
    days = int(os.getenv("HBASE_EVENT_TTL_DAYS", "30"))
    return days * 86400 if days > 0 else NO_TTL


def table_families(ttl_seconds: int | None = None) -> dict[str, dict[str, dict[str, Any]]]:
    """TABLE_FAMILIES kèm time_to_live cho các bảng trong TTL_TABLES."""
    ttl = event_ttl_seconds() if ttl_seconds is None else ttl_seconds
    return {
        table: {
            family: ({**options, "time_to_live": ttl} if table in TTL_TABLES and ttl != NO_TTL else dict(options))
            for family, options in families.items()
        }
        for table, families in TABLE_FAMILIES.items()
    }


def ttl_alter_commands(table: str, families: list[str], ttl_seconds: int) -> list[str]:
    """Lệnh hbase shell đổi TTL của bảng đã tồn tại (Thrift/happybase không hỗ trợ alter)."""
    ttl = "'FOREVER'" if ttl_seconds == NO_TTL else str(ttl_seconds)
    return [f"alter '{table}', {{NAME => '{family}', TTL => {ttl}}}" for family in sorted(families)]


def _bytes(value: Any) -> bytes:
    """Chuyển giá trị Python thành bytes để ghi qua HBase Thrift."""
    if isinstance(value, (dict, list)):
        value = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    if value is None:
        value = ""
    return str(value).encode("utf-8")


def _salt(username: str) -> str:
    """Tạo tiền tố phân vùng để hạn chế hotspot theo username."""
    return hashlib.sha256(username.casefold().encode("utf-8")).hexdigest()[:2]


def _iso_played_at(value: str) -> str:
    """event:played_at lưu Unix giây (uts của Last.fm): trả ISO 8601 UTC, cùng định dạng với Redis `recent`."""
    try:
        return datetime.fromtimestamp(int(value), timezone.utc).isoformat()
    except (TypeError, ValueError, OSError, OverflowError):
        return value


def _user_prefix(username: str) -> str:
    """Tiền tố row key theo user: salt#user#, user không phân biệt hoa thường (khớp fact_listen.user_id)."""
    key = user_key(username)
    return f"{_salt(key)}#{key}#"


def event_row_key(event: dict[str, Any]) -> str:
    """Row key của event: salt#user#đảo-thời-gian#event_id (mới nhất trước, ghi lại là idempotent)."""
    date = (event.get("scrobble_event", {}) or {}).get("date", {}) or {}
    uts = int(str(date.get("uts", "0")) or "0")
    reverse_timestamp = 9_999_999_999_999 - (uts * 1000)
    return f"{_user_prefix(event_username(event))}{reverse_timestamp:013d}#{event['event_id']}"


LONG_TEXT_COLUMNS = {"wiki:data", "bio:data", "tracks:data"}


class HBaseStore:
    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        *,
        connection: Any = None,
        store_long_text: bool = False,
        keep_realname: bool = False,
    ) -> None:
        """Mở kết nối HBase Thrift (hoặc dùng connection truyền vào, tiện cho test).

        store_long_text=False: bỏ wiki, bio và danh sách bài của album (văn bản dài, tốn dung lượng
        và chịu giới hạn lưu trữ của điều khoản Last.fm). keep_realname=False: không lưu tên thật.
        """
        self.store_long_text = store_long_text
        self.keep_realname = keep_realname
        if connection is not None:
            self.connection = connection
            return
        try:
            import happybase
        except ImportError as exc:
            raise RuntimeError(
                f"Không thể import happybase hoặc dependency của nó: {exc}. "
                "Hãy chạy: python -m pip install -r requirements.txt"
            ) from exc
        self.connection = happybase.Connection(
            host=host or os.getenv("HBASE_HOST", "localhost"),
            port=port or int(os.getenv("HBASE_THRIFT_PORT", "9090")),
            autoconnect=True,
        )

    def ensure_tables(self) -> list[str]:
        """Tạo bảng mới (kèm TTL) và kiểm tra bảng cũ.

        Bảng cũ thiếu column family thì báo lỗi. Bảng cũ có TTL khác cấu hình thì KHÔNG tự sửa được qua
        Thrift: trả về (và in ra) các lệnh `alter` cần chạy trong hbase shell.
        """
        ttl = event_ttl_seconds()
        wanted = table_families(ttl)
        existing = {name.decode("utf-8") for name in self.connection.tables()}
        alter: list[str] = []
        for table_name, families in wanted.items():
            if table_name not in existing:
                self.connection.create_table(table_name, families)
                continue
            descriptors = self.connection.table(table_name).families() or {}
            actual = {
                (name.decode("utf-8") if isinstance(name, bytes) else str(name)).rstrip(":"): options or {}
                for name, options in (descriptors.items() if isinstance(descriptors, dict) else
                                      ((item, {}) for item in descriptors))
            }
            missing = set(families) - set(actual)
            if missing:
                names = ", ".join(sorted(missing))
                raise RuntimeError(
                    f"Bảng HBase {table_name} thiếu column family: {names}"
                )
            if table_name in TTL_TABLES:
                wrong = [
                    family for family in families
                    if "time_to_live" in actual[family] and int(actual[family]["time_to_live"]) != ttl
                ]
                alter.extend(ttl_alter_commands(table_name, wrong, ttl))
        if alter:
            print("TTL của bảng HBase cũ khác cấu hình; chạy một lần trong container hbase:\n"
                  "  docker exec -i hbase hbase shell -n <<'EOF'\n  " + "\n  ".join(alter) + "\n  EOF", flush=True)
        return alter

    def close(self) -> None:
        """Đóng kết nối HBase Thrift."""
        self.connection.close()

    def _put(self, table_name: str, row_key: str, values: dict[str, Any]) -> None:
        """Mã hóa và ghi một row vào bảng HBase được chỉ định."""
        encoded = {column.encode("utf-8"): _bytes(value) for column, value in values.items()}
        self.connection.table(table_name).put(row_key.encode("utf-8"), encoded)

    def put_scrobble_event(self, event: dict[str, Any]) -> dict[str, str]:
        """Lưu scrobble bằng row key hỗ trợ đọc event mới nhất trước."""
        scrobble = event.get("scrobble_event", {})
        date = scrobble.get("date", {}) or {}
        artist = scrobble.get("artist", {}) or {}
        album = scrobble.get("album", {}) or {}
        username = event_username(event)
        refs = {request["entity_type"]: request["entity_id"] for request in build_metadata_requests(event)}
        row_key = event_row_key(event)
        self._put(
            "music_scrobble_events",
            row_key,
            {
                "event:event_id": event.get("event_id"),
                "event:username": username,
                "event:event_type": event.get("event_type"),
                "event:track_name": scrobble.get("name"),
                "event:track_mbid": scrobble.get("mbid"),
                "event:artist_name": artist.get("name"),
                "event:artist_mbid": artist.get("mbid"),
                "event:album_name": album.get("name"),
                "event:album_mbid": album.get("mbid"),
                "event:loved": scrobble.get("loved"),
                "event:played_at": date.get("uts"),
                "event:date_text": date.get("text"),
                "event:ingested_at": event.get("ingested_at"),
                "event:image": scrobble.get("image", []),
                "event:source": event.get("source"),
                "ref:track_id": refs.get("track", ""),
                "ref:artist_id": refs.get("artist", ""),
                "ref:album_id": refs.get("album", ""),
                "control:schema_version": event.get("schema_version"),
                "control:kafka_partition": event.get("kafka_partition", ""),
                "control:kafka_offset": event.get("kafka_offset", ""),
            },
        )
        return refs

    def put_fact_listen(self, event: dict[str, Any], tags: list[str] | None = None,
                        tag_source: str | None = None, duration_ms: Any = None) -> None:
        """Ghi dòng phẳng fact_listen (cùng tên trường với batch). Bỏ qua event thiếu dữ liệu."""
        try:
            fact = to_fact_listen(event, tags=tags, tag_source=tag_source, duration_ms=duration_ms)
        except ValueError:
            return
        self._put("fact_listen", event_row_key(event),
                  {f"d:{name}": fact[name] for name in FACT_LISTEN_FIELDS})

    def recent_events(self, username: str, limit: int = 20) -> list[dict[str, Any]]:
        """Các scrobble mới nhất của một user (đọc từ HBase, mới nhất trước)."""
        prefix = _user_prefix(username).encode("utf-8")
        rows = self.connection.table("music_scrobble_events").scan(row_prefix=prefix, limit=limit)
        events = []
        for _key, row in rows:
            decoded = {column.decode("utf-8"): value.decode("utf-8") for column, value in row.items()}
            events.append({
                "event_id": decoded.get("event:event_id", ""),
                "played_at": _iso_played_at(decoded.get("event:played_at", "")),
                "track": decoded.get("event:track_name", ""),
                "artist": decoded.get("event:artist_name", ""),
                "album": decoded.get("event:album_name", ""),
                "loved": decoded.get("event:loved", "0") == "1",
            })
        return events

    def metadata_available(self, request: dict[str, Any]) -> bool:
        """Kiểm tra metadata chung và thống kê riêng theo user đã tồn tại."""
        return self._metadata_status(request) == "available"

    def metadata_resolved(self, request: dict[str, Any]) -> bool:
        """Kiểm tra metadata đã có kết quả cuối cùng, kể cả không tìm thấy."""
        return self._metadata_status(request) in {"available", "not_found"}

    def _metadata_status(self, request: dict[str, Any]) -> str:
        """Đọc trạng thái chung của metadata và thống kê theo user."""
        entity_type = request["entity_type"]
        entity_id = request["entity_id"]
        username = request["username"]
        if entity_type == "user":
            row = self.connection.table("music_user_profile").row(user_key(username).encode("utf-8"))
            return row.get(b"control:status", b"").decode("utf-8")
        global_table = f"music_{entity_type}_metadata"
        global_row = self.connection.table(global_table).row(entity_id.encode("utf-8"))
        if not username:  # yêu cầu dùng chung: không có thống kê theo user
            return global_row.get(b"control:status", b"").decode("utf-8")
        stats_key = f"{_user_prefix(username)}{entity_id}".encode("utf-8")
        stats_row = self.connection.table(f"music_user_{entity_type}_stats").row(stats_key)
        global_status = global_row.get(b"control:status", b"").decode("utf-8")
        stats_status = stats_row.get(b"control:status", b"").decode("utf-8")
        return global_status if global_status == stats_status else ""

    def track_duration(self, request: dict[str, Any]) -> str | None:
        """Lấy duration track đã có trong HBase nếu metadata khả dụng."""
        if request.get("entity_type") != "track":
            return None
        row = self.connection.table("music_track_metadata").row(
            str(request["entity_id"]).encode("utf-8"),
            columns=[b"info:duration", b"control:status"],
        )
        if row.get(b"control:status") != b"available":
            return None
        value = row.get(b"info:duration", b"0").decode("utf-8")
        return value if value.isdigit() else "0"

    def put_metadata_result(self, result: dict[str, Any]) -> None:
        """Ghi metadata đã làm giàu vào bảng tương ứng với loại thực thể."""
        request = result["request"]
        entity_type = request["entity_type"]
        entity_id = request["entity_id"]
        username = request["username"]
        metadata = result.get("metadata", {}) or {}
        status = result.get("status", "failed")
        fetched_at = result.get("fetched_at", "")

        if entity_type == "user":
            self._put(
                "music_user_profile",
                user_key(username),
                {
                    "profile:id": metadata.get("id"),
                    "profile:name": metadata.get("name"),
                    "profile:realname": metadata.get("realname") if self.keep_realname else "",
                    "profile:country": metadata.get("country"),
                    "profile:registered": metadata.get("registered", {}),
                    "stats:playcount": metadata.get("playcount"),
                    "stats:artist_count": metadata.get("artist_count"),
                    "stats:track_count": metadata.get("track_count"),
                    "control:source": "lastfm_api",
                    "control:status": status,
                    "control:updated_at": fetched_at,
                },
            )
            return

        name_key = f"{entity_type}_name"
        common = {
            "info:id": entity_id,
            "info:name": request.get(name_key, ""),
            "info:mbid": request.get(f"{entity_type}_mbid", ""),
            "control:source": "lastfm_api",
            "control:status": status,
            "control:updated_at": fetched_at,
        }
        if entity_type == "track":
            common.update(
                {
                    "info:artist_name": request.get("artist_name", ""),
                    "info:duration": metadata.get("duration"),
                    "stats:listeners": metadata.get("listeners"),
                    "stats:playcount": metadata.get("playcount"),
                    "tags:data": metadata.get("toptags", {}).get("tag", []),
                    "wiki:data": metadata.get("wiki", {}),
                }
            )
        elif entity_type == "artist":
            common.update(
                {
                    "similar:data": metadata.get("similar", {}).get("artist", []),
                    "tags:data": metadata.get("tags", {}).get("tag", []),
                    "bio:data": metadata.get("bio", {}),
                }
            )
        elif entity_type == "album":
            common.update(
                {
                    "info:artist_name": request.get("artist_name", ""),
                    "stats:playcount": metadata.get("playcount"),
                    "tracks:data": metadata.get("tracks", {}).get("track", []),
                    "wiki:data": metadata.get("wiki", {}),
                }
            )
        if not self.store_long_text:
            common = {column: value for column, value in common.items() if column not in LONG_TEXT_COLUMNS}
        self._put(f"music_{entity_type}_metadata", entity_id, common)

        if not username:  # metadata dùng chung: không có userplaycount để ghi
            return

        userplaycount = (
            metadata.get("stats", {}).get("userplaycount", "0")
            if entity_type == "artist"
            else metadata.get("userplaycount", "0")
        )
        stats_key = f"{_user_prefix(username)}{entity_id}"
        self._put(
            f"music_user_{entity_type}_stats",
            stats_key,
            {
                "stats:lastfm_userplaycount": userplaycount,
                "control:source": "lastfm_api",
                "control:status": status,
                "control:updated_at": fetched_at,
            },
        )

    def mark_metadata_failed(self, request: dict[str, Any], failed_at: str) -> None:
        """Đánh dấu metadata thất bại ngay trên bảng metadata (không đè dữ liệu đã có nếu từng thành công)."""
        entity_type = request.get("entity_type")
        if entity_type not in {"user", "track", "artist", "album"}:
            return
        if entity_type == "user":
            table, row_key = "music_user_profile", user_key(request.get("username", ""))
        else:
            table, row_key = f"music_{entity_type}_metadata", str(request.get("entity_id", ""))
        if not row_key:
            return
        current = self.connection.table(table).row(row_key.encode("utf-8"), columns=[b"control:status"])
        if current.get(b"control:status") in {b"available", b"not_found"}:
            return
        self._put(table, row_key, {"control:status": "failed", "control:updated_at": failed_at})

    def put_metadata_failure(self, result: dict[str, Any]) -> None:
        """Lưu yêu cầu metadata thất bại để theo dõi hoặc xử lý lại."""
        request = result.get("request", {})
        request_id = str(result.get("request_id", ""))
        row_key = (
            f"{request.get('entity_type', 'unknown')}#"
            f"{request.get('entity_id', request_id)}#{request_id}"
        )
        self._put(
            "music_metadata_failures",
            row_key,
            {
                "request:data": request,
                "error:message": result.get("error", ""),
                "error:retry_count": result.get("retry_count", 0),
                "control:status": result.get("status", "failed"),
                "control:last_failed_at": result.get("failed_at", ""),
            },
        )

    def put_late_event(self, event: dict[str, Any], delay_seconds: int) -> None:
        """Lưu bản sao event đến trễ để kiểm tra nhưng không loại khỏi xử lý."""
        row_key = f"{_user_prefix(str(event.get('user', '')))}{event.get('event_id', '')}"
        self._put(
            "music_late_events",
            row_key,
            {
                "event:data": event,
                "control:delay_seconds": delay_seconds,
                "control:recorded_at": datetime.now(timezone.utc).isoformat(),
                "control:status": "processed",
            },
        )

    def put_user_metrics_realtime(
        self,
        username: str,
        day: str,
        summary: dict[str, Any],
        daily_summary: dict[str, Any],
    ) -> None:
        """Lưu snapshot thống kê Redis hiện tại của user theo ngày."""
        row_key = f"{_user_prefix(username)}{day}"
        self._put(
            "music_user_metrics_realtime",
            row_key,
            {
                "window:username": user_key(username),
                "window:day": day,
                "metric:summary": summary,
                "metric:daily_summary": daily_summary,
                "state:last_event_id": summary.get("last_event_id", ""),
                "state:last_played_at": summary.get("last_played_at", ""),
                "control:source": "redis_realtime",
                "control:updated_at": datetime.now(timezone.utc).isoformat(),
            },
        )
