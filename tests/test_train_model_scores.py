from stream.tools.train_model_scores import default_redis_url


def test_default_redis_url_prefers_speed_redis_url(monkeypatch):
    monkeypatch.setenv("SPEED_REDIS_URL", "redis://khac:1234/2")
    assert default_redis_url() == "redis://khac:1234/2"


def test_default_redis_url_follows_bind_ip_and_port(monkeypatch):
    monkeypatch.delenv("SPEED_REDIS_URL", raising=False)
    monkeypatch.setenv("REDIS_SPEED_BIND_IP", "100.1.2.3")
    monkeypatch.setenv("REDIS_SPEED_HOST_PORT", "6390")
    assert default_redis_url() == "redis://100.1.2.3:6390/0"


def test_default_redis_url_wildcard_bind_means_localhost(monkeypatch):
    monkeypatch.delenv("SPEED_REDIS_URL", raising=False)
    monkeypatch.setenv("REDIS_SPEED_BIND_IP", "0.0.0.0")
    monkeypatch.delenv("REDIS_SPEED_HOST_PORT", raising=False)
    assert default_redis_url() == "redis://localhost:6380/0"
