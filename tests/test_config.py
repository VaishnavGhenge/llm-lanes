import pytest
from pydantic import ValidationError

from gateway.config import Config, load_config

URL = {"base_url": "http://x/v1"}


def config(providers, *targets):
    return Config(providers=providers, routes={"r": {"try": list(targets)}})


def test_the_shipped_configs_load(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    monkeypatch.setenv("OPENROUTER_API_KEY", "test")
    load_config("gateway.yaml")
    same, different = load_config("gateway.example.yaml").routes["coding"].tiers
    assert [t.provider for t in same] == ["openai", "openrouter"]
    assert [t.provider for t in different] == ["ollama"]


def test_a_model_change_must_be_declared():
    with pytest.raises(ValidationError, match="different_model"):
        config({"a": URL}, {"provider": "a", "model": "big"}, {"provider": "a", "model": "small"})


def test_an_unknown_provider_is_refused():
    with pytest.raises(ValidationError, match="unknown provider b"):
        config({"a": URL}, {"provider": "b", "model": "big"})


def test_a_missing_key_is_refused_at_startup(monkeypatch):
    monkeypatch.delenv("NO_SUCH_KEY", raising=False)
    with pytest.raises(ValidationError, match="NO_SUCH_KEY is not set"):
        config({"a": {**URL, "api_key_env": "NO_SUCH_KEY"}}, {"provider": "a", "model": "big"})


def test_only_providers_with_a_key_send_one(monkeypatch):
    monkeypatch.setenv("SOME_KEY", "secret")
    providers = config({"a": URL}, {"provider": "a", "model": "m"}).providers
    keyed = config({"a": {**URL, "api_key_env": "SOME_KEY"}}, {"provider": "a", "model": "m"})
    assert "Authorization" not in providers["a"].headers()
    assert keyed.providers["a"].headers()["Authorization"] == "Bearer secret"
