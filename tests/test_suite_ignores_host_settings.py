"""The suite tests the code's defaults on any machine (26 Dec 2026): a service that loads `.env` when imported changes nothing here."""
import os

from dotenv import load_dotenv


def test_a_settings_file_does_not_reach_the_tests(tmp_path) -> None:
    settings = tmp_path / ".env"
    settings.write_text("SENTINEL_HOST_ONLY_SETTING=1\n", encoding="utf-8")
    assert load_dotenv(settings, override=True) is False
    assert "SENTINEL_HOST_ONLY_SETTING" not in os.environ
