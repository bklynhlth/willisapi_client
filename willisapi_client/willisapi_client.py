import setuptools
import math


def clean_api_key(key: str) -> str:
    """``key`` without surrounding whitespace (e.g. a key file's newline).

    A control character left inside would make ``requests`` fail with an error
    that quotes the whole key, so it is refused with a message that doesn't.
    """
    key = (key or "").strip()
    if any(ord(c) < 0x20 or ord(c) == 0x7F for c in key):
        from willisapi_client.exceptions import WillisException

        raise WillisException("400", "Invalid API key format.")
    return key


def redact_key(text, key: str) -> str:
    """``text`` as a string, with ``key`` masked so errors can be logged."""
    text = str(text)
    key = (key or "").strip()
    return text.replace(key, "***") if key else text


def authorization_header(key: str) -> str:
    """The ``Authorization`` value for ``key``.

    An API key is a JWT (three dot-separated parts, starting ``eyJ``) and is sent
    as ``ApiKey <key>``; anything else is a personal access token, sent as
    ``token <key>``.
    """
    key = clean_api_key(key)
    parts = key.split(".")
    if len(parts) == 3 and key.startswith("eyJ"):
        return f"ApiKey {key}"
    return f"token {key}"


def get_client_version():
    try:
        cv = float(setuptools.version.metadata.version("willisapi_client"))
    except Exception as e:
        cv = 1.0
    return cv


class WillisapiClient:
    def __init__(self, *args, **kwargs) -> None:
        self.client_version = get_client_version()
        self.api_version = math.floor(self.client_version)
        self.api_uri = "api.willis.health"
        self.env = kwargs["env"] if "env" in kwargs else None

    def get_api_host(self):
        if self.env:
            return f"api.{self.env}.willis.health"
        return self.api_uri

    def get_base_url(self):
        return f"https://{self.get_api_host()}/v{self.api_version}/"

    def get_base_v2_url(self):
        return f"https://{self.get_api_host()}/api/v2/"

    def get_diarize_remaining_calls_url(self):
        return self.get_base_url() + "willis-diarize-call-remaining"

    def get_diarize(self):
        return self.get_base_url() + "diarize"

    def get_upload_url(self):
        return self.get_base_v2_url() + "metadata/upload"

    def get_processed_upload_url(self):
        return self.get_base_v2_url() + "metadata/processed-data/upload"

    def get_coa_upload_url(self):
        return self.get_base_v2_url() + "metadata/coa-upload"

    def get_coa_upload_confirm_url(self, record_id):
        return self.get_coa_upload_url() + f"/{record_id}"

    def get_csv_archive_url(self):
        return self.get_base_v2_url() + "metadata/csv-archive"

    def get_csv_archive_finalize_url(self, record_id):
        return self.get_csv_archive_url() + f"/{record_id}"

    def get_api_key_refresh_url(self):
        return self.get_base_v2_url() + "auth/api-keys/refresh"

    def get_headers(self):
        return {"Content-Type": "application/json", "Accept": "application/json"}
