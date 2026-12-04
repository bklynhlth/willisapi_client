import pandas as pd
from tqdm import tqdm
from datetime import datetime
import requests
import mimetypes
import os
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

# The server signs presigned URLs with Content-Types guessed from Python's
# built-in mimetypes table (on Linux), so the client must produce identical
# guesses. A private MimeTypes instance holds only that built-in table —
# the module-level mimetypes.guess_type() on Windows also reads the registry
# (e.g. .csv -> application/vnd.ms-excel, .wav -> audio/wav), which makes the
# PUT's Content-Type differ from the signed one and S3 reject the upload with
# SignatureDoesNotMatch. Also register extensions the built-in table lacks,
# mirroring the server.
_MIME_TYPES = mimetypes.MimeTypes()
_MIME_TYPES.add_type("application/vnd.apache.parquet", ".parquet")

from willisapi_client.timer import measure
from willisapi_client.willisapi_client import WillisapiClient, authorization_header
from willisapi_client.logging_setup import logger as logger
from willisapi_client.services.metadata.utils import (
    MetadataValidation,
    ProcessedMetadataValidation,
    UploadUtils,
    build_retry_session,
    find_files_with_pattern,
    get_last_n_directories,
)
from willisapi_client.services.metadata.archive import (
    archive_metadata_csv,
    finalize_metadata_csv,
)

VALID_SCORE_TYPES = ["rater", "reviewer"]

_NOT_S3 = "not uploaded, the upload link is not an https link on AWS S3"


def _is_s3_url(url) -> bool:
    """Whether ``url`` is an https link on AWS S3, where presigned URLs point."""
    try:
        parts = urlsplit(str(url or ""))
        host = (parts.hostname or "").lower()
    except ValueError:
        return False
    return parts.scheme == "https" and host.endswith(".amazonaws.com")


class _FileSlice:
    """A read-only view of ``length`` bytes of a file from ``offset``.

    ``requests`` streams it with a Content-Length instead of reading the whole
    part into memory, and can rewind it when a retry resends the body.
    """

    def __init__(self, path: str, offset: int, length: int):
        self._file = open(path, "rb")
        self._offset = offset
        self._length = length
        self._position = 0
        self._file.seek(offset)

    def __len__(self):
        return self._length

    def read(self, size: int = -1) -> bytes:
        left = self._length - self._position
        size = left if size is None or size < 0 else min(size, left)
        data = self._file.read(size)
        self._position += len(data)
        return data

    def tell(self) -> int:
        return self._position

    def seek(self, position: int, whence: int = 0) -> int:
        if whence == 1:
            position += self._position
        elif whence == 2:
            position += self._length
        self._position = max(0, min(position, self._length))
        self._file.seek(self._offset + self._position)
        return self._position

    def close(self):
        self._file.close()


def _put_part_to_s3(part: dict):
    """Upload one part of a multipart upload to its presigned URL.

    ``part`` has ``presigned``, ``checksum`` (the part's SHA-256), ``recording``
    (the file's path), ``offset`` and ``length``. The part's checksum is signed
    into the URL, so the headers must carry the same value. ``stop`` is an event
    shared by the file's parts: once one part fails it is set, and the rest are
    skipped, as the API will abort the whole upload anyway. Returns an error
    string if the upload fails, otherwise None.
    """
    stop = part.get("stop")
    if stop is not None and stop.is_set():
        return f"part {part['number']} of {part['recording']}: skipped, an earlier part failed"
    if not _is_s3_url(part["presigned"]):
        if stop is not None:
            stop.set()
        return f"part {part['number']} of {part['recording']}: {_NOT_S3}"
    body = _FileSlice(part["recording"], part["offset"], part["length"])
    try:
        response = build_retry_session().put(
            part["presigned"],
            data=body,
            headers={
                "x-amz-checksum-sha256": part["checksum"],
                "x-amz-sdk-checksum-algorithm": "SHA256",
            },
            timeout=(10, 300),
        )
        if response.status_code != 200:
            if stop is not None:
                stop.set()
            return (
                f"S3 upload failed with status code {response.status_code} "
                f"for part {part['number']} of {part['recording']}: {response.text}"
            )
    except Exception as ex:
        if stop is not None:
            stop.set()
        return f"part {part['number']} of {part['recording']}: {ex}"
    finally:
        body.close()
    return None


def _put_file_to_s3(file_presigned: dict):
    """Upload a single file to its presigned S3 URL.

    Returns an error string if the upload fails, otherwise None. Presigned
    URLs from a single recording are all signed at once and share one expiry
    window, so callers should run these concurrently to fit within it.
    """
    presigned = file_presigned.get("presigned")
    checksum = file_presigned.get("checksum")
    recording = file_presigned.get("recording")
    if not _is_s3_url(presigned):
        return f"{recording}: {_NOT_S3}"
    try:
        content_type, _ = _MIME_TYPES.guess_type(recording)
        if not content_type:
            # Mirror the server's fallback — it signs the presigned URL with
            # this Content-Type when the extension is unknown.
            content_type = "application/octet-stream"
        with open(recording, "rb") as f:
            session = build_retry_session()
            response = session.put(
                presigned,
                data=f,
                headers={
                    "x-amz-checksum-sha256": checksum,
                    "x-amz-sdk-checksum-algorithm": "SHA256",
                    "Content-Type": content_type,
                },
                timeout=(10, 300),
            )
        if response.status_code != 200:
            return (
                f"S3 upload failed with status code {response.status_code} "
                f"for file {recording}: {response.text}"
            )
    except Exception as ex:
        return str(ex)
    return None


def _last_postable_position(df, validate) -> int:
    """Position of the final row that will actually be Posted to the API.

    Rows failing client-side validation are never sent, so the is_last_row
    flag (which triggers the server-side upload-summary notification) must
    ride on the last row that survives it. Returns -1 when no row will post.
    """
    last_pos = -1
    for pos, (_, row) in enumerate(df.iterrows()):
        valid, _ = validate(UploadUtils(row))
        if valid:
            last_pos = pos
    return last_pos


@measure
def upload(api_key: str, csv_path: str, **kwargs):

    force_upload = kwargs.get("force_upload", False)
    csv = MetadataValidation(csv_path=csv_path, force_upload=force_upload)
    if csv.load_and_validate():
        logger.info(f'{datetime.now().strftime("%H:%M:%S")}: csv check passed')
        csv.create_final_csv()

        wc = WillisapiClient(env=kwargs.get("env"))
        url = wc.get_upload_url()
        headers = wc.get_headers()
        headers["Authorization"] = authorization_header(api_key)
        logger.info(f'{datetime.now().strftime("%H:%M:%S")}: beginning upload')

        # Archive the source metadata CSV and open a tracking record.
        archive_record_id = archive_metadata_csv(
            api_key,
            csv_path,
            int(csv.transformed_df.shape[0]),
            upload_type="data",
            env=kwargs.get("env"),
        )
        last_post_pos = _last_postable_position(
            csv.transformed_df, lambda u: u.validate_row()
        )

        results = []
        for pos, (index, row) in enumerate(
            tqdm(csv.transformed_df.iterrows(), total=csv.transformed_df.shape[0])
        ):
            u = UploadUtils(row)
            valid, err = u.validate_row()
            result_row = row.to_dict()
            if valid:
                payload = u.generate_payload(
                    record_id=archive_record_id,
                    is_last_row=(pos == last_post_pos),
                )
                res = u.post(api_key, url, headers, payload)
                if res.get("upload_status") == "Success":
                    result_row["upload_status"] = "Success"
                    result_row["error"] = None

                    # Handle S3 upload if presigned URL is provided
                    presigned = res.get("response", {}).get("presigned")
                    if presigned:
                        try:
                            content_type, _ = _MIME_TYPES.guess_type(
                                payload.get("filename")
                            )
                            if not content_type:
                                content_type = "application/octet-stream"
                            with open(row.file_path, "rb") as f:
                                session = build_retry_session()
                                response = session.put(
                                    presigned,
                                    data=f,
                                    headers={
                                        "x-amz-checksum-sha256": payload.get(
                                            "checksum"
                                        ),
                                        "x-amz-sdk-checksum-algorithm": "SHA256",
                                        "Content-Type": content_type,
                                    },
                                    timeout=(10, 300),
                                )
                            if response.status_code == 200:
                                result_row["upload_status"] = "Success"
                            else:
                                result_row["upload_status"] = "Failed"
                                result_row["error"] = (
                                    f"S3 upload failed with status code {response.status_code}: {response.text}"
                                )
                        except Exception as ex:
                            result_row["upload_status"] = "Failed"
                            result_row["error"] = str(ex)
                    else:
                        result_row["upload_status"] = "Failed"
                        result_row["error"] = (
                            "Collect recording upload URL not received"
                        )
                else:
                    result_row["upload_status"] = "Failed"
                    result_row["error"] = res.get("error")
            else:
                result_row["upload_status"] = "Failed"
                result_row["error"] = f"{err}"
            results.append(result_row)

        successful_rows = sum(1 for r in results if r.get("upload_status") == "Success")
        finalize_metadata_csv(
            api_key,
            archive_record_id,
            "successful",
            successful_rows,
            len(results) - successful_rows,
            env=kwargs.get("env"),
        )

        results_df = pd.DataFrame(results)
        return results_df
    else:
        logger.error(f'{datetime.now().strftime("%H:%M:%S")}: csv check failed')
        logger.error(csv.errors)
        return None


@measure
def processed_upload(api_key: str, csv_path: str, output_path: str, **kwargs):

    score_type = kwargs.get("score_type", "rater")
    if score_type not in VALID_SCORE_TYPES:
        logger.error(
            f"Invalid score_type '{score_type}'. Allowed values: {', '.join(VALID_SCORE_TYPES)}"
        )
        return None

    force_upload = kwargs.get("force_upload", False)
    csv = ProcessedMetadataValidation(
        csv_path=csv_path, force_upload=force_upload, score_type=score_type
    )
    if csv.load_and_validate():
        logger.info(f'{datetime.now().strftime("%H:%M:%S")}: csv check passed')
        csv.create_final_csv()

        wc = WillisapiClient(env=kwargs.get("env"))
        url = wc.get_processed_upload_url()
        headers = wc.get_headers()
        headers["Authorization"] = authorization_header(api_key)
        logger.info(f'{datetime.now().strftime("%H:%M:%S")}: beginning upload')

        # Archive the source processed-data metadata CSV and open a tracking record.
        archive_record_id = archive_metadata_csv(
            api_key,
            csv_path,
            int(csv.transformed_df.shape[0]),
            upload_type="processed_data",
            env=kwargs.get("env"),
        )
        last_post_pos = _last_postable_position(
            csv.transformed_df, lambda u: u.validate_processed_data_row()
        )

        results = []
        # Throttle S3 uploads: pause 3s each time the running total of files
        # sent to S3 crosses another 100, to avoid overwhelming the connection.
        S3_SLEEP_EVERY = 100
        S3_SLEEP_SECONDS = 3
        s3_uploaded_total = 0
        next_sleep_threshold = S3_SLEEP_EVERY
        for pos, (index, row) in enumerate(
            tqdm(csv.transformed_df.iterrows(), total=csv.transformed_df.shape[0])
        ):
            u = UploadUtils(row)
            valid, err = u.validate_processed_data_row()
            result_row = row.to_dict()
            if valid:
                files = []
                if score_type != "reviewer":
                    recording_val = getattr(row, "recording", None)
                    filename = (
                        os.path.basename(recording_val).split(".")[0]
                        if recording_val
                        else None
                    )
                    for file in (
                        find_files_with_pattern(output_path, filename)
                        if filename
                        else []
                    ):
                        key, error = get_last_n_directories(file, n=2)
                        if error:
                            continue
                        checksum = u.calculate_file_checksum(file)
                        files.append(
                            {
                                "index": index,
                                "recording": file,
                                "key": key,
                                "checksum": checksum,
                            }
                        )
                payload = u.generate_processed_payload(
                    files,
                    score_type=score_type,
                    record_id=archive_record_id,
                    is_last_row=(pos == last_post_pos),
                )
                res = u.post(api_key, url, headers, payload)
                if res.get("upload_status") == "Success":
                    result_row["upload_status"] = "Success"
                    result_row["error"] = None

                    # Upload every file for this recording concurrently. All
                    # presigned URLs in this response share one short expiry
                    # window, so uploading them sequentially risks the later
                    # files expiring (403). A thread pool sized to the CPU
                    # count keeps them within the window (I/O-bound work).
                    # Only files this row sent are opened, looked up by the
                    # path the server echoes back, never opened from the reply.
                    sent = {f["recording"]: f for f in files}
                    files_to_upload = []
                    s3_errors = []
                    for item in res.get("response") or []:
                        own = (
                            sent.get(item.get("recording"))
                            if isinstance(item, dict)
                            else None
                        )
                        if own is None:
                            s3_errors.append(
                                "The server named a file this row didn't send; "
                                "it was not uploaded."
                            )
                            continue
                        files_to_upload.append(
                            {
                                "presigned": item.get("presigned"),
                                "checksum": own["checksum"],
                                "recording": own["recording"],
                            }
                        )
                    if files_to_upload:
                        max_workers = min(len(files_to_upload), os.cpu_count() or 1)
                        with ThreadPoolExecutor(max_workers=max_workers) as executor:
                            for error in executor.map(_put_file_to_s3, files_to_upload):
                                if error:
                                    s3_errors.append(error)
                        # Pause after every 100 files uploaded to S3.
                        s3_uploaded_total += len(files_to_upload)
                        while s3_uploaded_total >= next_sleep_threshold:
                            time.sleep(S3_SLEEP_SECONDS)
                            next_sleep_threshold += S3_SLEEP_EVERY
                    if s3_errors:
                        result_row["upload_status"] = "Failed"
                        result_row["error"] = "\n".join(s3_errors)
                else:
                    result_row["upload_status"] = "Failed"
                    result_row["error"] = res.get("error")
            else:
                result_row["upload_status"] = "Failed"
                result_row["error"] = f"{err}"
            results.append(result_row)

        successful_rows = sum(1 for r in results if r.get("upload_status") == "Success")
        finalize_metadata_csv(
            api_key,
            archive_record_id,
            "successful",
            successful_rows,
            len(results) - successful_rows,
            env=kwargs.get("env"),
        )

        results_df = pd.DataFrame(results)
        return results_df
    else:
        logger.error(f'{datetime.now().strftime("%H:%M:%S")}: csv check failed')
        logger.error(csv.errors)
        return None
