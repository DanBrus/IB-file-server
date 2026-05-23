#!/usr/bin/env python3
from __future__ import annotations

import os
import sys
from typing import List, Tuple

import requests


BASE_URL = os.environ.get("FILESERVER_URL", "http://127.0.0.1:8081").rstrip("/")
UPLOAD_URL = f"{BASE_URL}/res"
CLEAR_URL = f"{BASE_URL}/res/clear-unused"
META_BATCH_URL = f"{BASE_URL}/res/meta/batch"
META_URL = f"{BASE_URL}/res/meta"


# --- tiny PNG fixtures (different bytes => different sha256 => different id) ---
# 1x1 PNGs (valid). These are small and enough for hashing/dedup tests.
PNG_RED = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDAT\x08\xd7c\xf8\xcf"
    b"\xc0\x00\x00\x03\x01\x01\x00\xc9\xfe\x92\xef\x00\x00\x00\x00IEND\xaeB`\x82"
)

PNG_GREEN = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDAT\x08\xd7c\xf8\xcf"
    b"\x80\x00\x00\x03\x01\x01\x00\x06\x1b\xd3u\x00\x00\x00\x00IEND\xaeB`\x82"
)

PNG_BLUE = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDAT\x08\xd7c\xf8\x0f"
    b"\x00\x00\x03\x01\x01\x00\xfe\x9d\x1a+\x00\x00\x00\x00IEND\xaeB`\x82"
)


def assert_ok(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


def health() -> None:
    r = requests.get(f"{BASE_URL}/health", timeout=5)
    assert_ok(r.status_code == 200, f"Health failed: {r.status_code} {r.text}")


def upload_image(filename: str, data: bytes) -> str:
    files = {"file": (filename, data, "image/png")}
    r = requests.post(UPLOAD_URL, files=files, timeout=15)
    assert_ok(r.status_code == 200, f"Upload failed: {r.status_code} {r.text}")
    j = r.json()
    assert_ok("id" in j, f"Upload response missing id: {j}")
    return j["id"]


def download_image(file_id: str) -> Tuple[int, bytes, requests.Response]:
    r = requests.get(f"{BASE_URL}/res/{file_id}", timeout=15)
    body = r.content if r.status_code == 200 else b""
    return r.status_code, body, r


def clear_unused(keep_ids: List[str]) -> int:
    r = requests.post(CLEAR_URL, json={"keep_ids": keep_ids}, timeout=15)
    assert_ok(r.status_code == 200, f"clear_unused failed: {r.status_code} {r.text}")
    j = r.json()
    assert_ok("removed" in j, f"clear_unused response missing removed: {j}")
    return int(j["removed"])


def get_metadata_batch(ids: List[str]) -> dict:
    r = requests.post(META_BATCH_URL, json={"ids": ids}, timeout=15)
    assert_ok(r.status_code == 200, f"get_metadata_batch failed: {r.status_code} {r.text}")
    j = r.json()
    assert_ok(isinstance(j, dict), f"get_metadata_batch response must be a dict: {j}")
    return j


def update_metadata(file_id: str, metadata: dict) -> dict | None:
    r = requests.post(META_URL, params={"id": file_id}, json=metadata, timeout=15)
    assert_ok(r.status_code == 200, f"update_metadata failed: {r.status_code} {r.text}")
    return r.json()


def wipe_all() -> None:
    clear_unused([])


# ----------------- tests -----------------

def test_1_and_2_single_upload_get_delete() -> None:
    wipe_all()

    file_id = upload_image("one.png", PNG_RED)

    code, body, _ = download_image(file_id)
    assert_ok(code == 200, f"GET after upload should be 200, got {code}")
    assert_ok(body == PNG_RED, "Downloaded content mismatch for single upload")

    removed = clear_unused([])  # delete everything
    assert_ok(removed >= 1, f"Expected at least 1 removed, got {removed}")

    code, _, _ = download_image(file_id)
    assert_ok(code == 404, f"GET after deletion should be 404, got {code}")


def test_2_many_uploads_keep_one() -> None:
    wipe_all()

    ids = [
        upload_image("a.png", PNG_RED),
        upload_image("b.png", PNG_GREEN),
        upload_image("c.png", PNG_BLUE),
    ]

    for i, expected in zip(ids, [PNG_RED, PNG_GREEN, PNG_BLUE]):
        code, body, _ = download_image(i)
        assert_ok(code == 200, f"GET should be 200 for {i}, got {code}")
        assert_ok(body == expected, f"Downloaded content mismatch for {i}")

    keep = ids[1]
    clear_unused([keep])

    code, body, _ = download_image(keep)
    assert_ok(code == 200, f"Kept file should be 200, got {code}")
    assert_ok(body == PNG_GREEN, "Kept file content mismatch")

    for i in [ids[0], ids[2]]:
        code, _, _ = download_image(i)
        assert_ok(code == 404, f"Removed file should be 404 for {i}, got {code}")


def test_3_dedup_same_image_same_id() -> None:
    wipe_all()

    ids = [upload_image("dup.png", PNG_RED) for _ in range(5)]
    first = ids[0]
    assert_ok(all(x == first for x in ids), f"Expected same id for dedup uploads, got {ids}")

    code, body, _ = download_image(first)
    assert_ok(code == 200, f"GET dedup file should be 200, got {code}")
    assert_ok(body == PNG_RED, "Dedup file content mismatch")

    clear_unused([])

    code, _, _ = download_image(first)
    assert_ok(code == 404, f"GET after delete should be 404, got {code}")


def test_4_mixed_uploads_one_reuploaded_keep_one() -> None:
    wipe_all()

    id_a1 = upload_image("a.png", PNG_RED)
    id_b = upload_image("b.png", PNG_GREEN)
    id_c = upload_image("c.png", PNG_BLUE)

    # upload one of them multiple times
    id_a2 = upload_image("a_again.png", PNG_RED)
    id_a3 = upload_image("a_again2.png", PNG_RED)
    assert_ok(id_a1 == id_a2 == id_a3, f"Expected same id for reuploads, got {id_a1}, {id_a2}, {id_a3}")

    # all should be downloadable
    for file_id, expected in [(id_a1, PNG_RED), (id_b, PNG_GREEN), (id_c, PNG_BLUE)]:
        code, body, _ = download_image(file_id)
        assert_ok(code == 200, f"GET should be 200 for {file_id}, got {code}")
        assert_ok(body == expected, f"Content mismatch for {file_id}")

    # keep only the reuploaded one
    clear_unused([id_a1])

    code, body, _ = download_image(id_a1)
    assert_ok(code == 200, f"Kept file should be 200, got {code}")
    assert_ok(body == PNG_RED, "Kept file content mismatch")

    for file_id in [id_b, id_c]:
        code, _, _ = download_image(file_id)
        assert_ok(code == 404, f"Removed file should be 404 for {file_id}, got {code}")


def test_5_metadata_roundtrip_and_clear() -> None:
    wipe_all()

    file_id = upload_image("meta.png", PNG_RED)

    before = get_metadata_batch([file_id, "missing-id"])
    assert_ok(before.get(file_id) is None, f"Expected null metadata before update, got {before}")
    assert_ok(
        before.get("missing-id") is None,
        f"Expected null metadata for missing id, got {before}",
    )

    updated = update_metadata(file_id, {"author": "Alice"})
    assert_ok(updated == {"author": "Alice"}, f"Unexpected metadata update response: {updated}")

    after = get_metadata_batch([file_id])
    assert_ok(
        after.get(file_id) == {"author": "Alice"},
        f"Expected persisted metadata after update, got {after}",
    )

    clear_unused([])

    after_clear = get_metadata_batch([file_id])
    assert_ok(
        after_clear.get(file_id) is None,
        f"Expected metadata to be removed after clear_unused, got {after_clear}",
    )


def test_6_metadata_survives_dedup() -> None:
    wipe_all()

    first_id = upload_image("dup-meta.png", PNG_GREEN)
    update_metadata(first_id, {"author": "Bob"})

    second_id = upload_image("dup-meta-again.png", PNG_GREEN)
    assert_ok(
        first_id == second_id,
        f"Expected same id for dedup upload after metadata update, got {first_id} and {second_id}",
    )

    metadata = get_metadata_batch([second_id])
    assert_ok(
        metadata.get(second_id) == {"author": "Bob"},
        f"Expected metadata to survive dedup upload, got {metadata}",
    )


def main() -> int:

    test_1_and_2_single_upload_get_delete()
    print("OK: test 1+2 (upload/get/delete)")

    test_2_many_uploads_keep_one()
    print("OK: test 2 (many uploads, keep one)")

    test_3_dedup_same_image_same_id()
    print("OK: test 3 (dedup same image -> same id)")

    test_4_mixed_uploads_one_reuploaded_keep_one()
    print("OK: test 4 (mixed + dedup + keep one)")

    test_5_metadata_roundtrip_and_clear()
    print("OK: test 5 (metadata roundtrip + clear)")

    test_6_metadata_survives_dedup()
    print("OK: test 6 (metadata survives dedup)")

    # final cleanup
    wipe_all()
    print("ALL TESTS PASSED")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as e:
        print(f"TEST FAILED: {e}", file=sys.stderr)
        raise
