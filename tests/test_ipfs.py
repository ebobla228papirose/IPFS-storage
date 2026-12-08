import os
import subprocess
import sys
import time
import httpx
import pytest

# Подменяем БД на SQLite в памяти для изолированных юнит-тестов без поднятого Postgres
os.environ["DATABASE_URL"] = "sqlite:///:memory:"
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../ipfs-node")))

from main import assemble_chunks, compute_cid, split_into_chunks


# --- 1. Юнит-тесты ---
def test_split_into_chunks():
    data = b"a" * 150
    chunks = split_into_chunks(data, chunk_size=64)
    assert len(chunks) == 3
    assert len(chunks[0]) == 64
    assert len(chunks[1]) == 64
    assert len(chunks[2]) == 22


def test_compute_cid():
    data1 = b"hello ipfs"
    data2 = b"hello ipfs!"
    cid1 = compute_cid(data1)
    cid2 = compute_cid(data2)
    assert len(cid1) == 64  # SHA-256 hex
    assert cid1 == compute_cid(b"hello ipfs")
    assert cid1 != cid2


def test_assemble_chunks():
    original = b"Test content for assembling chunks back into a file."
    chunks = split_into_chunks(original, chunk_size=10)
    assembled = assemble_chunks(chunks)
    assert assembled == original


# --- 2. Интеграционный тест репликации ---
@pytest.mark.integration
def test_replication_with_node_failure():
    node1_url = "http://localhost:8001"
    node2_url = "http://localhost:8002"
    original_content = b"Secret decentralized data! " * 5000  # ~130 КБ (несколько чанков)

    try:
        # 1. Загружаем файл на ноду 1
        with httpx.Client(timeout=10.0) as client:
            files = {"file": ("test_rep.bin", original_content, "application/octet-stream")}
            upload_resp = client.put(f"{node1_url}/files", files=files)
            assert upload_resp.status_code == 200
            cid = upload_resp.json()["cid"]

            # Даём 1 секунду на фоновую репликацию
            time.sleep(1.0)

        # 2. Останавливаем ноду 1
        subprocess.run(["docker", "stop", "ipfs-node-1"], check=True)

        # 3. Скачиваем файл по CID с ноды 2
        with httpx.Client(timeout=10.0) as client:
            download_resp = client.get(f"{node2_url}/files/{cid}")
            assert download_resp.status_code == 200
            assert download_resp.content == original_content

    finally:
        # Возвращаем ноду 1 в строй после теста
        subprocess.run(["docker", "start", "ipfs-node-1"], check=False)
