"""Shared S3/MinIO client helper for reading/writing Parquet and JSON manifests."""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

import boto3
from botocore.config import Config

from ingestion.config import MinIOConfig

logger = logging.getLogger(__name__)


def build_s3_client(cfg: MinIOConfig):
    """Create a boto3 S3 client configured for MinIO path-style addressing.

    TODO(security): In production, configure HTTPS/TLS on MinIO and set verify=<ca_bundle>.
    """
    return boto3.client(
        "s3",
        endpoint_url=cfg.endpoint_url,
        aws_access_key_id=cfg.access_key,
        aws_secret_access_key=cfg.secret_key,
        region_name=cfg.region,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=15,
            read_timeout=60,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def put_bytes(
    s3_client,
    *,
    bucket: str,
    key: str,
    payload: bytes,
    content_type: str = "application/octet-stream",
    metadata: dict[str, str] | None = None,
) -> str:
    """Upload raw bytes to MinIO and return the SHA-256 hex digest."""
    sha256 = hashlib.sha256(payload).hexdigest()
    extra_meta = {"sha256": sha256}
    if metadata:
        extra_meta.update({str(k): str(v) for k, v in metadata.items()})

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=payload,
        ContentType=content_type,
        Metadata=extra_meta,
    )
    logger.info("Uploaded s3://%s/%s (%d bytes, sha256=%s)", bucket, key, len(payload), sha256[:12])
    return sha256


def put_json(s3_client, *, bucket: str, key: str, document: dict[str, Any]) -> str:
    """Serialize a dictionary as UTF-8 JSON and upload to MinIO."""
    payload = json.dumps(document, indent=2, sort_keys=True, default=str).encode("utf-8")
    return put_bytes(
        s3_client,
        bucket=bucket,
        key=key,
        payload=payload,
        content_type="application/json",
    )


def get_bytes(s3_client, *, bucket: str, key: str) -> bytes:
    """Download an object from MinIO as bytes."""
    response = s3_client.get_object(Bucket=bucket, Key=key)
    data = response["Body"].read()
    logger.info("Downloaded s3://%s/%s (%d bytes)", bucket, key, len(data))
    return data
