from datetime import datetime

import pytest

from include import ebay_ingest


class FakeS3Client:
    def __init__(self):
        self.buckets = {"test-bucket"}
        self.objects = {}
        self.put_bodies = []
        self.partial_body = None
        self.fail_put = False

    def head_bucket(self, Bucket):
        if Bucket not in self.buckets:
            raise RuntimeError("bucket does not exist")

    def create_bucket(self, **kwargs):
        self.buckets.add(kwargs["Bucket"])

    def put_object(self, Bucket, Key, Body, **kwargs):
        self.put_bodies.append(Body)
        if self.fail_put:
            self.partial_body = Body[: max(1, len(Body) // 2)]
            raise OSError("simulated failure before S3 commits the object")
        self.objects[(Bucket, Key)] = Body


def configure_s3(monkeypatch):
    s3_client = FakeS3Client()
    monkeypatch.setattr(
        ebay_ingest.boto3,
        "client",
        lambda *args, **kwargs: s3_client,
    )
    monkeypatch.setattr(ebay_ingest, "BUCKET_NAME", "test-bucket")
    monkeypatch.setattr(ebay_ingest, "BASE_PREFIX", "bronze/ebay_api")
    return s3_client


def test_uploading_same_date_twice_keeps_one_object_with_same_content(monkeypatch):
    s3_client = configure_s3(monkeypatch)
    sample_data = [{"itemId": "v1|123|0", "scraped_at": "2026-11-30T12:00:00"}]

    first_source_file = ebay_ingest.upload_parquet_partitioned_to_s3(
        sample_data,
        target_date=datetime(2026, 11, 30),
    )
    second_source_file = ebay_ingest.upload_parquet_partitioned_to_s3(
        sample_data,
        target_date=datetime(2026, 11, 30),
    )

    expected_source_file = "year=2026/month=11/day=30/ebay_raw_data.parquet"
    expected_s3_key = f"bronze/ebay_api/{expected_source_file}"
    assert first_source_file == second_source_file == expected_source_file
    assert list(s3_client.objects) == [("test-bucket", expected_s3_key)]
    assert s3_client.put_bodies[0] == s3_client.put_bodies[1]
    assert s3_client.objects[("test-bucket", expected_s3_key)] == s3_client.put_bodies[1]


def test_failed_s3_put_leaves_no_partial_object(monkeypatch):
    s3_client = configure_s3(monkeypatch)
    s3_client.fail_put = True

    with pytest.raises(OSError, match="simulated failure"):
        ebay_ingest.upload_parquet_partitioned_to_s3(
            [{"itemId": "v1|123|0"}],
            target_date=datetime(2026, 11, 30),
        )

    assert s3_client.partial_body
    assert s3_client.objects == {}
