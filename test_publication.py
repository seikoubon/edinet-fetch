import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from botocore.exceptions import ClientError, ReadTimeoutError

from download import download_history
from storage import Remote, RetryableSnapshotError, SnapshotError


def failure(status, code):
    return ClientError(
        {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "PutObject",
    )


class PublicationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.s3 = Mock()
        self.remote = Remote(temp.name, bucket="test", client=self.s3)
        self.s3.get_object.return_value = {"ETag": "old", "Body": io.BytesIO(b"old")}
        self.wait = self.enterContext(patch("storage.time.sleep"))

    def test_retry_preserves_snapshot_and_condition(self):
        self.s3.put_object.side_effect = [failure(503, "SlowDown"), {"ETag": "new"}]
        self.assertEqual(self.remote.publish_latest(b"new", "old"), "new")
        calls = self.s3.put_object.call_args_list
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(calls[1].kwargs["IfMatch"], "old")

    def test_lost_response_does_not_publish_twice(self):
        self.s3.put_object.side_effect = ReadTimeoutError(endpoint_url="test")
        self.s3.get_object.return_value = {"ETag": "new", "Body": io.BytesIO(b"new")}
        self.assertEqual(self.remote.publish_latest(b"new", "old"), "new")
        self.s3.put_object.assert_called_once()

    def test_competing_writer_requires_fresh_checkpoint(self):
        self.s3.put_object.side_effect = failure(412, "PreconditionFailed")
        self.s3.get_object.return_value = {"ETag": "other", "Body": io.BytesIO(b"other")}
        with self.assertRaisesRegex(RetryableSnapshotError, "latest changed"):
            self.remote.publish_latest(b"new", "old")
        self.s3.put_object.assert_called_once()

    def test_permission_failure_is_not_retried(self):
        self.s3.put_object.side_effect = failure(403, "AccessDenied")
        with self.assertRaisesRegex(SnapshotError, "403 AccessDenied") as raised:
            self.remote.publish_latest(b"new", "old")
        self.assertNotIsInstance(raised.exception, RetryableSnapshotError)
        self.s3.get_object.assert_not_called()

    def test_repeated_transient_failure_returns_to_batch_loop(self):
        self.s3.put_object.side_effect = failure(503, "SlowDown")
        self.s3.get_object.side_effect = lambda **_: {"ETag": "old", "Body": io.BytesIO(b"old")}
        with self.assertRaisesRegex(RetryableSnapshotError, "503 SlowDown"):
            self.remote.publish_latest(b"new", "old")
        self.assertEqual(self.s3.put_object.call_count, 4)


class ResumeTests(unittest.TestCase):
    def test_long_run_reopens_checkpoint_and_continues(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "output"
            with patch.dict(os.environ, GITHUB_OUTPUT=str(output)), patch(
                "download.download_batch",
                side_effect=[RetryableSnapshotError("conflict"), (100, 0, 0, False), (0, 0, 0, False)],
            ) as batch, patch("download.time.time", return_value=1000), patch("download.time.sleep") as wait:
                self.assertEqual(download_history(100, 1, 8, until=1600), 0)
            self.assertEqual(batch.call_count, 3)
            wait.assert_called_once_with(5)
            self.assertEqual(output.read_text().strip(), "exhausted=true")

    def test_unresolved_error_at_deadline_is_reported(self):
        with patch("download.download_batch", side_effect=RetryableSnapshotError("conflict")), patch(
            "download.time.time", side_effect=[1000, 1001, 1002, 1003, 1010]
        ), patch("download.time.sleep") as wait:
            with self.assertRaisesRegex(RetryableSnapshotError, "conflict"):
                download_history(100, 1, 8, until=1065)
            self.assertEqual([call.args[0] for call in wait.call_args_list], [4, 2])


if __name__ == "__main__":
    unittest.main()
