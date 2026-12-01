"""Tests for the wavespeed.api module."""

import io
import os
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import requests

import wavespeed
from wavespeed.api import Client


class TestClient(unittest.TestCase):
    """Tests for the Client class."""

    def test_init_with_api_key(self):
        """Test client initialization with explicit API key."""
        client = Client(api_key="test-key")
        self.assertEqual(client.api_key, "test-key")
        self.assertEqual(client.base_url, "https://api.wavespeed.ai")

    def test_init_with_custom_base_url(self):
        """Test client initialization with custom base URL."""
        client = Client(api_key="test-key", base_url="https://custom.api.com/")
        self.assertEqual(client.base_url, "https://custom.api.com")

    @patch("wavespeed.api.client.api_config")
    def test_init_from_config(self, mock_config):
        """Test client initialization from config."""
        mock_config.api_key = "config-key"
        mock_config.base_url = "https://api.wavespeed.ai"
        mock_config.connection_timeout = 10.0
        mock_config.max_retries = 0
        mock_config.max_connection_retries = 5
        mock_config.retry_interval = 1.0
        client = Client()
        self.assertEqual(client.api_key, "config-key")

    def test_get_headers_raises_without_api_key(self):
        """Test that _get_headers raises ValueError without API key."""
        client = Client()
        client.api_key = None
        with self.assertRaises(ValueError) as ctx:
            client._get_headers()
        self.assertIn("API key is required", str(ctx.exception))

    def test_get_headers_returns_auth_header(self):
        """Test that _get_headers returns proper authorization header."""
        client = Client(api_key="test-key")
        headers = client._get_headers()
        self.assertEqual(headers["Authorization"], "Bearer test-key")
        self.assertEqual(headers["Content-Type"], "application/json")

    def test_get_headers_includes_client_attribution(self):
        """Test that _get_headers includes channel-attribution headers."""
        client = Client(api_key="test-key")
        headers = client._get_headers()
        self.assertEqual(headers["X-Client-Name"], "wavespeed-python")
        self.assertEqual(headers["X-Client-Version"], wavespeed.__version__)
        self.assertIn(headers["X-Client-OS"], {"linux", "darwin", "windows"})

    def test_client_name_explicit_parameter(self):
        """Test that an explicit client_name overrides the default."""
        client = Client(api_key="test-key", client_name="my-integration")
        headers = client._get_headers()
        self.assertEqual(headers["X-Client-Name"], "my-integration")

    @patch.dict(os.environ, {"WAVESPEED_CLIENT_NAME": "env-channel"})
    def test_client_name_env_overrides_parameter(self):
        """Test that WAVESPEED_CLIENT_NAME takes priority over the parameter."""
        client = Client(api_key="test-key", client_name="my-integration")
        headers = client._get_headers()
        self.assertEqual(headers["X-Client-Name"], "env-channel")

    @patch("wavespeed.api.client.requests.post")
    def test_submit_sends_attribution_headers(self, mock_post):
        """Test that prediction submission sends attribution headers."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_response

        client = Client(api_key="test-key")
        client._submit("wavespeed-ai/z-image/turbo", {"prompt": "test"})

        headers = mock_post.call_args.kwargs["headers"]
        self.assertEqual(headers["X-Client-Name"], "wavespeed-python")
        self.assertEqual(headers["X-Client-Version"], wavespeed.__version__)
        self.assertIn(headers["X-Client-OS"], {"linux", "darwin", "windows"})

    @patch("wavespeed.api.client.requests.post")
    def test_submit_success(self, mock_post):
        """Test successful prediction submission."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_response

        client = Client(api_key="test-key")
        request_id, result = client._submit(
            "wavespeed-ai/z-image/turbo", {"prompt": "test"}
        )

        self.assertEqual(request_id, "req-123")
        self.assertIsNone(result)
        mock_post.assert_called_once()
        call_args = mock_post.call_args
        self.assertIn("wavespeed-ai/z-image/turbo", call_args[0][0])

    @patch("wavespeed.api.client.requests.post")
    def test_submit_failure(self, mock_post):
        """Test prediction submission failure."""
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"
        mock_post.return_value = mock_response

        client = Client(api_key="test-key")
        with self.assertRaises(RuntimeError) as ctx:
            client._submit("wavespeed-ai/z-image/turbo", {"prompt": "test"})
        self.assertIn("HTTP 500", str(ctx.exception))
        mock_post.assert_called_once()

    @patch("wavespeed.api.client.requests.post")
    def test_submit_connection_error_is_not_retried(self, mock_post):
        """An ambiguous disconnect must not create a duplicate task."""
        mock_post.side_effect = requests.exceptions.ConnectionError("disconnected")

        client = Client(api_key="test-key", max_connection_retries=5)
        with self.assertRaises(RuntimeError) as ctx:
            client._submit("wavespeed-ai/z-image/turbo", {"prompt": "test"})

        self.assertIn("will not retry the POST", str(ctx.exception))
        mock_post.assert_called_once()

    @patch("wavespeed.api.client.requests.post")
    def test_task_retries_do_not_repeat_failed_submission(self, mock_post):
        """Task retry configuration must not override POST safety."""
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"
        mock_post.return_value = mock_response

        client = Client(api_key="test-key", max_retries=3)
        with self.assertRaises(RuntimeError):
            client.run("wavespeed-ai/z-image/turbo", {"prompt": "test"})

        mock_post.assert_called_once()

    @staticmethod
    def _response(status_code, payload=None, text=""):
        response = MagicMock()
        response.status_code = status_code
        response.text = text
        response.json.return_value = payload
        return response

    @patch("wavespeed.api.client.time.sleep")
    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_task_retries_do_not_repost_after_poll_retry_exhaustion(
        self, mock_post, mock_get, _mock_sleep
    ):
        """A poll that exhausts its GET retries must not create a second task."""
        mock_post.return_value = self._response(200, {"data": {"id": "req-1"}})
        mock_get.return_value = self._response(502, text="Bad Gateway")

        client = Client(api_key="test-key", max_retries=2, max_connection_retries=1)
        with self.assertRaises(RuntimeError) as ctx:
            client.run("wavespeed-ai/z-image/turbo", {"prompt": "test"})

        self.assertIn("req-1", str(ctx.exception))
        self.assertIn("HTTP 502", str(ctx.exception))
        self.assertEqual(mock_post.call_count, 1)
        self.assertEqual(mock_get.call_count, 2)

        result = client.run_no_throw("wavespeed-ai/z-image/turbo", {"prompt": "test"})
        self.assertEqual(result["task_id"], "req-1")
        self.assertEqual(mock_post.call_count, 2)  # one POST per run, never per poll

    @patch("wavespeed.api.client.time.sleep")
    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_task_retries_do_not_repost_after_wait_timeout(
        self, mock_post, mock_get, _mock_sleep
    ):
        """A client-side wait timeout leaves the task alive and must not re-POST."""
        mock_post.return_value = self._response(200, {"data": {"id": "req-1"}})
        mock_get.return_value = self._response(200, {"data": {"status": "processing"}})

        client = Client(api_key="test-key", max_retries=2)
        with self.assertRaises(TimeoutError) as ctx:
            client.run("wavespeed-ai/z-image/turbo", {"prompt": "test"}, timeout=0)

        self.assertIn("req-1", str(ctx.exception))
        self.assertEqual(mock_post.call_count, 1)

    @patch("wavespeed.api.client.time.sleep")
    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_task_retries_rerun_when_task_reports_failed(
        self, mock_post, mock_get, _mock_sleep
    ):
        """A task that fails with a transient upstream error is re-run when max_retries > 0."""
        mock_post.side_effect = [
            self._response(200, {"data": {"id": "req-1"}}),
            self._response(200, {"data": {"id": "req-2"}}),
        ]
        mock_get.side_effect = [
            self._response(
                200, {"data": {"status": "failed", "error": "HTTP 500 upstream error"}}
            ),
            self._response(200, {"data": {"status": "completed", "outputs": ["url"]}}),
        ]

        client = Client(api_key="test-key", max_retries=1)
        result = client.run("wavespeed-ai/z-image/turbo", {"prompt": "test"})

        self.assertEqual(result, {"outputs": ["url"]})
        self.assertEqual(mock_post.call_count, 2)

    @patch("wavespeed.api.client.time.sleep")
    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_task_retries_do_not_rerun_deterministic_failure(
        self, mock_post, mock_get, _mock_sleep
    ):
        """A task that fails for a non-transient reason is not re-submitted."""
        mock_post.side_effect = [self._response(200, {"data": {"id": "req-1"}})]
        mock_get.side_effect = [
            self._response(
                200, {"data": {"status": "failed", "error": "content policy violation"}}
            ),
        ]

        client = Client(api_key="test-key", max_retries=2)
        with self.assertRaises(RuntimeError):
            client.run("wavespeed-ai/z-image/turbo", {"prompt": "test"})

        self.assertEqual(mock_post.call_count, 1)

    @patch("wavespeed.api.client.requests.get")
    def test_get_result_success(self, mock_get):
        """Test successful result retrieval."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "data": {"status": "completed", "outputs": ["https://example.com/out.png"]}
        }
        mock_get.return_value = mock_response

        client = Client(api_key="test-key")
        result = client._get_result("req-123")

        self.assertEqual(result["data"]["status"], "completed")
        mock_get.assert_called_once()

    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_run_success(self, mock_post, mock_get):
        """Test successful run() call."""
        # Mock submission
        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_post_response

        # Mock result polling
        mock_get_response = MagicMock()
        mock_get_response.status_code = 200
        mock_get_response.json.return_value = {
            "data": {"status": "completed", "outputs": ["https://example.com/out.png"]}
        }
        mock_get.return_value = mock_get_response

        client = Client(api_key="test-key")
        result = client.run("wavespeed-ai/z-image/turbo", {"prompt": "test"})

        self.assertEqual(result["outputs"], ["https://example.com/out.png"])
        self.assertNotIn("details", result)

    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_run_carries_details_when_the_model_returns_them(self, mock_post, mock_get):
        """run() adds the optional details object next to outputs."""
        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_post_response

        details = {"tracks": [{"type": "video"}, {"type": "subtitle"}]}
        mock_get_response = MagicMock()
        mock_get_response.status_code = 200
        mock_get_response.json.return_value = {
            "data": {
                "status": "completed",
                "outputs": ["https://example.com/a.mp4", "https://example.com/a.srt"],
                "details": details,
            }
        }
        mock_get.return_value = mock_get_response

        client = Client(api_key="test-key")
        result = client.run(
            "wavespeed-ai/example", {"video": "https://example.com/in.mp4"}
        )

        self.assertEqual(result["details"], details)

    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_run_failure(self, mock_post, mock_get):
        """Test run() with failed prediction."""
        # Mock submission
        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_post_response

        # Mock failed result
        mock_get_response = MagicMock()
        mock_get_response.status_code = 200
        mock_get_response.json.return_value = {
            "data": {"status": "failed", "error": "Model error"}
        }
        mock_get.return_value = mock_get_response

        client = Client(api_key="test-key")
        with self.assertRaises(RuntimeError) as ctx:
            client.run("wavespeed-ai/z-image/turbo", {"prompt": "test"})
        self.assertIn("Model error", str(ctx.exception))

    @patch("wavespeed.api.client.time.time")
    @patch("wavespeed.api.client.time.sleep")
    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_run_timeout(self, mock_post, mock_get, mock_sleep, mock_time):
        """Test run() with timeout."""
        # Mock submission
        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_post_response

        # Mock pending result
        mock_get_response = MagicMock()
        mock_get_response.status_code = 200
        mock_get_response.json.return_value = {"data": {"status": "pending"}}
        mock_get.return_value = mock_get_response

        # Simulate time passing beyond timeout
        mock_time.side_effect = [0, 0, 5, 10, 15]

        client = Client(api_key="test-key")
        with self.assertRaises(TimeoutError) as ctx:
            client.run("wavespeed-ai/z-image/turbo", {"prompt": "test"}, timeout=10)
        self.assertIn("timed out", str(ctx.exception))

    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_run_sync_mode_timeout_raises_without_fallback(self, mock_post, mock_get):
        """Test sync-mode timeout keeps the task queryable without async fallback."""
        result_url = "https://api.wavespeed.ai/api/v3/predictions/req-timeout/result"
        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {
            "data": {
                "id": "req-timeout",
                "status": "processing",
                "code": 5004,
                "error": (
                    "Sync mode timed out after 90 seconds. The prediction is "
                    "still processing asynchronously."
                ),
            }
        }
        mock_post.return_value = mock_post_response

        client = Client(api_key="test-key")
        with self.assertRaises(RuntimeError) as ctx:
            client.run(
                "wavespeed-ai/z-image/turbo",
                {"prompt": "test"},
                enable_sync_mode=True,
                max_retries=1,
            )

        error = str(ctx.exception)
        self.assertIn("Sync mode timed out", error)
        self.assertIn("req-timeout", error)
        self.assertIn(result_url, error)
        mock_post.assert_called_once()
        mock_get.assert_not_called()


class TestModuleLevelRun(unittest.TestCase):
    """Tests for the module-level run() function."""

    @patch("wavespeed.api.client.api_config")
    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_run_uses_default_client(self, mock_post, mock_get, mock_config):
        """Test that module-level run() uses default client."""
        # Mock config
        mock_config.api_key = "config-key"
        mock_config.base_url = "https://api.wavespeed.ai"
        mock_config.connection_timeout = 10.0
        mock_config.timeout = None
        mock_config.read_timeout = None
        mock_config.read_timeout_get = 30.0
        mock_config.read_timeout_submit = 60.0
        mock_config.read_timeout_upload = 120.0
        mock_config.max_retries = 0
        mock_config.max_connection_retries = 5
        mock_config.retry_interval = 1.0

        # Reset default client
        wavespeed.api._default_client = None

        # Mock submission
        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_post_response

        # Mock result
        mock_get_response = MagicMock()
        mock_get_response.status_code = 200
        mock_get_response.json.return_value = {
            "data": {"status": "completed", "outputs": ["https://example.com/out.png"]}
        }
        mock_get.return_value = mock_get_response

        result = wavespeed.run("wavespeed-ai/z-image/turbo", {"prompt": "test"})
        self.assertEqual(result["outputs"], ["https://example.com/out.png"])


class TestTerminalStatuses(unittest.TestCase):
    """Tests for non-success terminal statuses in the wait loop."""

    def _run_with_status(self, status):
        with patch("wavespeed.api.client.requests.post") as mock_post, patch(
            "wavespeed.api.client.requests.get"
        ) as mock_get:
            mock_post_response = MagicMock()
            mock_post_response.status_code = 200
            mock_post_response.json.return_value = {"data": {"id": "req-123"}}
            mock_post.return_value = mock_post_response

            mock_get_response = MagicMock()
            mock_get_response.status_code = 200
            mock_get_response.json.return_value = {
                "data": {"status": status, "error": f"Task {status} by server"}
            }
            mock_get.return_value = mock_get_response

            client = Client(api_key="test-key")
            client.run("wavespeed-ai/z-image/turbo", {"prompt": "test"})

    def test_cancelled_is_terminal(self):
        """Test that a cancelled status raises with the API's error text."""
        with self.assertRaises(RuntimeError) as ctx:
            self._run_with_status("cancelled")
        self.assertIn("Task cancelled by server", str(ctx.exception))
        self.assertIn("req-123", str(ctx.exception))

    def test_timeout_is_terminal(self):
        """Test that a timeout status raises with the API's error text."""
        with self.assertRaises(RuntimeError) as ctx:
            self._run_with_status("timeout")
        self.assertIn("Task timeout by server", str(ctx.exception))
        self.assertIn("req-123", str(ctx.exception))

    def test_deleted_is_terminal(self):
        """Test that a deleted status raises with the API's error text."""
        with self.assertRaises(RuntimeError) as ctx:
            self._run_with_status("deleted")
        self.assertIn("Task deleted by server", str(ctx.exception))
        self.assertIn("req-123", str(ctx.exception))


class TestRunNoThrow(unittest.TestCase):
    """Tests for Client.run_no_throw and the module-level run_no_throw."""

    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_run_no_throw_success(self, mock_post, mock_get):
        """Test run_no_throw() returns a completed result with outputs."""
        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_post_response

        mock_get_response = MagicMock()
        mock_get_response.status_code = 200
        mock_get_response.json.return_value = {
            "data": {"status": "completed", "outputs": ["https://example.com/out.png"]}
        }
        mock_get.return_value = mock_get_response

        client = Client(api_key="test-key")
        result = client.run_no_throw("wavespeed-ai/z-image/turbo", {"prompt": "test"})

        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["outputs"], ["https://example.com/out.png"])
        self.assertEqual(result["task_id"], "req-123")
        self.assertIsNone(result["error"])

    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_run_no_throw_failure(self, mock_post, mock_get):
        """Test run_no_throw() returns a failed result instead of raising."""
        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_post_response

        mock_get_response = MagicMock()
        mock_get_response.status_code = 200
        mock_get_response.json.return_value = {
            "data": {"status": "failed", "error": "Model error"}
        }
        mock_get.return_value = mock_get_response

        client = Client(api_key="test-key")
        result = client.run_no_throw("wavespeed-ai/z-image/turbo", {"prompt": "test"})

        self.assertEqual(result["status"], "failed")
        self.assertIsNone(result["outputs"])
        self.assertEqual(result["task_id"], "req-123")
        self.assertIn("Model error", result["error"])

    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_run_no_throw_sync_timeout_extracts_task_id(self, mock_post, mock_get):
        """Test sync-mode timeout yields a processing result with the task ID."""
        result_url = "https://api.wavespeed.ai/api/v3/predictions/req-timeout/result"
        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {
            "data": {
                "id": "req-timeout",
                "status": "processing",
                "code": 5004,
                "error": (
                    "Sync mode timed out after 90 seconds. The prediction is "
                    "still processing asynchronously."
                ),
            }
        }
        mock_post.return_value = mock_post_response

        client = Client(api_key="test-key")
        result = client.run_no_throw(
            "wavespeed-ai/z-image/turbo",
            {"prompt": "test"},
            enable_sync_mode=True,
            max_retries=1,
        )

        self.assertEqual(result["status"], "processing")
        self.assertIsNone(result["outputs"])
        self.assertEqual(result["task_id"], "req-timeout")
        self.assertIn("Sync mode timed out", result["error"])
        self.assertIn(result_url, result["error"])
        # No replacement POST and no async fallback GET
        mock_post.assert_called_once()
        mock_get.assert_not_called()

    def test_run_no_throw_submission_error(self):
        """Test run_no_throw() converts submission failures into a result."""
        with patch("wavespeed.api.client.requests.post") as mock_post:
            mock_post_response = MagicMock()
            mock_post_response.status_code = 401
            mock_post_response.text = "Unauthorized"
            mock_post.return_value = mock_post_response

            client = Client(api_key="bad-key")
            result = client.run_no_throw(
                "wavespeed-ai/z-image/turbo", {"prompt": "test"}
            )

        self.assertEqual(result["status"], "failed")
        self.assertIsNone(result["outputs"])
        self.assertEqual(result["task_id"], "unknown")
        self.assertIn("HTTP 401", result["error"])

    @patch("wavespeed.api.client.api_config")
    @patch("wavespeed.api.client.requests.get")
    @patch("wavespeed.api.client.requests.post")
    def test_module_level_run_no_throw(self, mock_post, mock_get, mock_config):
        """Test that module-level run_no_throw() uses the default client."""
        mock_config.api_key = "config-key"
        mock_config.base_url = "https://api.wavespeed.ai"
        mock_config.connection_timeout = 10.0
        mock_config.timeout = None
        mock_config.read_timeout = None
        mock_config.read_timeout_get = 30.0
        mock_config.read_timeout_submit = 60.0
        mock_config.read_timeout_upload = 120.0
        mock_config.max_retries = 0
        mock_config.max_connection_retries = 5
        mock_config.retry_interval = 1.0

        wavespeed.api._default_client = None

        mock_post_response = MagicMock()
        mock_post_response.status_code = 200
        mock_post_response.json.return_value = {"data": {"id": "req-123"}}
        mock_post.return_value = mock_post_response

        mock_get_response = MagicMock()
        mock_get_response.status_code = 200
        mock_get_response.json.return_value = {
            "data": {"status": "completed", "outputs": ["https://example.com/out.png"]}
        }
        mock_get.return_value = mock_get_response

        result = wavespeed.run_no_throw("wavespeed-ai/z-image/turbo", {"prompt": "x"})
        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["outputs"], ["https://example.com/out.png"])
        self.assertEqual(result["task_id"], "req-123")


class TestUpload(unittest.TestCase):
    """Tests for the upload functionality."""

    @patch("wavespeed.api.client.requests.put")
    @patch("wavespeed.api.client.requests.post")
    def test_upload_file_path(self, mock_post, mock_put):
        """Test uploading a file by path."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "code": 200,
            "message": "success",
            "data": {
                "type": "image",
                "download_url": "https://example.com/uploaded.png",
                "filename": "test.png",
                "size": 1024,
                "upload": {
                    "method": "PUT",
                    "url": "https://storage.example.com/upload",
                    "headers": {"Content-Type": "image/png"},
                },
            },
        }
        mock_post.return_value = mock_response
        mock_put.return_value.status_code = 200

        # Create a temporary file
        with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as f:
            f.write(b"fake image data")
            temp_path = f.name

        try:
            client = Client(api_key="test-key")
            url = client.upload(temp_path)

            self.assertEqual(url, "https://example.com/uploaded.png")
            mock_post.assert_called_once()
            ticket_payload = mock_post.call_args.kwargs["json"]
            self.assertEqual(ticket_payload["size"], len(b"fake image data"))
            self.assertEqual(ticket_payload["content_type"], "image/png")
            mock_put.assert_called_once()
            self.assertNotIn("Authorization", mock_put.call_args.kwargs["headers"])
        finally:
            os.unlink(temp_path)

    @patch("wavespeed.api.client.requests.put")
    @patch("wavespeed.api.client.requests.post")
    def test_upload_file_object(self, mock_post, mock_put):
        """Test uploading a file-like object."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "code": 200,
            "message": "success",
            "data": {
                "type": "image",
                "download_url": "https://example.com/uploaded.png",
                "filename": "upload",
                "size": 1024,
                "upload": {
                    "method": "PUT",
                    "url": "https://storage.example.com/upload",
                    "headers": {"If-None-Match": "*"},
                },
            },
        }
        mock_post.return_value = mock_response
        mock_put.return_value.status_code = 200

        client = Client(api_key="test-key")
        file_obj = io.BytesIO(b"fake image data")
        url = client.upload(file_obj)

        self.assertEqual(url, "https://example.com/uploaded.png")
        mock_post.assert_called_once()
        self.assertEqual(
            mock_post.call_args.kwargs["json"]["size"], len(b"fake image data")
        )
        mock_put.assert_called_once()

    def test_upload_file_not_found(self):
        """Test uploading a non-existent file."""
        client = Client(api_key="test-key")
        with self.assertRaises(FileNotFoundError):
            client.upload("/nonexistent/path/to/file.png")

    @patch("wavespeed.api.client.requests.post")
    def test_upload_oversize_stream_raises(self, mock_post):
        """A non-seekable stream over the limit fails before any request."""

        class Pipe:
            name = "clip.mp4"

            def read(self, n):
                return bytes(n)

        client = Client(api_key="test-key")
        with self.assertRaises(ValueError) as ctx:
            client.upload(Pipe())
        self.assertIn("200 MB", str(ctx.exception))
        mock_post.assert_not_called()

    def test_upload_raises_without_api_key(self):
        """Test that upload raises ValueError without API key."""
        client = Client()
        client.api_key = None
        with self.assertRaises(ValueError) as ctx:
            client.upload("/some/file.png")
        self.assertIn("API key is required", str(ctx.exception))

    @patch("wavespeed.api.client.requests.post")
    def test_upload_http_error(self, mock_post):
        """Test upload with HTTP error."""
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"
        mock_post.return_value = mock_response

        with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as f:
            f.write(b"fake image data")
            temp_path = f.name

        try:
            client = Client(api_key="test-key")
            with self.assertRaises(RuntimeError) as ctx:
                client.upload(temp_path)
            self.assertIn("HTTP 500", str(ctx.exception))
        finally:
            os.unlink(temp_path)

    @patch("wavespeed.api.client.requests.post")
    def test_upload_api_error(self, mock_post):
        """Test upload with API error response."""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "code": 500,
            "message": "Upload failed: invalid file type",
        }
        mock_post.return_value = mock_response

        with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as f:
            f.write(b"fake image data")
            temp_path = f.name

        try:
            client = Client(api_key="test-key")
            with self.assertRaises(RuntimeError) as ctx:
                client.upload(temp_path)
            self.assertIn("invalid file type", str(ctx.exception))
        finally:
            os.unlink(temp_path)


@unittest.skipUnless(
    os.environ.get("WAVESPEED_API_KEY"),
    "WAVESPEED_API_KEY environment variable not set",
)
class TestRealAPI(unittest.TestCase):
    """Integration tests that call the real WaveSpeed API."""

    def test_run_real_api(self):
        """Test a real API call to wavespeed-ai/z-image/turbo."""
        # Reset default client to pick up env var
        wavespeed.api._default_client = None

        output = wavespeed.run(
            "wavespeed-ai/z-image/turbo",
            {"prompt": "A simple red circle on white background"},
        )

        self.assertIn("outputs", output)
        self.assertIsInstance(output["outputs"], list)
        self.assertGreater(len(output["outputs"]), 0)
        # Output should be a URL
        self.assertTrue(output["outputs"][0].startswith("http"))

    def test_upload_real_api(self):
        """Test a real file upload to WaveSpeed."""
        # Reset default client to pick up env var
        wavespeed.api._default_client = None

        # Create a minimal valid PNG file (1x1 red pixel)
        png_data = (
            b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01"
            b"\x00\x00\x00\x01\x08\x02\x00\x00\x00\x90wS\xde\x00\x00"
            b"\x00\x0cIDATx\x9cc\xf8\xcf\xc0\x00\x00\x00\x03\x00\x01"
            b"\x00\x05\xfe\xd4\x00\x00\x00\x00IEND\xaeB`\x82"
        )
        with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as f:
            f.write(png_data)
            temp_path = f.name

        try:
            url = wavespeed.upload(temp_path)
            self.assertIsInstance(url, str)
            self.assertTrue(url.startswith("http"))
        finally:
            os.unlink(temp_path)


if __name__ == "__main__":
    unittest.main()


def test_get_result_public_method_delegates(monkeypatch):
    """Client.get_result is public API and mirrors the internal fetch."""
    client = Client(api_key="test-key")
    seen = {}

    def fake_get_result(request_id, timeout=None):
        seen["request_id"] = request_id
        seen["timeout"] = timeout
        return {
            "code": 200,
            "data": {"id": request_id, "status": "completed", "outputs": ["u"]},
        }

    monkeypatch.setattr(client, "_get_result", fake_get_result)
    out = client.get_result("pred-123", timeout=5.0)
    assert seen == {"request_id": "pred-123", "timeout": 5.0}
    assert out["data"]["status"] == "completed"


def test_module_level_get_result_is_exported():
    """wavespeed.get_result exists so callers need not touch private methods."""
    import wavespeed

    assert callable(wavespeed.get_result)
    assert "get_result" in wavespeed.__all__
