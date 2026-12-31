import pytest
from unittest.mock import MagicMock
from src.application.core.workflow import (
    run_workflow,
    csv_to_json,
    fetch_pipeline_csvs,
    add_data_workflow,
    fetch_add_data_pipeline_csvs,
    add_extra_column_mappings,
    _get_column_mapping,
    getMandatoryFields,
    download_file,
    REQUEST_TIMEOUT_SECONDS,
    _GITHUB_CONFIG_TOKEN_CACHE,
    _github_installation_token,
)
import csv
import hashlib
import os
from pathlib import Path
from urllib.error import HTTPError


def test_get_column_mapping(test_dir, tmp_path):
    dataset = "conservation-area"
    required_fields = ["reference", "geometry"]

    spec_dir = tmp_path / "specification"
    spec_dir.mkdir()
    dataset_field_csv = spec_dir / "dataset-field.csv"
    with open(dataset_field_csv, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["dataset", "field"])
        writer.writeheader()
        writer.writerow({"dataset": dataset, "field": "reference"})
        writer.writerow({"dataset": dataset, "field": "geometry"})
        writer.writerow({"dataset": dataset, "field": "name"})
        writer.writerow({"dataset": "other-dataset", "field": "other-field"})

    col_field_csv = tmp_path / "column-field.csv"
    with open(col_field_csv, "w", newline="") as f:
        writer = csv.DictWriter(
            f, fieldnames=["dataset", "resource", "column", "field"]
        )
        writer.writeheader()
        writer.writerow(
            {
                "dataset": dataset,
                "resource": "abc",
                "column": "RefCode",
                "field": "reference",
            }
        )
        writer.writerow(
            {
                "dataset": dataset,
                "resource": "abc",
                "column": "ExtraCol",
                "field": "extra-field",
            }
        )

    mock_spec = MagicMock(
        dataset_field={
            dataset: ["reference", "geometry", "name"],
            "other-dataset": ["other-field"],
        }
    )
    result = _get_column_mapping(
        str(col_field_csv), dataset, required_fields, mock_spec
    )

    by_field = {entry["field"]: entry for entry in result}

    assert by_field["reference"]["column"] == "RefCode"
    assert by_field["reference"]["mandatory"] is True

    assert by_field["geometry"]["mandatory"] is True
    assert "column" not in by_field["geometry"]

    assert by_field["name"]["mandatory"] is False
    assert "column" not in by_field["name"]

    assert by_field["extra-field"]["column"] == "ExtraCol"
    assert by_field["extra-field"]["mandatory"] is False

    assert "other-field" not in by_field


def test_csv_to_json_with_valid_file(test_dir):
    # Prepare a CSV file
    row1 = {
        "dataset": "conservation-area",
        "column": "documentation-url",
        "field": "documentation-url",
    }
    row2 = {
        "dataset": "article-4-direction",
        "column": "name",
        "field": "name",
    }
    mock_csv = os.path.join(test_dir, "test.csv")
    fieldnames = row1.keys()
    with open(mock_csv, "w") as f:
        dictwriter = csv.DictWriter(f, fieldnames=fieldnames)
        dictwriter.writeheader()
        dictwriter.writerow(row1)
        dictwriter.writerow(row2)

    # Test the function
    json_data = csv_to_json(mock_csv)

    # Assertions
    assert len(json_data) == 2
    assert json_data[0]["dataset"] == "conservation-area"
    assert json_data[1]["field"] == "name"


@pytest.mark.parametrize("encoding", ["utf-8-sig", "utf-16", "utf-32", "cp1252"])
def test_csv_to_json_decodes_header_and_value(tmp_path, encoding):
    path = tmp_path / "places.csv"
    path.write_text("name\nSt John’s Café\n", encoding=encoding)
    assert csv_to_json(path) == [{"name": "St John’s Café"}]


def test_csv_to_json_skips_file_if_encoding_is_unknown(tmp_path, monkeypatch):
    path = tmp_path / "places.csv"
    path.write_bytes(b"name\nLondon\n")
    monkeypatch.setattr(
        "src.application.core.workflow.detect_file_encoding", lambda _: None
    )
    assert csv_to_json(path) == []


def test_get_mandatory_fields_for_selected_dataset(tmp_path):
    mandatory_fields = tmp_path / "mandatory_fields.yaml"
    mandatory_fields.write_text(
        """local-plan:
- local-planning-authorities
minerals-plan:
- minerals-and-waste-planning-authorities
- document-count
waste-plan:
- minerals-and-waste-planning-authorities
- document-count
"""
    )

    assert getMandatoryFields(mandatory_fields, "local-plan") == [
        "local-planning-authorities"
    ]
    assert getMandatoryFields(mandatory_fields, "minerals-plan") == [
        "minerals-and-waste-planning-authorities",
        "document-count",
    ]


def test_get_mandatory_fields_preserves_list_alternatives(tmp_path):
    mandatory_fields = tmp_path / "mandatory_fields.yaml"
    mandatory_fields.write_text(
        """tree:
- reference
-
  - point
  - geometry
-
  - point
  - geometry
"""
    )

    assert getMandatoryFields(mandatory_fields, "tree") == [
        "reference",
        ["point", "geometry"],
    ]


@pytest.mark.parametrize(
    "dataset, geom_type, column_mapping, expected_row, expected_rows_before, expected_rows_after",
    [  # Parameters for test_fetch_pipelines
        (
            "tree",
            "",
            {},
            {
                "dataset": "tree",
                "": "",
                "resource": "",
                "column": "id",
                "field": "reference",
            },
            None,
            None,
        ),
        (  # Parameters for test_fetch_pipelines_for_tree
            "tree",
            "polygon",
            {},
            None,
            [
                {
                    "dataset": "tree",
                    "": "",
                    "resource": "",
                    "column": "id",
                    "field": "reference",
                }
            ],
            [
                {
                    "dataset": "tree",
                    "": "",
                    "resource": "",
                    "column": "id",
                    "field": "reference",
                },
                {
                    "dataset": "tree",
                    "": "",
                    "resource": "",
                    "column": "WKT",
                    "field": "geometry",
                },
            ],
        ),
        (  # Parameters for test_fetch_pipelines_with_column_mapping
            "conservation-area",
            "",
            {"add-date": "entry-date", "WKT": "geometry"},
            None,
            [
                {
                    "dataset": "conservation-area",
                    "": "",
                    "resource": "",
                    "column": "id",
                    "field": "reference",
                }
            ],
            [
                {
                    "dataset": "conservation-area",
                    "": "",
                    "resource": "",
                    "column": "WKT",
                    "field": "geometry",
                },
                {
                    "dataset": "conservation-area",
                    "": "",
                    "resource": "",
                    "column": "add-date",
                    "field": "entry-date",
                },
            ],
        ),
    ],
)
def test_fetch_pipelines(
    mocker,
    mock_directories,
    mock_fetch_pipeline_csvs,
    mock_extract_dataset_field_rows,
    dataset,
    geom_type,
    column_mapping,
    expected_row,
    expected_rows_before,
    expected_rows_after,
):
    request_id = "xyz123"
    collection = "test_collection"
    pipeline_dir = os.path.join(mock_directories.PIPELINE_DIR, dataset, request_id)
    resource = ""

    # Mock fetch_pipeline_csvs
    mock_fetch_pipeline_csvs(dataset, request_id)

    if column_mapping:
        # Mock extract_dataset_field_rows if column mapping is provided (original test 3)
        mock_extract_dataset_field_rows(dataset)

    # Mock downloads (common to all tests)
    mocked_download_file = mocker.patch("src.application.core.workflow.download_file")

    mock_spec = MagicMock(
        dataset_field={dataset: ["entry-date", "geometry", "reference"]}
    )

    # Call the function (common to all tests)
    fetch_pipeline_csvs(
        collection,
        dataset,
        pipeline_dir,
        geom_type,
        column_mapping if column_mapping else {},
        resource,
        mock_spec,
    )

    # Check that download_file was called with the expected URL and file path
    config_url = (
        "https://raw.githubusercontent.com/digital-land/config/refs/heads/main/"
    )
    expected_url = f"{config_url}pipeline/{collection}/column.csv"
    expected_file_path = os.path.join(pipeline_dir, "column.csv")
    mocked_download_file.assert_any_call(expected_url, expected_file_path)
    assert (
        Path(pipeline_dir) / "transform.csv"
    ).exists(), "transform.csv not downloaded"

    if expected_row:  # test_fetch_pipelines
        with open(os.path.join(pipeline_dir, "column.csv"), newline="") as csv_file:
            reader = csv.DictReader(csv_file)
            csv_rows = list(reader)
            assert expected_row in csv_rows

    csv_file_path = os.path.join(pipeline_dir, "column.csv")

    for expected_rows in [expected_rows_before, expected_rows_after]:
        if expected_rows:
            if os.path.exists(csv_file_path):
                with open(csv_file_path, newline="") as csv_file:
                    reader = csv.DictReader(csv_file)
                    csv_rows = list(reader)

                for row in expected_rows:
                    assert row in csv_rows


def test_run_workflow_returns_error_response_when_pipeline_fails(
    monkeypatch, mock_directories
):
    def raise_pipeline_error(*args, **kwargs):
        raise RuntimeError("assign entries failed")

    monkeypatch.setattr(
        "src.application.core.workflow.fetch_pipeline_csvs", lambda *args: {}
    )
    monkeypatch.setattr(
        "src.application.core.workflow.fetch_response_data", raise_pipeline_error
    )
    monkeypatch.setattr("src.application.core.workflow.clean_up", lambda *args: None)

    result = run_workflow(
        "data.csv",
        "request-123",
        "test-collection",
        "test-dataset",
        "test-org",
        "",
        {},
        mock_directories,
    )

    assert result == {
        "message": "An error occurred during workflow processing.",
        "status": 500,
        "exception": "RuntimeError",
    }


def test_add_data_workflow(monkeypatch):
    file_name = "test.csv"
    request_id = "req-001"
    collection = "test-collection"
    dataset = "test-dataset"
    organisation = "test-org"
    url = "http://example.com/url"
    documentation_url = "http://example.com/doc"

    class DummyDirectories:
        PIPELINE_DIR = "/tmp/pipeline"
        COLLECTION_DIR = "/tmp/collection"
        CONVERTED_DIR = "/tmp/converted"
        TRANSFORMED_DIR = "/tmp/transformed"
        SPECIFICATION_DIR = "/tmp/specification"
        CACHE_DIR = "/tmp/cache"
        S3_SPEC = ""

    directories = DummyDirectories()

    pipeline_response = {"status": "success", "data": "test"}
    expected_response = {
        "pipeline-summary": pipeline_response,
        "pipeline-issues": [],
        "endpoint-summary": {"endpoint_summary": "mocked"},
        "source-summary": {"source_summary": "mocked"},
        "converted-csv": [],
        "transformed-csv": [],
    }

    monkeypatch.setattr(
        "src.application.core.workflow.load_specification", lambda d: MagicMock()
    )
    monkeypatch.setattr(
        "src.application.core.workflow.resource_from_path", lambda path: "resource-hash"
    )
    monkeypatch.setattr(
        "src.application.core.workflow.fetch_add_data_pipeline_csvs",
        lambda col, pdir, **kwargs: True,
    )
    monkeypatch.setattr(
        "src.application.core.workflow.fetch_add_data_collection_csvs",
        lambda col, cdir, **kwargs: True,
    )
    monkeypatch.setattr(
        "src.application.core.workflow.fetch_add_data_response",
        lambda *args, **kwargs: pipeline_response,
    )
    monkeypatch.setattr(
        "src.application.core.workflow.validate_endpoint",
        lambda *args, **kwargs: {"endpoint_summary": "mocked"},
    )
    monkeypatch.setattr(
        "src.application.core.workflow.validate_source",
        lambda *args, **kwargs: {"source_summary": "mocked"},
    )

    result = add_data_workflow(
        file_name,
        request_id,
        collection,
        dataset,
        organisation,
        url,
        documentation_url,
        directories,
    )

    assert result == expected_response


@pytest.mark.parametrize("owner", [None, "local-authority:MAN"])
def test_add_data_workflow_calls(monkeypatch, owner):
    file_name = "test.csv"
    request_id = "req-002"
    collection = "test-collection"
    dataset = "test-dataset"
    organisation = "test-org"
    url = "http://example.com/url"
    documentation_url = "http://example.com/doc"

    class DummyDirectories:
        PIPELINE_DIR = "/tmp/pipeline"
        COLLECTION_DIR = "/tmp/collection"
        CONVERTED_DIR = "/tmp/converted"
        TRANSFORMED_DIR = "/tmp/transformed"
        SPECIFICATION_DIR = "/tmp/specification"
        CACHE_DIR = "/tmp/cache"
        S3_SPEC = ""

    directories = DummyDirectories()
    mock_spec = MagicMock()

    called = {}

    def fake_fetch_add_data_pipeline_csvs(col, pdir, **_):
        called["fetch_add_data_pipeline_csvs"] = (col, pdir)
        return True

    def fake_fetch_add_data_collection_csvs(col, cdir, **_):
        called["fetch_add_data_collection_csvs"] = (col, cdir)
        return True

    def fake_fetch_add_data_response(
        dataset,
        organisation_provider,
        pipeline_dir,
        input_dir,
        output_path,
        specification,
        cache_dir,
        endpoint,
        converted_path=None,
        excluded_references=None,
        selected_redirects=None,
        authoritative_organisation=None,
        detect_duplicates=True,
    ):
        called["fetch_add_data_response"] = {
            "dataset": dataset,
            "organisation": organisation_provider,
            "pipeline_dir": pipeline_dir,
            "input_dir": input_dir,
            "output_path": output_path,
            "specification": specification,
            "cache_dir": cache_dir,
            "endpoint": endpoint,
            "excluded_references": excluded_references,
            "selected_redirects": selected_redirects,
            "authoritative_organisation": authoritative_organisation,
        }
        return {"result": "ok"}

    monkeypatch.setattr(
        "src.application.core.workflow.load_specification", lambda d: mock_spec
    )
    monkeypatch.setattr(
        "src.application.core.workflow.fetch_add_data_pipeline_csvs",
        fake_fetch_add_data_pipeline_csvs,
    )
    monkeypatch.setattr(
        "src.application.core.workflow.fetch_add_data_collection_csvs",
        fake_fetch_add_data_collection_csvs,
    )
    monkeypatch.setattr(
        "src.application.core.workflow.fetch_add_data_response",
        fake_fetch_add_data_response,
    )

    add_data_workflow(
        file_name,
        request_id,
        collection,
        dataset,
        organisation,
        url,
        documentation_url,
        directories,
        authoritative_organisation=owner,
    )

    expected_pipeline_dir = os.path.join(
        directories.PIPELINE_DIR, collection, request_id
    )
    expected_input_dir = os.path.join(
        directories.COLLECTION_DIR, "resource", request_id
    )
    expected_output_path = os.path.join(
        directories.TRANSFORMED_DIR, request_id, file_name
    )

    expected_config_dir = os.path.join(directories.COLLECTION_DIR, request_id)
    assert called["fetch_add_data_pipeline_csvs"] == (collection, expected_pipeline_dir)
    assert called["fetch_add_data_collection_csvs"] == (collection, expected_config_dir)
    assert called["fetch_add_data_response"]["dataset"] == dataset
    assert called["fetch_add_data_response"]["organisation"] == organisation
    assert called["fetch_add_data_response"]["pipeline_dir"] == expected_pipeline_dir
    assert called["fetch_add_data_response"]["input_dir"] == expected_input_dir
    assert called["fetch_add_data_response"]["output_path"] == expected_output_path
    assert called["fetch_add_data_response"]["specification"] is mock_spec
    assert called["fetch_add_data_response"]["cache_dir"] == directories.CACHE_DIR
    expected_endpoint_hash = hashlib.sha256(url.encode("utf-8")).hexdigest()
    assert called["fetch_add_data_response"]["endpoint"] == expected_endpoint_hash
    assert called["fetch_add_data_response"]["excluded_references"] is None
    assert called["fetch_add_data_response"]["selected_redirects"] is None
    assert called["fetch_add_data_response"]["authoritative_organisation"] == owner


def test_add_data_workflow_with_resource_endpoints(monkeypatch):
    file_name = "resource-hash"
    request_id = "req-resource"
    collection = "test-collection"
    dataset = "test-dataset"
    organisation = "test-org"

    class DummyDirectories:
        PIPELINE_DIR = "/tmp/pipeline"
        COLLECTION_DIR = "/tmp/collection"
        CONVERTED_DIR = "/tmp/converted"
        TRANSFORMED_DIR = "/tmp/transformed"
        SPECIFICATION_DIR = "/tmp/specification"
        CACHE_DIR = "/tmp/cache"
        S3_SPEC = ""

    directories = DummyDirectories()
    called = {}

    monkeypatch.setattr(
        "src.application.core.workflow.load_specification", lambda d: MagicMock()
    )
    monkeypatch.setattr(
        "src.application.core.workflow.fetch_add_data_pipeline_csvs",
        lambda *a, **kw: True,
    )
    monkeypatch.setattr(
        "src.application.core.workflow.fetch_add_data_collection_csvs",
        lambda *a, **kw: True,
    )

    def fake_fetch_add_data_response(*args, **kwargs):
        called["endpoint"] = kwargs["endpoint"]
        called["detect_duplicates"] = kwargs["detect_duplicates"]
        called["organisation_provider"] = kwargs["organisation_provider"]
        return {"pipeline-issues": [], "result": "ok"}

    monkeypatch.setattr(
        "src.application.core.workflow.fetch_add_data_response",
        fake_fetch_add_data_response,
    )
    monkeypatch.setattr(
        "src.application.core.workflow.validate_endpoint",
        lambda *args, **kwargs: {"endpoint_summary": "mocked"},
    )
    monkeypatch.setattr(
        "src.application.core.workflow.validate_source",
        lambda *args, **kwargs: {"source_summary": "mocked"},
    )
    monkeypatch.setattr("src.application.core.workflow.csv_to_json", lambda *_: [])

    result = add_data_workflow(
        file_name,
        request_id,
        collection,
        dataset,
        organisation,
        "https://example.com/data.csv",
        "https://example.com/docs",
        directories,
        licence="ogl3",
        endpoints=["endpoint-1"],
        detect_duplicates=False,
    )

    assert called["endpoint"] == ["endpoint-1"]
    assert called["detect_duplicates"] is False
    assert called["organisation_provider"] == organisation
    assert result["endpoint-summary"] == {"endpoint_summary": "mocked"}
    assert result["source-summary"] == {"source_summary": "mocked"}


def test_fetch_add_data_pipeline_csvs_from_url(monkeypatch, tmp_path):
    collection = "test-collection"
    pipeline_dir = tmp_path / "pipeline"
    pipeline_dir_str = str(pipeline_dir)
    monkeypatch.setattr(
        "src.application.core.workflow.CONFIG_URL", "http://example.com/config/"
    )

    downloads = []

    def fake_download_file(url, path):
        downloads.append((url, path))
        with open(path, "w") as f:
            f.write("dummy data")

    monkeypatch.setattr(
        "src.application.core.workflow.download_file", fake_download_file
    )

    fetch_add_data_pipeline_csvs(collection, pipeline_dir_str)

    assert os.path.exists(pipeline_dir_str)
    assert any("lookup.csv" in path for url, path in downloads)


def test_fetch_add_data_pipeline_csvs_handles_http_error(monkeypatch, tmp_path):
    collection = "test-collection"
    pipeline_dir = tmp_path / "pipeline"
    pipeline_dir_str = str(pipeline_dir)
    monkeypatch.setattr(
        "src.application.core.workflow.CONFIG_URL", "http://example.com/config/"
    )

    def raise_http_error(url, path):
        raise HTTPError(url, 404, "Not Found", None, None)

    monkeypatch.setattr("src.application.core.workflow.download_file", raise_http_error)

    fetch_add_data_pipeline_csvs(collection, pipeline_dir_str)

    assert os.path.exists(pipeline_dir_str)


def test_fetch_add_data_pipeline_csvs_applies_geom_and_column_mapping(
    monkeypatch, tmp_path
):
    collection = "tree-collection"
    pipeline_dir = tmp_path / "pipeline"
    monkeypatch.setattr(
        "src.application.core.workflow.CONFIG_URL", "http://example.com/config/"
    )

    def fake_download_file(url, path):
        if path.endswith("column.csv"):
            _write_column_csv(
                path,
                [
                    {
                        "dataset": "tree",
                        "resource": "resource-hash",
                        "column": "id",
                        "field": "reference",
                    }
                ],
            )
        else:
            with open(path, "w") as f:
                f.write("dummy data")

    monkeypatch.setattr(
        "src.application.core.workflow.download_file", fake_download_file
    )
    mock_spec = MagicMock(dataset_field={"tree": ["geometry", "reference"]})

    fetch_add_data_pipeline_csvs(
        collection,
        str(pipeline_dir),
        column_mapping={"na": "IGNORE"},
        geom_type="polygon",
        resource="resource-hash",
        dataset="tree",
        specification=mock_spec,
    )

    with open(pipeline_dir / "column.csv", newline="") as f:
        rows = list(csv.DictReader(f))

    assert {
        "dataset": "tree",
        "resource": "resource-hash",
        "column": "WKT",
        "field": "geometry",
    } in rows


def test_download_file_does_not_add_auth_without_github_env(monkeypatch, tmp_path):
    destination = tmp_path / "column.csv"
    requests = []
    for env_name in (
        "GITHUB_APP_ID",
        "GITHUB_APP_INSTALLATION_ID",
        "GITHUB_APP_PRIVATE_KEY",
    ):
        monkeypatch.delenv(env_name, raising=False)

    class FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_value, traceback):
            return False

        def read(self):
            return b"dummy data"

    def fake_urlopen(request, timeout=None):
        requests.append((request, timeout))
        return FakeResponse()

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)

    download_file(
        "https://raw.githubusercontent.com/digital-land/config/refs/heads/main/test.csv",
        str(destination),
    )

    request, timeout = requests[0]
    assert request.get_header("Authorization") is None
    assert timeout == REQUEST_TIMEOUT_SECONDS
    assert destination.read_text() == "dummy data"


def test_download_file_adds_github_app_token_for_github_download(monkeypatch, tmp_path):
    destination = tmp_path / "column.csv"
    requests = []

    class FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_value, traceback):
            return False

        def read(self):
            return b"dummy data"

    def fake_urlopen(request, timeout=None):
        requests.append((request, timeout))
        return FakeResponse()

    monkeypatch.setenv("GITHUB_APP_ID", "123")
    monkeypatch.setenv("GITHUB_APP_INSTALLATION_ID", "456")
    monkeypatch.setenv("GITHUB_APP_PRIVATE_KEY", "base64-private-key")
    monkeypatch.setattr(
        "src.application.core.workflow._github_installation_token",
        lambda credentials: "installation-token",
    )
    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)

    download_file(
        "https://raw.githubusercontent.com/digital-land/PublishExamples/main/test.csv",
        str(destination),
    )

    request, timeout = requests[0]
    assert request.get_header("Authorization") == "Bearer installation-token"
    # Sent only to this URL, not to wherever a redirect points.
    assert "Authorization" not in request.headers
    assert timeout == REQUEST_TIMEOUT_SECONDS
    assert destination.read_text() == "dummy data"


def test_download_file_does_not_add_token_for_non_github_download(
    monkeypatch, tmp_path
):
    destination = tmp_path / "column.csv"
    requests = []

    class FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_value, traceback):
            return False

        def read(self):
            return b"dummy data"

    def fake_urlopen(request, timeout=None):
        requests.append((request, timeout))
        return FakeResponse()

    def fail_if_called(credentials):
        raise AssertionError("Token should only be requested for GitHub downloads")

    monkeypatch.setenv("GITHUB_APP_ID", "123")
    monkeypatch.setenv("GITHUB_APP_INSTALLATION_ID", "456")
    monkeypatch.setenv("GITHUB_APP_PRIVATE_KEY", "base64-private-key")
    monkeypatch.setattr(
        "src.application.core.workflow._github_installation_token",
        fail_if_called,
    )
    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)

    download_file(
        "https://www.easthants.gov.uk/sites/default/files/2026-04/tree-preservation-zone_0.csv",
        str(destination),
    )

    request, timeout = requests[0]
    assert request.get_header("Authorization") is None
    assert timeout == REQUEST_TIMEOUT_SECONDS
    assert destination.read_text() == "dummy data"


def test_github_installation_token_uses_timeout(monkeypatch):
    requests = []
    original_cache = _GITHUB_CONFIG_TOKEN_CACHE.copy()

    class FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_value, traceback):
            return False

        def read(self):
            return (
                b'{"token": "installation-token", "expires_at": "2099-01-01T00:00:00Z"}'
            )

    def fake_urlopen(request, timeout=None):
        requests.append((request, timeout))
        return FakeResponse()

    monkeypatch.setattr(
        "src.application.core.workflow._github_config_jwt",
        lambda app_id, private_key: "app-jwt",
    )
    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)

    try:
        _GITHUB_CONFIG_TOKEN_CACHE["token"] = None
        _GITHUB_CONFIG_TOKEN_CACHE["expires_at"] = 0

        token = _github_installation_token(
            {
                "app_id": "123",
                "installation_id": "456",
                "private_key": "private-key",
            }
        )

        request, timeout = requests[0]
        assert token == "installation-token"
        assert request.full_url.endswith("/app/installations/456/access_tokens")
        assert timeout == REQUEST_TIMEOUT_SECONDS
    finally:
        _GITHUB_CONFIG_TOKEN_CACHE.clear()
        _GITHUB_CONFIG_TOKEN_CACHE.update(original_cache)


COLUMN_CSV_FIELDNAMES = ["dataset", "resource", "column", "field"]


def _write_column_csv(path, rows=None):
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMN_CSV_FIELDNAMES)
        writer.writeheader()
        for row in rows or []:
            writer.writerow(row)


def test_add_extra_column_mappings_ignore_field_not_in_not_mapped(tmp_path):
    """IGNORE field should be written to column.csv but not flagged as not_mapped."""
    column_csv = tmp_path / "column.csv"
    spec_dir = tmp_path / "spec"
    spec_dir.mkdir()
    dataset_field_csv = spec_dir / "dataset-field.csv"
    with open(dataset_field_csv, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["dataset", "field"])
        writer.writeheader()
        writer.writerow({"dataset": "test-dataset", "field": "name"})
    _write_column_csv(column_csv)

    mock_spec = MagicMock(dataset_field={"test-dataset": ["name"]})
    not_mapped = add_extra_column_mappings(
        str(column_csv),
        {"MyColumn": "IGNORE"},
        "test-dataset",
        "resource-hash",
        mock_spec,
    )

    assert "IGNORE" not in not_mapped
    with open(column_csv, newline="") as f:
        rows = list(csv.DictReader(f))
    assert any(r["field"] == "IGNORE" for r in rows)


def test_add_extra_column_mappings_mix_valid_ignore_invalid(tmp_path):
    """Only invalid fields flagged; IGNORE and valid fields written to CSV."""
    column_csv = tmp_path / "column.csv"
    spec_dir = tmp_path / "spec"
    spec_dir.mkdir()
    dataset_field_csv = spec_dir / "dataset-field.csv"
    with open(dataset_field_csv, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["dataset", "field"])
        writer.writeheader()
        writer.writerow({"dataset": "test-dataset", "field": "name"})
    _write_column_csv(column_csv)

    mock_spec = MagicMock(dataset_field={"test-dataset": ["name"]})
    not_mapped = add_extra_column_mappings(
        str(column_csv),
        {"ColA": "name", "ColB": "IGNORE", "ColC": "nonexistent-field"},
        "test-dataset",
        "resource-hash",
        mock_spec,
    )

    assert not_mapped == ["nonexistent-field"]


def test_add_extra_column_mappings_ignore_with_no_filtered_rows(tmp_path):
    """When filtered_rows is None (spec dir missing), IGNORE field causes no crash."""
    column_csv = tmp_path / "column.csv"
    _write_column_csv(column_csv)
    empty_spec_dir = tmp_path / "spec"
    empty_spec_dir.mkdir()

    mock_spec = MagicMock(dataset_field={})
    not_mapped = add_extra_column_mappings(
        str(column_csv),
        {"MyColumn": "IGNORE"},
        "test-dataset",
        "resource-hash",
        mock_spec,
    )

    assert not_mapped == []


@pytest.mark.parametrize(
    "url",
    ["file:///proc/self/environ", "FILE:///etc/passwd", "ftp://example.org/x.csv"],
)
def test_download_file_refuses_non_http_urls(monkeypatch, tmp_path, url):
    def fail_urlopen(*args, **kwargs):
        raise AssertionError("urlopen must not be called")

    monkeypatch.setattr("urllib.request.urlopen", fail_urlopen)
    destination = tmp_path / "out.csv"
    with pytest.raises(ValueError, match="Only http and https"):
        download_file(url, str(destination))
    assert not destination.exists()


def test_download_file_does_not_send_github_token_after_a_redirect(
    monkeypatch, tmp_path
):
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    received = {}

    class Target(BaseHTTPRequestHandler):
        def do_GET(self):
            received["authorization"] = self.headers.get("Authorization")
            self.send_response(200)
            self.send_header("Content-Length", "4")
            self.end_headers()
            self.wfile.write(b"data")

        def log_message(self, *args):
            pass

    target = HTTPServer(("127.0.0.1", 0), Target)

    class Redirect(BaseHTTPRequestHandler):
        def do_GET(self):
            received["first_authorization"] = self.headers.get("Authorization")
            self.send_response(302)
            self.send_header(
                "Location", f"http://127.0.0.1:{target.server_port}/elsewhere.csv"
            )
            self.end_headers()

        def log_message(self, *args):
            pass

    redirect = HTTPServer(("127.0.0.1", 0), Redirect)
    for server in (target, redirect):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(
        "src.application.core.workflow._download_headers",
        lambda url: {"Authorization": "Bearer installation-token"},
    )
    destination = tmp_path / "column.csv"
    try:
        download_file(
            f"http://127.0.0.1:{redirect.server_port}/column.csv", str(destination)
        )
    finally:
        for server in (target, redirect):
            server.shutdown()
            server.server_close()

    assert received["first_authorization"] == "Bearer installation-token"
    assert received["authorization"] is None
    assert destination.read_text() == "data"
