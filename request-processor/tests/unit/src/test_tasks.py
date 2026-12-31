import datetime
import database
import pytest
from src import tasks
from src.tasks import save_response_to_db, check_dataurl, _fetch_resource
from request_model import models, schemas
from unittest.mock import MagicMock
from application.exceptions.customExceptions import CustomException


def _use_directories(monkeypatch, directories):
    """Point the worker's directories somewhere else for one test."""
    for name, value in directories.items():
        monkeypatch.setattr(tasks.Directories, name, value)


@pytest.mark.parametrize(
    "test_name, request_type, params, response_data, expected_keys",
    [
        (
            "success_check_file",
            schemas.RequestTypeEnum.check_file,
            schemas.CheckFileParams(
                collection="article-4-direction",
                dataset="article-4-direction-area",
                original_filename="article-direction-area.csv",
                uploaded_filename="492f15d8-45e4-427e-bde0-f60d69889f40",
            ),
            {
                "transformed-csv": [
                    {"field": "datasets", "value": "local-plan"},
                    {"field": "datasets", "value": "minerals-plan;waste-plan"},
                ],
                "converted-csv": [
                    {"column1": "value1", "column2": "value2"},
                    {"column1": "value3", "column2": "value4"},
                ],
                "issue-log": [
                    {"entry-number": "1", "issue": "Issue 1"},
                    {"entry-number": "2", "issue": "Issue 2"},
                ],
            },
            ["task-log", "column-mapping", "datasets-in-resource"],
        ),
        (
            "exception_check_url",
            schemas.RequestTypeEnum.check_url,
            schemas.CheckUrlParams(
                collection="article-4-direction",
                dataset="article-4-direction-area",
                url="invalidurl.geojson",
            ),
            {"message": "Test message", "status": "404"},
            ["errCode", "errMsg", "errTime", "errType"],
        ),
        (
            "formatted_check_url_error",
            schemas.RequestTypeEnum.check_url,
            schemas.CheckUrlParams(
                collection="local-plan",
                dataset="plan-timetable",
                url="https://example.com/explore",
            ),
            {
                "message": "This link opens a web page, not a data file.",
                "errMsg": "All fetch attempts failed",
                "errCode": None,
                "errType": "User Error",
                "endpointUrl": "https://example.com/explore",
                "fetchStatus": "FAILED",
                "exceptionType": "JSONDecodeError",
                "contentType": "text/html; charset=utf-8",
                "plugin": "arcgis",
            },
            [
                "errMsg",
                "endpointUrl",
                "fetchStatus",
                "exceptionType",
                "contentType",
                "plugin",
            ],
        ),
    ],
)
def test_save_response_to_db(
    db, test_name, request_type, params, response_data, expected_keys
):
    request_model = models.Request(
        type=request_type,
        created=datetime.datetime.now(),
        modified=datetime.datetime.now(),
        status="NEW",
        params=params.model_dump(),
    )
    db_session = database.session_maker()
    with db_session() as session:
        session.add(request_model)
        session.commit()
        session.refresh(request_model)
    request = schemas.Request(
        id=request_model.id,
        type=request_model.type,
        status=request_model.status,
        created=request_model.created,
        modified=request_model.modified,
        params=request_model.params,
        response=None,
    )
    # Call the function
    save_response_to_db(request.id, response_data)

    with db_session() as session:
        # Check if response table has data|| Check if table has error
        response_query = (
            session.query(models.Response)
            .filter_by(request_id=request_model.id)
            .first()
        )
        assert response_query is not None, "Response table should contain data"
        data = (
            response_query.data
            if test_name == "success_check_file"
            else response_query.error
        )

        for key in expected_keys:
            assert key in data, f"{key} should be present in data"

        if test_name == "formatted_check_url_error":
            assert data["errMsg"] == ("This link opens a web page, not a data file.")
            assert data["endpointUrl"] == "https://example.com/explore"
            assert data["exceptionType"] == "JSONDecodeError"
            assert "message" not in data

        if test_name == "success_check_file":
            assert data["datasets-in-resource"] == [
                "local-plan",
                "minerals-plan",
                "waste-plan",
            ]
            # Check if response_details table has details
            response_details_query = (
                session.query(models.ResponseDetails)
                .filter_by(response_id=response_query.id)
                .first()
            )
            assert (
                response_details_query is not None
            ), "ResponseDetails table should contain details"
            detail = response_details_query.detail
            assert "datasets-in-resource" not in detail
            assert "converted_row" in detail, "converted_row should be present in data"
            assert "issue_logs" in detail, "issue_logs should be present in data"
            assert "entry_number" in detail, "entry_number should be present in data"
            assert (
                "transformed_row" in detail
            ), "transformed_row should be present in data"


def test_save_add_data_response_details_matches_integer_issue_entry_numbers(db):
    request_model = models.Request(
        type=schemas.RequestTypeEnum.add_data,
        created=datetime.datetime.now(),
        modified=datetime.datetime.now(),
        status="NEW",
        params=schemas.AddDataParams(
            collection="article-4-direction",
            dataset="article-4-direction-area",
            resource="resource-hash",
        ).model_dump(),
    )
    db_session = database.session_maker()
    with db_session() as session:
        session.add(request_model)
        session.commit()
        session.refresh(request_model)
        request_id = request_model.id

    save_response_to_db(
        request_id,
        {
            "pipeline-summary": {},
            "endpoint-summary": {},
            "source-summary": {},
            "converted-csv": [
                {"reference": "ref-1"},
                {"reference": "ref-2"},
            ],
            "pipeline-issues": [
                {"entry-number": 1, "issue-type": "invalid geometry"},
                {"entry-number": 2, "issue-type": "missing field"},
            ],
            "transformed-csv": [
                {"entry-number": 1, "reference": "ref-1"},
                {"entry-number": 2, "reference": "ref-2"},
            ],
        },
    )

    with db_session() as session:
        response_query = (
            session.query(models.Response).filter_by(request_id=request_id).first()
        )
        details = (
            session.query(models.ResponseDetails)
            .filter_by(response_id=response_query.id)
            .order_by(models.ResponseDetails.id)
            .all()
        )

    assert len(details) == 2
    assert details[0].detail["issue_logs"] == [
        {"entry-number": 1, "issue-type": "invalid geometry"}
    ]
    assert details[1].detail["issue_logs"] == [
        {"entry-number": 2, "issue-type": "missing field"}
    ]


def test_fetch_resource_preserves_html_content_type_case_insensitively(
    monkeypatch, tmp_path
):
    url = "https://example.com/explore"

    class FakeCollector:
        def __init__(self, resource_dir):
            self.resource_dir = resource_dir

        def fetch(self, url, plugin, parameters, refill_todays_logs):
            if plugin is None:
                return tasks.FetchStatus.FAILED, {
                    "endpoint-url": url,
                    "status": "200",
                    "response-headers": {"Content-Type": "text/html; charset=utf-8"},
                }
            return tasks.FetchStatus.FAILED, {
                "endpoint-url": url,
                "exception": "JSONDecodeError",
            }

    monkeypatch.setattr(tasks, "Collector", FakeCollector)

    with pytest.raises(CustomException) as exception:
        _fetch_resource(tmp_path, url)

    assert exception.value.detail == {
        "errCode": None,
        "errType": "User Error",
        "errMsg": "All fetch attempts failed",
        "errMsgDetail": None,
        "errTime": exception.value.detail["errTime"],
        "endpointUrl": url,
        "entryDate": None,
        "fetchStatus": "FAILED",
        "exceptionType": "JSONDecodeError",
        "contentType": "text/html; charset=utf-8",
        "responseHeaders": {"Content-Type": "text/html; charset=utf-8"},
        "plugin": "arcgis",
    }


def test_fetch_resource_tries_next_plugin_after_html_response(monkeypatch, tmp_path):
    url = "https://example.com/arcgis/rest/services/Example/FeatureServer/0"

    class FakeCollector:
        def __init__(self, resource_dir):
            self.resource_dir = resource_dir

        def fetch(self, url, plugin, parameters, refill_todays_logs):
            if plugin is None:
                return tasks.FetchStatus.FAILED, {
                    "endpoint-url": url,
                    "status": "200",
                    "exception": "HTMLResponse",
                }
            (self.resource_dir / "resource-hash").write_text("data")
            return tasks.FetchStatus.OK, {"endpoint-url": url, "status": "200"}

    monkeypatch.setattr(tasks, "Collector", FakeCollector)

    file_name, log = _fetch_resource(tmp_path, url)

    assert file_name == "resource-hash"
    assert log["plugin"] == "arcgis"


def test_download_resource_uses_datastore_url(monkeypatch, tmp_path):
    downloaded = {}

    def fake_download_file(url, destination):
        downloaded["url"] = url
        downloaded["destination"] = destination

    monkeypatch.setattr(tasks, "DATASTORE_URL", "https://example.com/datastore/")
    monkeypatch.setattr(tasks.workflow, "download_file", fake_download_file)

    file_name, log = tasks._download_resource(
        tmp_path, "article-4-direction", "resource hash"
    )

    assert file_name == "resource hash"
    assert downloaded["url"] == (
        "https://example.com/datastore/article-4-direction-collection/"
        "collection/resource/resource%20hash"
    )
    assert downloaded["destination"] == tmp_path / "resource hash"
    assert log["resource-url"] == downloaded["url"]


@pytest.mark.parametrize(
    "authoritative,owner,expected",
    [
        (False, "local-authority:MAN", "local-authority:MAN"),
        (False, None, None),
        (True, "local-authority:MAN", None),
    ],
)
def test_add_data_task_success(monkeypatch, authoritative, owner, expected):
    monkeypatch.setattr(tasks, "_get_response", lambda rid: None)
    monkeypatch.setattr(tasks, "_publish_request_result", lambda result: None)
    request = {
        "id": "req-123",
        "status": "NEW",
        "params": {
            "collection": "col",
            "dataset": "ds",
            "organisation": "org",
            "url": "http://example.com/data.csv",
        },
    }
    directories_dict = {
        "COLLECTION_DIR": "/tmp/collection",
        "PIPELINE_DIR": "/tmp/pipeline",
    }
    _use_directories(monkeypatch, directories_dict)
    request_schema = MagicMock()
    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-123"
    request_schema.params = schemas.AddDataParams(
        collection="col",
        dataset="ds",
        organisation="org",
        url="http://example.com/data.csv",
        authoritative=authoritative,
        authoritative_organisation=owner,
    )

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(tasks, "_fetch_resource", lambda *a, **kw: ("file.csv", {}))
    workflow = MagicMock(return_value={"result": "ok"})
    monkeypatch.setattr(tasks.workflow, "add_data_workflow", workflow)
    monkeypatch.setattr(tasks, "save_response_to_db", lambda *a, **kw: None)
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "COMPLETE"}
    )

    result = tasks.add_data_task(request)

    assert result["id"] == "req-123"
    assert result["status"] == "COMPLETE"
    assert workflow.call_args.args[4] == "org"
    assert workflow.call_args.kwargs["detect_duplicates"] is True
    assert workflow.call_args.kwargs["authoritative_organisation"] == expected


def test_add_data_task_success_with_resource(monkeypatch):
    monkeypatch.setattr(tasks, "_get_response", lambda rid: None)
    monkeypatch.setattr(tasks, "_publish_request_result", lambda result: None)
    request = {
        "id": "req-resource",
        "status": "NEW",
        "params": {
            "collection": "col",
            "dataset": "ds",
            "resource": "resource-hash",
        },
    }
    directories_dict = {
        "COLLECTION_DIR": "/tmp/collection",
        "PIPELINE_DIR": "/tmp/pipeline",
    }
    _use_directories(monkeypatch, directories_dict)
    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-resource"
    request_schema.params = MagicMock()
    request_schema.params.collection = "col"
    request_schema.params.dataset = "ds"
    request_schema.params.organisation = None
    request_schema.params.url = None
    request_schema.params.resource = "resource-hash"
    request_schema.params.documentation_url = None
    request_schema.params.licence = None
    request_schema.params.start_date = None
    request_schema.params.plugin = None
    request_schema.params.geom_type = None
    request_schema.params.column_mapping = None
    request_schema.params.github_branch = None
    request_schema.params.endpoint_parameters = None
    request_schema.params.excluded_references = None
    request_schema.params.selected_redirects = None
    request_schema.params.detect_duplicates = False

    workflow_call = {}

    def fake_add_data_workflow(*args, **kwargs):
        workflow_call["args"] = args
        workflow_call["kwargs"] = kwargs
        return {"result": "ok"}

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(
        tasks, "_download_resource", lambda *a, **kw: ("resource-hash", {})
    )
    monkeypatch.setattr(
        tasks,
        "_get_resource_metadata",
        lambda *a, **kw: {
            "organisation": "org-1",
            "endpoints": ["endpoint-1"],
            "start_date": "2024-01-01",
            "url": "https://example.com/data.csv",
            "documentation_url": "https://example.com/docs",
            "licence": "ogl3",
        },
    )
    monkeypatch.setattr(tasks.workflow, "add_data_workflow", fake_add_data_workflow)
    monkeypatch.setattr(tasks, "save_response_to_db", lambda *a, **kw: None)
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "COMPLETE"}
    )

    result = tasks.add_data_task(request)

    assert result["id"] == "req-resource"
    assert result["status"] == "COMPLETE"
    assert workflow_call["args"][4] == "org-1"
    assert workflow_call["args"][5] == "https://example.com/data.csv"
    assert workflow_call["args"][6] == "https://example.com/docs"
    assert workflow_call["args"][8] == "ogl3"
    assert workflow_call["args"][9] == "2024-01-01"
    assert workflow_call["kwargs"]["endpoints"] == ["endpoint-1"]
    assert workflow_call["kwargs"]["selected_redirects"] is None
    assert workflow_call["kwargs"]["detect_duplicates"] is False


def test_add_data_task_fail(monkeypatch):
    monkeypatch.setattr(tasks, "_get_response", lambda rid: None)
    request = {
        "id": "req-123",
        "status": "NEW",
        "params": {
            "collection": "col",
            "dataset": "ds",
            "organisation": "org",
            "url": "http://example.com/data.csv",
        },
    }
    directories_dict = {
        "COLLECTION_DIR": "/tmp/collection",
        "PIPELINE_DIR": "/tmp/pipeline",
    }
    _use_directories(monkeypatch, directories_dict)
    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-123"
    request_schema.params = MagicMock()
    request_schema.params.collection = "col"
    request_schema.params.dataset = "ds"
    request_schema.params.organisation = "org"
    request_schema.params.url = "http://example.com/data.csv"

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )

    def raise_custom(*a, **kw):
        raise tasks.CustomException({"message": "fail", "status": "404"})

    monkeypatch.setattr(tasks, "_fetch_resource", raise_custom)
    saved = []
    monkeypatch.setattr(
        tasks, "save_response_to_db", lambda rid, data: saved.append((rid, data))
    )
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "FAILED"}
    )

    with pytest.raises(tasks.CustomException):
        tasks.add_data_task(request)

    # The fetch error is saved so the request explains why it failed.
    assert len(saved) == 1
    request_id, error = saved[0]
    assert request_id == "req-123"
    assert error["errCode"] == "404"
    assert error["message"] == (
        "The URL does not exist. Check the URL you've entered is correct "
        "(HTTP 404 error)"
    )


def test_check_dataurl_success(monkeypatch):
    """Test successful execution of check_dataurl task"""
    request = {
        "id": "req-001",
        "status": "NEW",
        "params": {
            "collection": "test-collection",
            "dataset": "test-dataset",
            "url": "http://example.com/data.csv",
            "geom_type": "point",
            "column_mapping": {"col1": "field1"},
            "plugin": None,
        },
    }

    directories_dict = {
        "COLLECTION_DIR": "/tmp/collection",
        "PIPELINE_DIR": "/tmp/pipeline",
        "SPECIFICATION_DIR": "/tmp/specification",
        "CACHE_DIR": "/tmp/cache",
    }
    _use_directories(monkeypatch, directories_dict)

    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-001"
    request_schema.params = MagicMock()
    request_schema.params.collection = "test-collection"
    request_schema.params.dataset = "test-dataset"
    request_schema.params.url = "http://example.com/data.csv"
    request_schema.params.geom_type = "point"
    request_schema.params.column_mapping = {"col1": "field1"}
    request_schema.params.plugin = None

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(
        tasks, "_fetch_resource", lambda *a, **kw: ("test-file.csv", {})
    )
    monkeypatch.setattr(
        tasks.workflow,
        "run_workflow",
        lambda *a, **kw: {
            "converted-csv": [{"col1": "val1"}],
            "issue-log": [],
            "transformed-csv": [{"field1": "val1"}],
        },
    )
    monkeypatch.setattr(tasks, "save_response_to_db", lambda *a, **kw: None)
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "COMPLETE"}
    )

    result = check_dataurl(request)

    assert result["id"] == "req-001"
    assert result["status"] == "COMPLETE"


def test_check_dataurl_with_default_directories(monkeypatch):
    """Test check_dataurl with default directories (None)"""
    request = {
        "id": "req-002",
        "status": "NEW",
        "params": {
            "collection": "test-collection",
            "dataset": "test-dataset",
            "url": "http://example.com/data.csv",
        },
    }

    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-002"
    request_schema.params = MagicMock()
    request_schema.params.collection = "test-collection"
    request_schema.params.dataset = "test-dataset"
    request_schema.params.url = "http://example.com/data.csv"
    request_schema.params.geom_type = ""
    request_schema.params.column_mapping = {}
    request_schema.params.plugin = None

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(
        tasks, "_fetch_resource", lambda *a, **kw: ("test-file.csv", {})
    )
    monkeypatch.setattr(
        tasks.workflow, "run_workflow", lambda *a, **kw: {"result": "ok"}
    )
    monkeypatch.setattr(tasks, "save_response_to_db", lambda *a, **kw: None)
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "COMPLETE"}
    )

    result = check_dataurl(request)

    assert result["id"] == "req-002"
    assert result["status"] == "COMPLETE"


def test_check_dataurl_already_complete(monkeypatch):
    """Test check_dataurl when request status is already COMPLETE"""
    request = {
        "id": "req-003",
        "status": "COMPLETE",
        "params": {
            "collection": "test-collection",
            "dataset": "test-dataset",
            "url": "http://example.com/data.csv",
        },
    }

    request_schema = MagicMock()
    request_schema.status = "COMPLETE"
    request_schema.id = "req-003"
    request_schema.params = MagicMock()

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "COMPLETE"}
    )

    result = check_dataurl(request)

    assert result["id"] == "req-003"
    assert result["status"] == "COMPLETE"


def test_check_dataurl_fetch_resource_fails(monkeypatch):
    """Test check_dataurl when _fetch_resource raises CustomException"""
    request = {
        "id": "req-004",
        "status": "NEW",
        "params": {
            "collection": "test-collection",
            "dataset": "test-dataset",
            "url": "http://example.com/invalid.csv",
        },
    }

    directories_dict = {
        "COLLECTION_DIR": "/tmp/collection",
        "PIPELINE_DIR": "/tmp/pipeline",
    }
    _use_directories(monkeypatch, directories_dict)

    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-004"
    request_schema.params = MagicMock()
    request_schema.params.collection = "test-collection"
    request_schema.params.dataset = "test-dataset"
    request_schema.params.url = "http://example.com/invalid.csv"
    request_schema.params.plugin = None

    def raise_custom_exception(*a, **kw):
        error_detail = {
            "errMsg": "URL fetch failed",
            "errCode": "FetchStatus.FAILED",
            "errType": "FetchError",
            "message": "URL fetch failed",
            "status": "FetchStatus.FAILED",
        }
        raise CustomException(error_detail)

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(tasks, "_fetch_resource", raise_custom_exception)

    save_response_mock = MagicMock()
    monkeypatch.setattr(tasks, "save_response_to_db", save_response_mock)
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "FAILED"}
    )
    monkeypatch.setattr(tasks.monitoring, "record_check_url_user_error", MagicMock())
    monkeypatch.setattr(tasks.utils, "create_user_friendly_error_log", lambda x: x)

    result = check_dataurl(request)

    assert result["id"] == "req-004"
    assert result["status"] == "FAILED"

    assert save_response_mock.called
    args, _ = save_response_mock.call_args
    assert args[0] == "req-004"
    assert args[1]["errMsg"] == "URL fetch failed"


def test_check_dataurl_no_file_fetched(monkeypatch):
    """Test check_dataurl when _fetch_resource returns empty string"""
    request = {
        "id": "req-005",
        "status": "NEW",
        "params": {
            "collection": "test-collection",
            "dataset": "test-dataset",
            "url": "http://example.com/data.csv",
        },
    }

    directories_dict = {
        "COLLECTION_DIR": "/tmp/collection",
        "PIPELINE_DIR": "/tmp/pipeline",
    }
    _use_directories(monkeypatch, directories_dict)

    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-005"
    request_schema.params = MagicMock()
    request_schema.params.collection = "test-collection"
    request_schema.params.dataset = "test-dataset"
    request_schema.params.url = "http://example.com/data.csv"
    request_schema.params.plugin = None

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    # Return None to simulate no file fetched
    monkeypatch.setattr(tasks, "_fetch_resource", lambda *a, **kw: (None, {}))
    monkeypatch.setattr(tasks, "_get_request", lambda rid: {"id": rid, "status": "NEW"})
    monkeypatch.setattr(tasks, "save_response_to_db", MagicMock())
    monkeypatch.setattr(tasks, "clean_up_request_files", MagicMock())

    result = check_dataurl(request)

    assert result["id"] == "req-005"


def test_check_dataurl_with_plugin(monkeypatch):
    """Test check_dataurl with plugin parameter"""
    request = {
        "id": "req-006",
        "status": "NEW",
        "params": {
            "collection": "test-collection",
            "dataset": "test-dataset",
            "url": "http://example.com/arcgis/rest/services",
            "plugin": "arcgis",
        },
    }

    directories_dict = {
        "COLLECTION_DIR": "/tmp/collection",
        "PIPELINE_DIR": "/tmp/pipeline",
    }
    _use_directories(monkeypatch, directories_dict)

    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-006"
    request_schema.params = MagicMock()
    request_schema.params.collection = "test-collection"
    request_schema.params.dataset = "test-dataset"
    request_schema.params.url = "http://example.com/arcgis/rest/services"
    request_schema.params.plugin = "arcgis"
    request_schema.params.geom_type = ""
    request_schema.params.column_mapping = {}

    fetch_calls = []

    def mock_fetch_resource(resource_dir, url, endpoint_parameters=None):
        fetch_calls.append({"url": url})
        return "test-file.csv", {"plugin": "arcgis"}

    save_calls = []

    def mock_save_response(req_id, response):
        save_calls.append(response)

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(tasks, "_fetch_resource", mock_fetch_resource)
    monkeypatch.setattr(
        tasks.workflow, "run_workflow", lambda *a, **kw: {"result": "ok"}
    )
    monkeypatch.setattr(tasks, "save_response_to_db", mock_save_response)
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "COMPLETE"}
    )
    monkeypatch.setattr(
        tasks.monitoring.sentry_sdk.metrics,
        "count",
        lambda *a, **kw: None,
        raising=False,
    )

    result = check_dataurl(request)

    assert result["id"] == "req-006"
    assert len(fetch_calls) == 1
    assert fetch_calls[0]["url"] == "http://example.com/arcgis/rest/services"

    assert len(save_calls) == 1
    assert save_calls[0]["plugin"] == "arcgis"


def test_check_dataurl_without_geom_type_and_column_mapping(monkeypatch):
    """Test check_dataurl without optional geom_type and column_mapping"""
    request = {
        "id": "req-007",
        "status": "NEW",
        "params": {
            "collection": "test-collection",
            "dataset": "test-dataset",
            "url": "http://example.com/data.csv",
        },
    }

    directories_dict = {
        "COLLECTION_DIR": "/tmp/collection",
        "PIPELINE_DIR": "/tmp/pipeline",
    }
    _use_directories(monkeypatch, directories_dict)

    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-007"
    request_schema.params = MagicMock()
    request_schema.params.collection = "test-collection"
    request_schema.params.dataset = "test-dataset"
    request_schema.params.url = "http://example.com/data.csv"
    request_schema.params.plugin = None

    del request_schema.params.geom_type
    del request_schema.params.column_mapping

    workflow_calls = []

    def mock_run_workflow(
        file_name,
        req_id,
        collection,
        dataset,
        org,
        geom_type,
        column_mapping,
        directories,
    ):
        workflow_calls.append(
            {"geom_type": geom_type, "column_mapping": column_mapping}
        )
        return {"result": "ok"}

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(
        tasks, "_fetch_resource", lambda *a, **kw: ("test-file.csv", {})
    )
    monkeypatch.setattr(tasks.workflow, "run_workflow", mock_run_workflow)
    monkeypatch.setattr(tasks, "save_response_to_db", lambda *a, **kw: None)
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "COMPLETE"}
    )

    result = check_dataurl(request)

    assert result["id"] == "req-007"
    assert len(workflow_calls) == 1
    assert workflow_calls[0]["geom_type"] == ""
    assert workflow_calls[0]["column_mapping"] == {}


def test_check_dataurl_workflow_called_with_correct_params(monkeypatch):
    """Test that run_workflow is called with correct parameters"""
    request = {
        "id": "req-009",
        "status": "NEW",
        "params": {
            "collection": "brownfield-land",
            "dataset": "brownfield-land",
            "url": "http://example.com/data.csv",
            "geom_type": "polygon",
            "column_mapping": {"SiteReference": "reference"},
        },
    }

    directories_dict = {
        "COLLECTION_DIR": "/tmp/collection",
        "PIPELINE_DIR": "/tmp/pipeline",
        "SPECIFICATION_DIR": "/tmp/specification",
        "CACHE_DIR": "/tmp/cache",
    }
    _use_directories(monkeypatch, directories_dict)

    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-009"
    request_schema.params = MagicMock()
    request_schema.params.collection = "brownfield-land"
    request_schema.params.dataset = "brownfield-land"
    request_schema.params.url = "http://example.com/data.csv"
    request_schema.params.geom_type = "polygon"
    request_schema.params.column_mapping = {"SiteReference": "reference"}
    request_schema.params.plugin = None

    workflow_calls = []

    def mock_run_workflow(
        file_name,
        req_id,
        collection,
        dataset,
        org,
        geom_type,
        column_mapping,
        directories,
    ):
        workflow_calls.append(
            {
                "file_name": file_name,
                "req_id": req_id,
                "collection": collection,
                "dataset": dataset,
                "org": org,
                "geom_type": geom_type,
                "column_mapping": column_mapping,
            }
        )
        return {"result": "ok"}

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(
        tasks, "_fetch_resource", lambda *a, **kw: ("brownfield-data.csv", {})
    )
    monkeypatch.setattr(tasks.workflow, "run_workflow", mock_run_workflow)
    monkeypatch.setattr(tasks, "save_response_to_db", lambda *a, **kw: None)
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "COMPLETE"}
    )

    check_dataurl(request)

    assert len(workflow_calls) == 1
    assert workflow_calls[0]["file_name"] == "brownfield-data.csv"
    assert workflow_calls[0]["req_id"] == "req-009"
    assert workflow_calls[0]["collection"] == "brownfield-land"
    assert workflow_calls[0]["dataset"] == "brownfield-land"
    assert workflow_calls[0]["org"] == ""
    assert workflow_calls[0]["geom_type"] == "polygon"
    assert workflow_calls[0]["column_mapping"] == {"SiteReference": "reference"}


@pytest.mark.parametrize(
    "fields, expected",
    [
        ([], []),
        ([("dataset", "minerals-plan;waste-plan")], ["minerals-plan", "waste-plan"]),
        (
            [("dataset", "local-plan"), ("datasets", "local-plan;minerals-plan")],
            ["local-plan", "minerals-plan"],
        ),
        ([("datasets", "local-plan")] * 2, ["local-plan"]),
        (
            [("datasets", "local-plan")] * 50
            + [("datasets", "minerals-plan;waste-plan")],
            ["local-plan", "minerals-plan", "waste-plan"],
        ),
        (
            [
                ("datasets", " supplementary-plan; local-plan; "),
                ("datasets", None),
                ("datasets", ""),
                ("prefix", "minerals-plan"),
            ],
            ["supplementary-plan", "local-plan"],
        ),
    ],
)
@pytest.mark.parametrize("separator", [";", ":", ","])
def test_get_datasets_in_resource(fields, expected, separator):
    rows = [
        {"field": field, "value": value.replace(";", separator) if value else value}
        for field, value in fields
    ]
    assert tasks._get_datasets_in_resource(rows) == expected


@pytest.mark.parametrize(
    "exception_type, expected",
    [
        ("ResponseTooLargeError", "larger than 100MB"),
        ("ResponseTooSlowError", "longer than 15 minutes"),
    ],
)
def test_check_dataurl_saves_fetch_limit_message(monkeypatch, exception_type, expected):
    request_schema = MagicMock()
    request_schema.status = "NEW"
    request_schema.id = "req-limit"
    request_schema.params.url = "http://example.com/data.csv"
    request_schema.params.plugin = None

    def refuse(*a, **kw):
        raise tasks._refused_fetch_error({"exception": exception_type})

    monkeypatch.setattr(
        tasks.schemas.Request, "model_validate", lambda r: request_schema
    )
    monkeypatch.setattr(tasks, "_fetch_resource", refuse)
    monkeypatch.setattr(tasks, "count_security_rejection", MagicMock())
    monkeypatch.setattr(tasks.monitoring, "record_check_url_user_error", MagicMock())
    save_response_mock = MagicMock()
    monkeypatch.setattr(tasks, "save_response_to_db", save_response_mock)
    monkeypatch.setattr(
        tasks, "_get_request", lambda rid: {"id": rid, "status": "FAILED"}
    )

    check_dataurl({"id": "req-limit"})

    saved = save_response_mock.call_args.args[1]
    assert saved["exceptionType"] == exception_type
    assert expected in saved["message"]
    assert "try again later" not in saved["message"]
