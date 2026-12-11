import json
import os
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

CATALOG = "http://iceberg:8181"
PROJECT_ID = "00000000-0000-0000-0000-000000000000"
WAREHOUSE = "olist"


def request(path, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = Request(CATALOG + path, data, {"Content-Type": "application/json"})
    with urlopen(req, timeout=30) as response:
        body = response.read()
        return json.loads(body) if body else None


try:
    request("/management/v1/bootstrap", {"accept-terms-of-use": True})
except HTTPError as error:
    if error.code != 400:
        raise
    if json.load(error).get("error", {}).get("type") != "CatalogAlreadyBootstrapped":
        raise

# The REST config route resolves the same warehouse identifier used by Spark.
params = urlencode({"warehouse": WAREHOUSE})
try:
    request(f"/catalog/v1/config?{params}")
except HTTPError as error:
    if error.code != 404:
        raise
    try:
        request("/management/v1/warehouse", {
            "warehouse-name": WAREHOUSE,
            "project-id": PROJECT_ID,
            "storage-profile": {
                "type": "s3",
                "bucket": "warehouse",
                "endpoint": "http://seaweedfs:8333",
                "region": "us-east-1",
                "path-style-access": True,
                "flavor": "s3-compat",
                "sts-enabled": False,
            },
            "storage-credential": {
                "type": "s3",
                "credential-type": "access-key",
                "aws-access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
                "aws-secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            },
        })
    except HTTPError as create_error:
        # Keep the response without echoing request credentials into container logs.
        raise RuntimeError(f"Warehouse creation failed: {create_error.read().decode()}") from create_error
    request(f"/catalog/v1/config?{params}")
