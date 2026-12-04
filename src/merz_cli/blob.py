import datetime

from azure.storage.blob import BlobServiceClient

DEFAULT_CONTAINER = "tma-merz-container"
FILE_PATTERN = "Device Incentive Compensation IN PROCESS".lower()


def get_container(conn_str: str, container_name: str = DEFAULT_CONTAINER):
    service = BlobServiceClient.from_connection_string(conn_str)
    return service.get_container_client(container_name)


def get_capital_blobs(container, file_pattern: str = FILE_PATTERN):
    pattern = file_pattern.lower()
    blob_list = container.list_blobs()
    return [b for b in blob_list if pattern in b.name.lower()]


def latest_capital_blob(blob_list):
    latest_blob = None
    dt = datetime.datetime(1900, 1, 1, tzinfo=datetime.UTC)
    for b in blob_list:
        if b.last_modified > dt:
            latest_blob = b
            dt = b.last_modified

    return latest_blob


def get_latest_capital_blob(container, file_pattern: str = FILE_PATTERN):
    capital_blobs = get_capital_blobs(container, file_pattern=file_pattern)
    latest_blob = latest_capital_blob(capital_blobs)
    return latest_blob

