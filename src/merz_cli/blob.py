import datetime

from azure.storage.blob import BlobServiceClient

FILE_PATTERN = "Device Incentive Compensation IN PROCESS".lower()


def get_container(conn_str: str):
    service = BlobServiceClient.from_connection_string(conn_str)
    return service.get_container_client("tma-merz-container")


def get_capital_blobs(container):
    blob_list = container.list_blobs()
    return [b for b in blob_list if FILE_PATTERN in b.name.lower()]


def latest_capital_blob(blob_list):
    latest_blob = None
    dt = datetime.datetime(1900, 1, 1, tzinfo=datetime.UTC)
    for b in blob_list:
        if b.last_modified > dt:
            latest_blob = b
            dt = b.last_modified

    return latest_blob


def get_latest_capital_blob(container):
    blob_list = container.list_blobs()
    capital_blobs = [b for b in blob_list if FILE_PATTERN in b.name.lower()]
    latest_blob = latest_capital_blob(capital_blobs)
    return latest_blob

