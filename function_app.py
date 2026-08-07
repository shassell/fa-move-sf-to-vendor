import io
import logging
import os
import gzip
import pandas as pd
import httpx
import azure.functions as func
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

app = func.FunctionApp()

# Target API behind Trustgrid Appliance (Routed via Azure VNet)
TARGET_API_URL = os.getenv("TRUSTGRID_TARGET_API_URL",
                           "https://10.200.1.50/api/v1/ingest")
CHUNK_SIZE = 1000  # Number of rows per POST request payload
CONCURRENCY_LIMIT = 5  # Limit active network connections over Trustgrid tunnel


@app.blob_trigger(
    arg_name="myblob",
    path="export/{name}",
    connection="AzureWebJobsStorage"
)
async def stream_snowflake_blob_to_api(myblob: func.InputStream):
    logging.info(f"Processing blob: {myblob.name} ({myblob.length} bytes)")

    # Read Gzip stream from Blob Storage directly into memory buffer
    blob_bytes = myblob.read()

    # HTTP client with keep-alive connections and custom timeouts
    async with httpx.AsyncClient(timeout=httpx.Timeout(30.0, connect=10.0), verify=False) as client:
        # Use Pandas chunked reading to process CSV without loading entire uncompressed dataset into RAM
        with gzip.GzipFile(fileobj=io.BytesIO(blob_bytes)) as gz:
            chunk_iterator = pd.read_csv(gz, chunksize=CHUNK_SIZE)

            for index, df_chunk in enumerate(chunk_iterator):
                payload = df_chunk.to_dict(orient="records")

                try:
                    await send_batch_to_api(client, payload, batch_id=f"{myblob.name}-chunk-{index}")
                except Exception as e:
                    logging.error(
                        f"Failed to send chunk {index} from {myblob.name}: {str(e)}")
                    # In production, push failed chunk metadata to a Dead Letter Queue (DLQ) here


@retry(
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type((httpx.RequestError, httpx.HTTPStatusError)),
    reraise=True
)
async def send_batch_to_api(client: httpx.AsyncClient, data: list, batch_id: str):
    headers = {
        "Content-Type": "application/json",
        "X-Batch-ID": batch_id
    }

    response = await client.post(TARGET_API_URL, json=data, headers=headers)

    # Trigger retry on HTTP 429 (Rate Limit) or 5xx Server Errors
    if response.status_code in (429, 500, 502, 503, 504):
        logging.warning(
            f"Target API responded with status {response.status_code}. Retrying...")
        response.raise_for_status()

    response.raise_for_status()
    logging.info(f"Successfully posted batch {batch_id} ({len(data)} records)")
