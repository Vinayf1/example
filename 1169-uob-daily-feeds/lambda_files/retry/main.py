import boto3
import json
import os
s3_bucket= os.getenv('S3_SOURCE_BUCKET')
s3_process_path= os.getenv('S3_PROCESS_PATH')
s3_source_path=os.getenv('S3_SOURCE_PATH')
process_lambda=os.getenv('FUNCTION_NAME')
rsids_str=os.getenv("RSIDS")
s3 = boto3.client('s3')
lambda_client = boto3.client('lambda')

#Check if files are present in source/process folders, and retry if True
def check_for_files(rsids,path):
    for rsid in rsids:
        prefix = f"{path}/"
        response = s3.list_objects_v2(Bucket=s3_bucket, Prefix=prefix)
        file_keys = [
            obj['Key'] for obj in response.get('Contents', [])
            if obj['Key'] != prefix
        ]
        if len(file_keys)>0:
            print(f"Found {file_keys}. Invoking processor Lambda.")
            if "process" in path:
                payload = {
                            "actions": "retry_process",
                            "rsid":rsid
                        }
            else:
                payload = {
                            "actions": "retry_source",
                            "rsid":rsid
                        }
            lambda_client.invoke(
                FunctionName=process_lambda,
                InvocationType='Event',  # Async invocation
                Payload=json.dumps(payload).encode('utf-8')
            )

        else:
            print(f"No files found for {rsid}. Skipping invocation.")

def lambda_handler(event, context):
    rsids = rsids_str.split(",")
    check_for_files(rsids,s3_process_path)
