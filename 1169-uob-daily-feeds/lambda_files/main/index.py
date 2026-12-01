from LambdaSetup import LambdaSetup
import os
import yaml
import re
import boto3
from collections import defaultdict
def list_s3_contents(bucket_name, s3_key):
        '''
    Lists and logs the contents of an S3 bucket under a specified prefix (folder).

    Parameters:
        bucket_name (str): Name of the S3 bucket.
        s3_key (str): Prefix (folder path) within the bucket to list objects from.

    Returns:
        list: A list of object keys sorted by their last modified timestamp.
        '''
        s3_client = boto3.client('s3')
        try:
            response = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=s3_key)
            file_keys = []
            if 'Contents' in response:
                sorted_objects = sorted(response['Contents'], key=lambda obj: obj['LastModified'])
                for obj in sorted_objects:
                    file_keys.append(obj['Key'])
                    print(f"Object Key: {obj['Key']}, Last Modified: {obj['LastModified']}, Size: {obj['Size']} bytes")
            else:
                print(f"No objects found in the folder {s3_key}.")
            return file_keys
        except Exception as e:
            print(f"Error listing objects: {e}")

def lambda_handler(event, context):
    # Load rsids from YAML file in the same directory
    yaml_file = os.path.join(os.path.dirname(__file__), "config.yaml")
    with open(yaml_file, "r") as f:
        config = yaml.safe_load(f)

    rsids = config.get("rsids", [])
    if len(rsids) != 2:
        return "YAML file must contain exactly two rsids under the 'rsids' key."

    rsid1, rsid2 = rsids

    # Get source list from S3
    source_list = list_s3_contents(os.getenv('S3_SOURCE_BUCKET'), os.getenv('S3_SOURCE_PATH'))

    # Regex to extract date (assuming YYYYMMDD format)
    date_pattern = re.compile(r"\d{4}-\d{2}-\d{2}")

    # Group files by date
    files_by_date = {}
    for file in source_list:
        if file.endswith(".txt"):
            match = date_pattern.search(file)
            if match:
                date = match.group()
                files_by_date.setdefault(date, []).append(file)

    # Find valid pairs
    source_files = []
    for date, files in files_by_date.items():
        has_rsid1 = any(rsid1 in f for f in files)
        has_rsid2 = any(rsid2 in f for f in files)
        if has_rsid1 and has_rsid2:
            # Collect only the two files forming the pair
            file1 = next(f for f in files if rsid1 in f)
            file2 = next(f for f in files if rsid2 in f)
            source_files.extend([file1, file2])
            break  # Stop after first valid pair (optional)

    if len(source_files) == 2:
        setup = LambdaSetup(event)
        response = setup.run()
        return response
    else:
        return "Files not found in source"