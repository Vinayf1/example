import boto3
import sys
import yaml
import os
from botocore.exceptions import ClientError

def load_config() -> dict:
    """Load and validate the YAML configuration file."""
    config_path = os.path.abspath(os.path.join('lambda_files', 'main', 'config.yaml'))
    try:
        with open(config_path) as config_file:
            config = yaml.safe_load(config_file)
        return config
    except FileNotFoundError:
        print("Error: config.yaml file not found.")
    except yaml.YAMLError as e:
        print(f"Error parsing YAML: {e}")
    except ValueError as ve:
        print(f"Configuration error: {ve}")

def get_lambda_arn(function_name: str, region: str) -> str:
    """Retrieve the ARN of the specified Lambda function."""
    client = boto3.client('lambda', region_name=region)
    try:
        response = client.get_function(FunctionName=function_name)
        return response['Configuration']['FunctionArn']
    except ClientError as e:
        print(f"Error fetching Lambda ARN: {e}")

def add_lambda_permission(function_name: str, bucket_name: str, region: str) -> str:
    """Add permission for S3 to invoke the Lambda function."""
    client = boto3.client('lambda', region_name=region)
    statement_id = f"{function_name}-{bucket_name}-invoke-permission"
    try:
        client.add_permission(
            FunctionName=function_name,
            StatementId=statement_id,
            Action='lambda:InvokeFunction',
            Principal='s3.amazonaws.com',
            SourceArn=f'arn:aws:s3:::{bucket_name}'
        )
        print(f"Permission added with StatementId: {statement_id}")
    except ClientError as e:
        if e.response['Error']['Code'] == 'ResourceConflictException':
            print("Permission already exists. Proceeding to add notification configuration.")
        else:
            print(f"Error adding permission: {e}")
    return statement_id

def build_lambda_notification_config(function_arn: str, prefixes: list, suffix: str) -> list:
    """Build the Lambda notification configuration for S3."""
    configs = []
    path = 'source/'
    configs.append({
        'LambdaFunctionArn': function_arn,
        'Events': ['s3:ObjectCreated:*'],
        'Filter': {
            'Key': {
                'FilterRules': [
                    {'Name': 'prefix', 'Value': path},
                    {'Name': 'suffix', 'Value': suffix}
                ]
            }
        }
    })
    return configs

def apply_s3_notification(bucket_name: str, configs: list, region: str) -> None:
    """Apply the notification configuration to the S3 bucket."""
    client = boto3.client('s3', region_name=region)
    try:
        client.put_bucket_notification_configuration(
            Bucket=bucket_name,
            NotificationConfiguration={
                'LambdaFunctionConfigurations': configs
            }
        )
        print("S3 notification configuration applied successfully.")
    except ClientError as e:
        print(f"Error configuring S3 notifications: {e}")

def main():
    function_name = sys.argv[1]
    bucket_name = sys.argv[2]
    config = load_config()
    region = config['region_name']
    prefixes = config.get('rsids', [])
    suffix = config.get('manifest_extension')
    function_arn = get_lambda_arn(function_name, region)
    add_lambda_permission(function_name, bucket_name, region)
    lambda_configs = build_lambda_notification_config(function_arn, prefixes, suffix)
    apply_s3_notification(bucket_name, lambda_configs, region)

if __name__ == "__main__":
    main()