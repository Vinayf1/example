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
        return None
    except yaml.YAMLError as e:
        print(f"Error parsing YAML: {e}")
        return None

def create_s3_folders(bucket_name: str, rsids: list, region: str) -> None:
    """Create S3 folder structure for each RSID."""
    client = boto3.client('s3', region_name=region)
    folders = ['process/', 'archive/', 'ec2_logs/']
    try:
        client.put_object(
                    Bucket=bucket_name,
                    Key="source/"
                )
        print("Created folder: source/")
    except ClientError as e:
        print(f"Error creating folder source: {e}")
    for folder in folders:
        key = f"{folder}"
        try:
            client.put_object(
                Bucket=bucket_name,
                Key=key
            )
            print(f"Created folder: {key}")
        except ClientError as e:
            print(f"Error creating folder {key}: {e}")

def create_lifecycle_configuration(bucket_name: str, rsids: list, puma_id: str, region: str) -> None:
    """Create S3 lifecycle configuration for each RSID."""
    client = boto3.client('s3', region_name=region)
    
    # Build lifecycle rules
    lifecycle_rules = []
    folders = ['archive', 'ec2_logs']
    
    for rsid in rsids:
        for folder in folders:
            rule = {
                'ID': f"{rsid}-{puma_id}-{folder}-cleanup",
                'Prefix': f"{rsid}/{folder}",
                'Status': 'Enabled',
                'Expiration': {
                    'Days': 10
                }
            }
            lifecycle_rules.append(rule)
    
    try:
        client.put_bucket_lifecycle_configuration(
            Bucket=bucket_name,
            LifecycleConfiguration={
                'Rules': lifecycle_rules
            }
        )
        print(f"Lifecycle configuration applied successfully with {len(lifecycle_rules)} rules.")
        for rule in lifecycle_rules:
            print(f"  - {rule['ID']}: {rule['Prefix']} (expires in {rule['Expiration']['Days']} days)")
    except ClientError as e:
        print(f"Error applying lifecycle configuration: {e}")

def main():
    bucket_name = sys.argv[1]
    region = sys.argv[2]
    config = load_config()
    puma_id = config.get('puma_id')
    rsids = config.get('rsids', [])
    create_s3_folders(bucket_name, rsids, region)
    create_lifecycle_configuration(bucket_name, rsids, puma_id, region)

if __name__ == "__main__":
    main()