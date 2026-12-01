import os
import re
import yaml
import datetime as dt
from EC2Config import EC2ScriptConfig
from utils import ArgsNamespace
import boto3
import json
class LambdaSetup:
    def __init__(self, event: dict):
        self.event = event
        self.ec2_config=self.load_config_yaml()
        self.rsid,self.file_date=self.extract_event_details()
        self.env_vars=self.get_env_var()
    def extract_event_details(self):
        #In case of a retry
        if self.event.get('actions')=='retry_process' or self.event.get('actions')=='retry_source':
            return None,str(dt.datetime.today()).split()[0]
        else:
        #For normal invocations
            key=(self.event['Records'][0]['s3']['object']['key'])
            rsid=self.ec2_config["rsids"][0]
            match = re.search(r"\d{4}-\d{2}-\d{2}", key)
            file_date = match.group()
            print(file_date)
            print(rsid)
            return rsid,file_date
    @staticmethod
    def load_config_yaml():
        with open('config.yaml') as config:
            ec2_config = yaml.safe_load(config)
        return ec2_config
    def get_env_var(self):
        env_vars={
        "s3_source_bucket": os.getenv('S3_SOURCE_BUCKET'),
        "s3_source_path": os.getenv('S3_SOURCE_PATH'),
        "s3_process_path": os.getenv('S3_PROCESS_PATH'),
        "s3_archive_path": os.getenv('S3_ARCHIVE_PATH'),
        "vault_host": os.getenv('VAULT_HOST'),
        "vault_path": os.getenv('VAULT_PATH'),
        "file_date": self.file_date,
        "instance_profile_name":os.getenv('INSTANCE_PROFILE_NAME'),
        "environment": os.getenv('ENVIRONMENT')
        }
        return env_vars
    def get_artifactory_credentials(self):
        """Retrieve Artifactory credentials from AWS Secrets Manager"""
        secrets_client = boto3.client('secretsmanager', region_name=self.ec2_config["region_name"])
        response = secrets_client.get_secret_value(SecretId='dx/ea/artifactory')
        secret = json.loads(response['SecretString'])
        return secret.get('username', ''), secret.get('password', '')
    def run(self):
        args = ArgsNamespace(**self.env_vars)
        if self.event.get('actions')=='retry_process':
            setattr(args,"retry",True)
            self.rsid= self.event.get('rsid')
        else:
            if self.event.get('actions')=='retry_source':
                self.rsid= self.event.get('rsid')
            setattr(args,"retry",False)
        artifactory_username,artifactory_password=self.get_artifactory_credentials()
        setattr(args,"artifactory_username",artifactory_username)
        setattr(args,"artifactory_password",artifactory_password)
        ec2 = EC2ScriptConfig(args, self.rsid, self.ec2_config)
        return ec2.launch_ec2()

