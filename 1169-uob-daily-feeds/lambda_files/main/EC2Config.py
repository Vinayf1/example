import json
import boto3
import datetime as dt
import os
class EC2ScriptConfig:
    def __init__(self, args: dict, rsid: str,ec2_config: dict):
        self.args = args
        self.rsid = rsid
        self.environment= self.args["environment"]
        self.ec2_config=ec2_config
        self.hms = dt.datetime.now().strftime("%H%M%S")
        self.script_args={
            "s3_source_bucket": self.args["s3_source_bucket"],
            "s3_source_path": self.args["s3_source_path"],
            "s3_process_path": self.args["s3_process_path"],
            "s3_archive_path": self.args["s3_archive_path"],
            "vault_host": self.args["vault_host"],
            "vault_path": self.args["vault_path"],
            "file_date": self.args["file_date"],
            "rsid": self.rsid,
            "aws_region": self.ec2_config["region_name"],
            "puma_id":self.ec2_config["puma_id"],
            "rsid_1": self.ec2_config["rsids"][0],
            "rsid_2": self.ec2_config["rsids"][1]
        }
        self.customer=self.ec2_config["customer"]
        self.ec2_log_name_prefix = f"{self.args['file_date']}_{self.hms}.log"
        self.instance_profile_name= self.args["instance_profile_name"]
        self.puma_id=self.ec2_config["puma_id"]
    def get_ec2_script(self) -> dict:
        python_json_input = json.dumps(self.script_args)
        print(f"python3 /home/ec2-user/index.py --json '{python_json_input}' --logfile '{self.ec2_log_name_prefix}'")
        if self.args.retry:
                    execute_ec2_script = f"""#!/bin/bash
sudo hostnamectl set-hostname {self.customer}
sudo dnf update -y
sudo dnf swap gnupg2-minimal gnupg2-full -y
cd /home/ec2-user/
mkdir logs
aws s3 cp s3://{self.args.s3_source_bucket}/ec2_scripts/ . --recursive --include "*" --exclude "*.pyc" --exclude "*.zip"
python3 -m venv etl_venv
source etl_venv/bin/activate
pip3 install -r requirements.txt --index-url=https://{self.args.artifactory_username}:{self.args.artifactory_password}@artifactory-uw2.adobeitc.com/artifactory/api/pypi/pypi-adobe-acs-release/simple
python3 /home/ec2-user/index.py --json '{python_json_input}' --logfile '{self.ec2_log_name_prefix}' --retry
deactivate
aws s3 cp /home/ec2-user/logs s3://{self.args.s3_source_bucket}/{self.rsid}/ec2_logs/ --recursive --include="*.log*" --exclude=".*"
# Use IMDSv2 to get instance ID
TOKEN=$(curl -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 21600")
ec2_instance_id=$(curl -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/instance-id)
aws ec2 terminate-instances --instance-ids $ec2_instance_id
"""
        else:
            execute_ec2_script = f"""#!/bin/bash
sudo hostnamectl set-hostname {self.customer}
sudo dnf update -y
sudo dnf swap gnupg2-minimal gnupg2-full -y
sudo dnf install java-17-amazon-corretto-devel -y
echo "export JAVA_HOME=$(dirname $(dirname $(readlink $(readlink $(which java)))))" >> /home/ec2-user/.bashrc
echo "export PATH=\$JAVA_HOME/bin:\$PATH" >> /home/ec2-user/.bashrc
source /home/ec2-user/.bashrc
cd /home/ec2-user/
mkdir logs
aws s3 cp s3://{self.args.s3_source_bucket}/ec2_scripts/ . --recursive --include "*" --exclude "*.pyc" --exclude "*.zip"
python3 -m venv etl_venv
source etl_venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt --index-url=https://{self.args.artifactory_username}:{self.args.artifactory_password}@artifactory-uw2.adobeitc.com/artifactory/api/pypi/pypi-adobe-acs-release/simple
pip install pyspark
python3 /home/ec2-user/index.py --json '{python_json_input}' --logfile '{self.ec2_log_name_prefix}'
deactivate
aws s3 cp /home/ec2-user/logs s3://{self.args.s3_source_bucket}/ec2_logs/ --recursive --include="*.log*" --exclude=".*"
TOKEN=$(curl -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 21600")
ec2_instance_id=$(curl -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/instance-id)
aws ec2 terminate-instances --instance-ids $ec2_instance_id
"""
        return execute_ec2_script

    def get_instance_kwargs(self,ec2_script,tags):
        instances_kwargs = {
        'ImageId': self.ec2_config.get('ami_id'),
        'InstanceType': self.ec2_config.get('ec2_instance_type'),
        'KeyName': 'ea-keypair',
        'SubnetId': os.getenv('SUBNET_ID'),
        'BlockDeviceMappings':  [
            {
                "DeviceName": "/dev/xvda",
                "Ebs": {
                    "DeleteOnTermination": True,
                    "VolumeSize": int(self.ec2_config.get('ebs_volume')),
                    "VolumeType": "gp2",
                    "Encrypted": False
                }
            }
        ],
        "Monitoring": {'Enabled': True},
        "Placement": {
            "AvailabilityZone": self.ec2_config.get("ec2_availability_zone"),
            "GroupName": "",
            "Tenancy": "default"
        },
        "SecurityGroupIds": [os.getenv('SG_ID')],
        "TagSpecifications": [{'ResourceType': 'instance', 'Tags': tags}],
        "MaxCount": 1,
        "MinCount": 1,
        "IamInstanceProfile": {'Name': self.instance_profile_name },
        "UserData": ec2_script
    }
        return instances_kwargs

    @staticmethod
    def convert_datetimes(obj):
        if isinstance(obj, dict):
            return {key: EC2ScriptConfig.convert_datetimes(value) for key, value in obj.items()}
        elif isinstance(obj, list):
            return [EC2ScriptConfig.convert_datetimes(item) for item in obj]
        elif isinstance(obj, dt.datetime):
            return obj.isoformat()
        return obj
 
    def start_ec2(self) -> dict:
        # name the ec2 instance
        tag_name = f"{self.customer}-{self.puma_id}-feeds-{self.rsid}_{self.args['file_date']}"
        tags = self.ec2_config['tags']
        for tag in tags:
            if tag.get('Key') == 'Name':
                tag['Value'] = tag_name
                break
        else:
            tags.append({"Key": "Name", "Value": tag_name})

        region_name = self.ec2_config.get('region_name')
        session = boto3.Session(region_name=region_name)
        ec2_client = session.client('ec2')
        return ec2_client,tags
    def launch_ec2(self):
        ec2_script = self.get_ec2_script()
        ec2_client,tags=self.start_ec2()
        instance_kwargs=self.get_instance_kwargs(ec2_script,tags)
        print('/',instance_kwargs)
        response=ec2_client.run_instances(**instance_kwargs)
        json_response = self.convert_datetimes(response)
        return json_response