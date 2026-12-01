import boto3
from botocore.exceptions import ClientError
import os

class NotificationManager:
    def __init__(self, s3_client, logger, aws_region):
        self.s3_client = s3_client
        self.logger = logger
        self.aws_region = aws_region

    #Checking if file has been uploaded to /archive 
    def file_exists(self, file_key, s3_source_bucket):
        try:
            self.s3_client.head_object(Bucket=s3_source_bucket, Key=file_key)
            return True
        except ClientError as e:
            if e.response['Error']['Code'] == '404':
                return False
            else:
                self.logger.error(f"Error checking file {file_key}: {e}")
                return False

    def send_email(self, type: str, email_addr: str, title: str, message: str,source: str):
        ses_client = boto3.client('ses', region_name=self.aws_region.strip())
        templates = {
            'Message': {
                'TemplateName': 'WFEMessage',
                'SubjectPart': '{{type_name}} : {{title}}',
                'HtmlPart': '''<html><head><meta name="viewport" content="width=device-width, initial-scale=1">
                <style>div {margin-bottom: 15px;padding: 4px 12px;} 
                .danger {background-color: #ffdddd; border-left: 6px solid #f44336;} 
                .default {background-color: #ddffdd; border-left: 6px solid #4CAF50;} 
                .info {background-color: #e7f3fe; border-left: 6px solid #2196F3;} 
                .warning {background-color: #ffffcc; border-left: 6px solid #ffeb3b;} 
                </style></head><body>
                <div class="{{type}}"><p><strong>{{type_name}}!</strong></p>{{content}}</div>
                <p><strong></body></html>''',
                'TextPart': '{{content}}'
            }
        }

        type_name_mapping = {
            "info": "Info",
            "danger": "Failed",
            "warning": "Warning",
            "default": "Success",
        }

        try:
            ses_client.get_template(TemplateName="WFEMessage")
        except:
            self.logger.warning("Creating SES template: WFEMessage")
            ses_client.create_template(Template=templates["Message"])

        email_list = email_addr.strip().lower().split(",")
        self.logger.info(f"Customer Emails: {email_list}")
        self.logger.info(f"Sending message: {title} - {email_list} - {message}")

        response = ses_client.send_templated_email(
            Source=source,
            Template='WFEMessage',
            Destination={'ToAddresses': email_list},
            TemplateData=f"""{{
                "title": "{title}",
                "content": "{message}",
                "type": "{type}",
                "type_name": "{type_name_mapping[type]}"
            }}"""
        )
        self.logger.info(response)

    def failure_mail(self, email_list, puma_id,source='custom-solutions@adobe.com'):
        self.logger.info("In failure")
        email_title = f"{puma_id}: FAILED"
        email_message = f"Files not delivered for {puma_id} process<br><br>"
        self.send_email("danger", email_list, email_title, email_message,source)

    def success_mail(self, email_list, final_ctrl, path, puma_id,s3_source_bucket,source='custom-solutions@adobe.com'):
        self.logger.info("In success mail")
        ctrl_file_key = os.path.join(path, final_ctrl)
        self.logger.info(f"CTRL file path: {ctrl_file_key}")

        if self.file_exists(ctrl_file_key, s3_source_bucket=s3_source_bucket):  
            email_title = f"{final_ctrl}"
            email_message = f"Files delivered for {puma_id}  process: {final_ctrl}<br><br>"
            self.send_email("default", email_list, email_title, email_message,source)
            self.logger.info("Success email sent")
        else:
            #If file is not present in /archive
            self.failure_mail(email_list, puma_id,source)
            self.logger.info(f"Files not found in archive: {final_ctrl}")