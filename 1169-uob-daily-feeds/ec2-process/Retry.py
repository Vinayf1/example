"""
Retry summary:
Downloading files sruck in /process
Delivering to client
Upload files to /archive
Deleting form /process
Sending success mail 
"""
from Setup import DeliveryWorkflow
import os
class RetryHandler:
    def __init__(self, config, file_ops, notifier, logger):
        self.config = config
        self.file_ops = file_ops
        self.notifier = notifier
        self.logger = logger

    def retry(self):
        self.logger.info("Retrying")
        try:
            puma_id = self.config.get('puma_id')
            s3_source_bucket = self.config.get('s3_source_bucket')
            rsid = self.config.get('rsid')
            s3_process_path = self.config.get('s3_process_path')
            s3_archive_path = self.config.get('s3_archive_path')
            file_date = self.config.get('file_date')
            email_list = None
            vault_creds = DeliveryWorkflow.get_vault_creds(self,self.config.get('vault_host'), self.config.get('vault_path'))
            email_list = vault_creds['email_list']
            sftp_remote_path = vault_creds['sftp_remote_path']

            file_keys = self.file_ops.list_s3_contents(s3_source_bucket, f"{s3_process_path}")
            
            source_keys = []
            files = []
            for key in file_keys:
                local_file_name = os.path.basename(key)
                source_keys.append(key)
                downloaded_path = self.file_ops.download_s3_file(s3_source_bucket, key, local_file_name)
                if downloaded_path is not None:
                    files.append(os.path.basename(downloaded_path))


            full_file_path = [os.path.join(os.getcwd(), f) for f in files]
            sftp_client=self.file_ops.deliver_files(vault_creds, full_file_path, sftp_remote_path, files)

            for f in files:
                file_path = os.path.join(os.getcwd(), f)
                s3_key_archive = f"{s3_archive_path}/{f}"
                s3_key_process = f"{s3_process_path}/{f}"
                self.file_ops.upload_to_s3(file_path, s3_source_bucket, s3_key_archive)
                self.file_ops.delete_from_s3(s3_source_bucket, s3_key_process)

            if files:
                self.notifier.success_mail(email_list, files[-1], f"{s3_archive_path}/", puma_id,s3_source_bucket)
            else:
                self.logger.warning("No files found to send email.")
                self.notifier.failure_mail(email_list,puma_id)

        except Exception as e:
            self.logger.error("Error uploading")
            if not email_list:
                email_list='gdc-es-customsupport@adobe.com'
                self.notifier.failure_mail(email_list, puma_id,source='eaops@adobe.com')
            else:
                self.notifier.failure_mail(email_list, puma_id)
            self.logger.error(e)
            raise
        finally:
            self.logger.info("Finished processing data")
            if sftp_client:
                sftp_client.close()
