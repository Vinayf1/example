'''
Workflow summary:

'''
from pyspark.sql import SparkSession
from adobe.vault import VaultClient
import os
class DeliveryWorkflow:
    def __init__(self, config, file_ops, notifier, logger):
        self.config = config
        self.file_ops = file_ops
        self.notifier = notifier
        self.logger = logger

    def get_vault_creds(self,vault_host, vault_path):
        self.logger.info(f'Connecting to vault at {vault_host} with path {vault_path}')
        try:
            vault_client = VaultClient(vault_host=vault_host, namespace='dx_analytics', gdc='ea') if vault_host else VaultClient()
            return vault_client.get_secret(vault_path)
        except Exception as err:
            self.logger.error(err)
            self.logger.info('Exception while retrieving key from Vault')
            raise err from err

    def run(self):
        try:
            if not os.path.exists("/home/ec2-user/spark_tmp"):
                os.makedirs("/home/ec2-user/spark_tmp")
            spark = SparkSession.builder.appName("UOB_1169_DAILY").config("spark.local.dir", "/home/ec2-user/spark_tmp").getOrCreate()
            puma_id = self.config.get('puma_id')
            s3_source_bucket = self.config.get('s3_source_bucket')
            rsid = self.config.get('rsid')
            rsid_1 = self.config.get('rsid_1')
            rsid_2 = self.config.get('rsid_2')
            s3_source_path = self.config.get('s3_source_path')
            s3_process_path = self.config.get('s3_process_path')
            s3_archive_path = self.config.get('s3_archive_path')
            file_date = self.config.get('file_date')
            final_prefix='final/'
            encrypt_prefix= 'encrypt/'
            email_list = None
            vault_creds = self.get_vault_creds(self.config.get('vault_host'), self.config.get('vault_path'))
            vault_host=self.config.get('vault_host')
            vault_path=self.config.get('vault_path')
            email_list = vault_creds['email_list']
            data_file_ext= '.tar.gz'
            manifest_file_ext= '.txt'
            hit_datafile= 'hit_data.tsv'
            event_datafile= 'event.tsv'
            process_dir = f'/home/ec2-user/processing_dir'
            rsid1_hitfile=f'/home/ec2-user/processing_dir/{rsid_1}/{hit_datafile}'
            rsid2_hitfile=f'/home/ec2-user/processing_dir/{rsid_2}/{hit_datafile}'
            rsid1_eventfile=f'/home/ec2-user/processing_dir/{rsid_1}/{event_datafile}'
            rsid2_eventfile=f'/home/ec2-user/processing_dir/{rsid_2}/{event_datafile}'

            self.file_ops.listing_file(s3_source_bucket,s3_source_path,rsid_1,rsid_2,data_file_ext,manifest_file_ext,process_dir)

            count=self.file_ops.mergingHitdatafile(rsid1_hitfile,rsid2_hitfile,s3_source_bucket,s3_process_path,hit_datafile,spark,process_dir)
            
            self.file_ops.add_column(rsid1_eventfile,rsid2_eventfile,rsid_1,rsid_2,s3_process_path,s3_source_bucket,event_datafile,spark,process_dir)

            self.file_ops.movingfiletoOutput(s3_source_bucket,rsid_1,hit_datafile,event_datafile)

            suffix_hit_data = rsid_1 + "_" + file_date + ".tar.gz"
            self.file_ops.compress_file(s3_source_bucket,s3_process_path,final_prefix,process_dir,suffix_hit_data)

            manifestfile_path=rsid_1 + "_" + file_date + ".txt"
            self.file_ops.manifest_file(s3_source_bucket,final_prefix,manifestfile_path,suffix_hit_data,count,process_dir)
            encrypt_extension='.pgp'

            self.file_ops.encrypt_files(s3_source_bucket, process_dir, vault_host, vault_path, final_prefix, encrypt_prefix, encrypt_extension)

            self.file_ops.upload_files(s3_source_bucket, vault_host, vault_path, encrypt_prefix, process_dir)

            self.file_ops.archive_files(s3_source_bucket, s3_archive_path, process_dir)

            self.file_ops.delete_files(s3_source_bucket, s3_source_path)
            self.file_ops.delete_files(s3_source_bucket, rsid_1)
            self.file_ops.delete_files(s3_source_bucket, rsid_2)
            self.file_ops.delete_files(s3_source_bucket, s3_process_path)
            self.file_ops.delete_files(s3_source_bucket, encrypt_prefix)
            self.file_ops.delete_files(s3_source_bucket, final_prefix)
            final_archive_manifest=manifestfile_path+encrypt_extension
            self.notifier.success_mail(email_list,final_archive_manifest, s3_archive_path, puma_id,s3_source_bucket)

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