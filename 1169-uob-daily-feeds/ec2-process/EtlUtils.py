import os
import paramiko
from botocore.exceptions import ClientError
import pgpy
import shutil
import tarfile
import boto3
import pandas as pd
import csv
import io
import hashlib
import subprocess
from pyspark.sql.types import StringType
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lower, lit
from pyspark.sql.types import StructType, StructField, StringType
from adobe.vault import VaultClient # type: ignore
OSPATHJOIN = os.path.join
OSPATHBASENAME = os.path.basename
class FileOperations:
    def __init__(self, s3_client, logger):
        self.s3_client = s3_client
        self.logger = logger

    def upload_files(self,bucket_name, vault_host, vault_config_path, source_prefix, process_emr_dir):
        try:
            # cnopts = pysftp.CnOpts()
            # cnopts.hostkeys = None
            # cnopts.compression = True

            print("Getting vault client")
            client = VaultClient(
                vault_host=vault_host,
                namespace='dx_analytics',
                gdc='ea'
            )

            print("Getting vault creds")
            encrypt_creds = client.get_secret(vault_config_path)
            sftp_host = encrypt_creds['sftp_host']
            sftp_user = encrypt_creds['sftp_user']
            sftp_port = encrypt_creds['sftp_port']
            sftp_key = encrypt_creds['sftp_key']
            sftp_remote_path = encrypt_creds['sftp_remote_path']

            if sftp_key and len(sftp_key) > 1:
                with open("/home/ec2-user/key.pem", "w+") as text_file:
                    text_file.write(sftp_key)
            key = paramiko.RSAKey.from_private_key_file("/home/ec2-user/key.pem")

            print("Connecting to vault for credentials")
            ssh_client = paramiko.SSHClient()
            ssh_client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh_client.connect(hostname=sftp_host, port=sftp_port, username=sftp_user, pkey=key, timeout=6400)
            sftp_conn = ssh_client.open_sftp()

            print("Uploading the files to SFTP")
            for subdir, dirs, files in os.walk(process_emr_dir):
                for file in files:
                    sftp_conn.put(OSPATHJOIN(process_emr_dir, file), OSPATHJOIN(sftp_remote_path, file), confirm=False)
                    self.logger.info(f'Completed uploading file {file} to SFTP server {sftp_user}:{sftp_host}')

            sftp_conn.close()
            ssh_client.close()
        except Exception as ex:
            self.logger.info("Upload failed")
            raise ex
        
    def archive_files(self,bucket_name, archive_prefix, process_emr_dir):
        try:
            s3_client = boto3.client('s3')
            for subdir, dirs, files in os.walk(process_emr_dir):
                for file in files:
                    if ".pgp" in file:
                        s3_client.upload_file(OSPATHJOIN(process_emr_dir, file), bucket_name, OSPATHJOIN(archive_prefix, file))
                        self.logger.info(f'Completed uploading file {file} to s3 prefix: {archive_prefix}')
                self.logger.info("Archive successful")

        except Exception as ex:
            self.logger.info(f"Archive files failed")
            raise ex


    def delete_files(self,bucket_name, source_prefix):
        try:
            s3 = boto3.resource('s3')
            objects = s3.Bucket(bucket_name).objects.filter(Prefix=source_prefix)

            for obj in objects:
                s3.Object(bucket_name, obj.key).delete()
                self.logger.info(f"Delete files successful")

        except Exception as ex:
            self.logger.info(f"Delete files failed")
            raise ex

    def copy_file(self,bucket, file_key, rsid):
        s3 = boto3.resource('s3')
        destfilename = os.path.basename(file_key)
        destkey = rsid + "/" + destfilename
        print(destkey)
        source_obj = {'Bucket': bucket, 'Key': file_key}
        print(source_obj)
        s3.meta.client.copy(source_obj, bucket, destkey)

    def listing_file(self,bucket,SOURCE_PREFIX,rsid_1,rsid_2,data_file_ext,manifest_file_ext,process_emr_dir):
        file_names = []
        s3 = boto3.resource('s3')
        for obj in s3.Bucket(bucket).objects.filter(Prefix=SOURCE_PREFIX):
            file_names.append(obj.key)
        #print(file_names)
        for i in file_names:
            if rsid_1 in i:
                if manifest_file_ext in i:
                    print(f"copy {i}")
                    self.copy_file(bucket,i,rsid_1)
                elif data_file_ext in i:
                    print(f"decompress {i}")
                    self.decompress_file(bucket, SOURCE_PREFIX, rsid_1,process_emr_dir)
            elif rsid_2 in i:
                if manifest_file_ext in i:
                    print(f"copy {i}")
                    self.copy_file(bucket,i,rsid_2)
                elif data_file_ext in i:
                    print(f"decompress {i}")
                    self.decompress_file(bucket, SOURCE_PREFIX, rsid_2,process_emr_dir)

    def decompress_file(self,bucket_name, source_prefix, rsid, process_dir):
        try:
            s3_resource = boto3.resource("s3")
            objects = s3_resource.Bucket(bucket_name).objects.filter(Prefix=source_prefix)
            download_path=f"{process_dir}/{rsid}"
            if not os.path.exists(download_path):
                os.makedirs(download_path)
            for obj in objects:
                if OSPATHBASENAME(obj.key).endswith(".tar.gz"):
                    if OSPATHBASENAME(obj.key).startswith(rsid):
                        local_path=OSPATHJOIN(download_path, OSPATHBASENAME(obj.key))
                        s3_resource.Bucket(bucket_name).download_file(obj.key,local_path)
                        tar_obj = tarfile.open(local_path)
                        tar_obj.extractall(download_path)
                        os.remove(local_path)
                        self.logger.info("Decompression succeeded for " + str(OSPATHBASENAME(obj.key)))

                    for subdir, dirs, files in os.walk(download_path):
                        for file in files:
                            full_path = OSPATHJOIN(subdir, file)
                            s3_resource.meta.client.upload_file(full_path, bucket_name, OSPATHJOIN(rsid, file))
                            #os.remove(full_path)
                            self.logger.info("Pushed " + str(file) + " s3 prefix: " + rsid)

        except Exception as ex:
            self.logger.info("Decompression failed")
            raise ex

    def read_df_file(self,objkey,spark):
        df = spark.read.options(delimiter='\t', encoding="UTF-8", quote="").csv(objkey)
        return df

    def mergingHitdatafile(self,filekey1,filekey2,bucket_name,OUTPUT_PREFIX,hit_datafile,spark,process_dir):

        print("Reading df 1")
        df1 = self.read_df_file(filekey1,spark)
        df1.show()

        print("Reading df 2")
        df2 = self.read_df_file(filekey2,spark)
        df2.show()

        print("Merging dfs")
        merged_df = df1.union(df2)
        merged_df.show()
        
        record_count = merged_df.count()
        print(record_count)
        print("Write to destination")
        if not os.path.exists("/home/ec2-user/hit_folder"):
                os.makedirs("/home/ec2-user/hit_folder")
        tsv_dir="/home/ec2-user/hit_folder"
        merged_df.repartition(1).write.mode('overwrite').option("delimiter", "\t").option("nullValue", None).option(
            "escape", "\\").csv(tsv_dir)
        print("WRITE DONE")
        for file in os.listdir(tsv_dir):
            if file.startswith("part-") and file.endswith(".csv"):
                shutil.move(os.path.join(tsv_dir, file), "/home/ec2-user/hit_data.tsv")
                break

        self.logger.info("Updated hit data file")

        s3_resource = boto3.client('s3')
        dest_key = OSPATHJOIN(OUTPUT_PREFIX, "hit_data.tsv")
        s3_resource.upload_file("/home/ec2-user/hit_data.tsv", bucket_name, dest_key)
        # objects = s3_resource.Bucket(bucket_name).objects.filter(Prefix=dest_key)
        # for obj in objects:
        #     if obj.key.endswith('.csv'):
        #         print(f"File which ends with .csv: {obj.key}")
        #         renamed_file = 'hit_data.tsv'
        #         bucket = s3_resource.Bucket(bucket_name)
        #         bucket.copy({'Bucket': bucket_name, 'Key': obj.key}, "output/hit_data.tsv")

        #         self.logger.info("Renamed file " + str(OSPATHBASENAME(obj.key)) + " to " + str(renamed_file))
        #         self.logger.info("File rename successful")

        self.logger.info("Completed hit data update")
        return record_count

    def add_column(self,filekey1,filekey2,rsid_1,rsid_2,OUTPUT_PREFIX,bucket_name,event_datafile,spark,process_dir):
        s3 = boto3.resource('s3')
        df1=self.read_df_file(filekey1,spark)
        df2=self.read_df_file(filekey2,spark)
        eventdf1=df1.withColumn("RSID", lit(rsid_1))
        eventdf2=df2.withColumn("RSID", lit(rsid_2))
        merged_df = eventdf1.union(eventdf2)
        merged_df.show()
        dest_key = OSPATHJOIN(OUTPUT_PREFIX, "event_data")
        tsv_dir="/home/ec2-user/hit_folder"
        merged_df.repartition(1).write.mode('overwrite').option("delimiter", "\t").option("nullValue", None).option(
            "escape", "\\").csv(tsv_dir)
        print("WRITE DONE")
        for file in os.listdir(tsv_dir):
            if file.startswith("part-") and file.endswith(".csv"):
                shutil.move(os.path.join(tsv_dir, file), "/home/ec2-user/event.tsv")
                break

        self.logger.info("Updated event data file")

        s3_resource = boto3.client('s3')
        dest_key = OSPATHJOIN(OUTPUT_PREFIX, "event.tsv")
        s3_resource.upload_file("/home/ec2-user/event.tsv", bucket_name, dest_key)

        # for obj in objects:
        #     if obj.key.endswith('.csv'):
        #         renamed_file = 'event.tsv'
        #         bucket = s3_resource.Bucket(bucket_name)
        #         bucket.copy({'Bucket': bucket_name, 'Key': obj.key}, "output/event.tsv")

        #         self.logger.info("Renamed file " + str(OSPATHBASENAME(obj.key)) + " to " + str(renamed_file))
        #         self.logger.info("File rename successful")

        self.logger.info("Completed event data update")


    def movingfiletoOutput(self,bucket,rsid_1,hit_datafile,event_datafile):
        s3 = boto3.resource('s3')
        for obj in s3.Bucket(bucket).objects.filter(Prefix=rsid_1):
            if os.path.basename(obj.key) not in [hit_datafile,event_datafile]:
                print(obj.key)
                self.copy_file(bucket, obj.key,'output')

    def encrypt_files(self,bucket_name, process_emr_dir, vault_host, vault_config_path, final_prefix, encrypt_prefix, encrypt_extension):
        try:
            client = VaultClient(
                vault_host=vault_host,
                namespace='dx_analytics',
                gdc='ea'
            )
            encrypt_creds = client.get_secret(vault_config_path)
            encrypt_public_key = encrypt_creds['encrypt_public_key']

            if encrypt_public_key and len(encrypt_public_key) > 1:
                with open("/home/ec2-user/enckey.asc", "w+") as text_file:
                    text_file.write(encrypt_public_key)

            print("Downloading all files from S3 to local")
            s3_resource = boto3.resource('s3')
            objects = s3_resource.Bucket(bucket_name).objects.filter(Prefix=final_prefix)
            for obj in objects:
                s3_resource.Bucket(bucket_name).download_file(obj.key,
                                                                OSPATHJOIN(process_emr_dir, OSPATHBASENAME(obj.key)))

            p1 = subprocess.Popen("gpg --import /home/ec2-user/enckey.asc",
                                shell=True).communicate()
            self.logger.info("Public Key imported to GPG key ring")

            p2 = subprocess.Popen(
                "gpg --list-keys --batch --with-colons | grep -Po '(?<=(<)).*(?=>)'",
                shell=True, stdout=subprocess.PIPE).communicate()
            recipient_id = str(p2[0].decode("utf-8")).split('\n')[0]
            self.logger.info("Recipient ID:" + str(recipient_id))

            for subdir, dirs, files in os.walk(process_emr_dir):
                for file in files:
                    file_path = OSPATHJOIN(process_emr_dir, file)
                    p = subprocess.Popen(
                        f'gpg --encrypt --recipient {recipient_id} --trust-model always {file_path}',
                        shell=True).communicate()
                    if encrypt_extension != '.gpg':
                        os.rename(file_path + '.gpg', file_path + encrypt_extension)
                    os.remove(file_path)

            for subdir, dirs, files in os.walk(process_emr_dir):
                for file in files:
                    self.logger.info("FileName: " + str(file))

        except Exception as ex:
            self.logger.info(f"Encrypt files inside {process_emr_dir} failed")
            raise ex

    def checksum(self,filename, hash_factory=hashlib.md5, chunk_num_blocks=128):
        h = hash_factory()
        with open(filename,'rb') as f:
            for chunk in iter(lambda: f.read(chunk_num_blocks*h.block_size), b''):
                h.update(chunk)
        return h.hexdigest()

    def manifest_file(self,bucket,final_prefix,manifestfile_path,suffix_hit_data,count,process_emr_dir):
        s3 = boto3.client('s3')
        rowcount=count
        print(rowcount)
        fileKey=final_prefix+suffix_hit_data
        print(final_prefix)
        print(suffix_hit_data)
        print(fileKey)
        response = s3.head_object(Bucket=bucket, Key=fileKey)
        file_size = response['ContentLength']
        print(file_size)
        if not os.path.exists("/home/ec2-user/final"):
            os.makedirs("/home/ec2-user/final")
        lookup_md5 = ''

        # Checksum
        s3_resource = boto3.resource("s3")
        objects = s3_resource.Bucket(bucket).objects.filter(Prefix=final_prefix)
        for obj in objects:
            print(obj.key)
            if obj.key.endswith(".tar.gz"):
                s3_resource.Bucket(bucket).download_file(obj.key, OSPATHJOIN(process_emr_dir, OSPATHBASENAME(obj.key)))
                lookup_md5 = str(self.checksum(OSPATHJOIN(process_emr_dir, OSPATHBASENAME(obj.key))))
        print(f"Checksum: {lookup_md5}")
        
        contents = 'Datafeed-Manifest-Version: 1.0\n' + 'Lookup-Files: 0\n'+'Data-Files: 1\n'
        contents += 'Total-Records: '+str(rowcount)+'\n\n'
        contents += 'Data-File: '+suffix_hit_data+'\n'
        contents += 'MD5-Digest: ' + lookup_md5 + '\n'
        contents += 'File-Size: '+str(file_size)+'\n'
        contents += 'Record-Count: '+str(rowcount)+'\n'

        manifestFileKey=final_prefix+manifestfile_path

        with open("/home/ec2-user/final/manifest.txt", 'w') as f:
            f.write(contents)

        s3.upload_file("/home/ec2-user/final/manifest.txt", bucket, manifestFileKey)

        for subdir, dirs, files in os.walk(process_emr_dir):
            for file in files:
                full_path = OSPATHJOIN(subdir, file)
                print(f"Full path: {full_path}")
                if ".tar.gz" in full_path:
                    print(f"The .tar.gz file: {full_path}")
                    os.remove(full_path)

    
    
    
    
    
    def compress_file(self,bucket_name,output_prefix,final_prefix,process_emr_dir,suffix):

        s3_resource = boto3.resource('s3')
        objects = s3_resource.Bucket(bucket_name).objects.filter(Prefix=output_prefix)

        for obj in objects:
            self.logger.info(obj)
            self.logger.info(OSPATHJOIN(process_emr_dir, OSPATHBASENAME(obj.key)))
            self.logger.info(obj.key)
            self.logger.info(OSPATHBASENAME(obj.key))
            if obj.key.endswith(".tsv"):
                s3_resource.Bucket(bucket_name).download_file(obj.key, OSPATHJOIN(process_emr_dir, OSPATHBASENAME(obj.key)))

        cwd = os.getcwd()
        os.chdir(process_emr_dir)
        self.logger.info(f"Changing directory to : {process_emr_dir}")
        self.logger.info(f"File name: {suffix}")
        tar = tarfile.open(suffix, "w:gz")
        sourceTsvFiles = list(filter(lambda f: f.endswith(".tsv"), os.listdir(".")))
        self.logger.info(f"List of tsv files: {sourceTsvFiles}")
        for fname in sourceTsvFiles:
            self.logger.info(f"File name: {fname}")
            tar.add(fname)
        tar.close()

        for subdir, dirs, files in os.walk(process_emr_dir):
            for file in files:
                full_path = OSPATHJOIN(subdir, file)
                self.logger.info(f"Full path: {full_path}")
                if ".tar.gz" in full_path:
                    self.logger.info(f"The .tar.gz file: {full_path}")
                    s3_resource.meta.client.upload_file(full_path, bucket_name, OSPATHJOIN(final_prefix, file))
                    self.logger.info("Pushed " + str(file) + " to s3 prefix: " + final_prefix)
                os.remove(full_path)

        os.chdir(cwd)