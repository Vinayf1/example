import boto3
import logging
import os
from Workflow import DeliveryWorkflow
import argparse
import json
from EtlUtils import FileOperations
from EmailUtils import NotificationManager
from Retry import RetryHandler
class Application:
    def __init__(self):
        self.args = self.parse_args()
        self.logger = self.setup_logging(self.args.logfile)
        self.s3_client = boto3.client('s3')
        self.config = self.args.json

    def parse_args(self):
        parser = argparse.ArgumentParser()
        parser.add_argument('--json', type=json.loads, help='The JSON arguments.')
        parser.add_argument('--logfile', type=str, help='Log file name')
        parser.add_argument('--retry', action='store_true', help='Enable retry logic')
        return parser.parse_args()

    def setup_logging(self, logfile_name):
        home_path = '/home/ec2-user'
        log_file_path = os.path.join(home_path, 'logs', logfile_name.strip())
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s -%(name)s:%(lineno)d -%(levelname)s | %(message)s",
            datefmt="%Y-%B-%d_%H:%M:%S",
            filename=log_file_path
        )
        logger = logging.getLogger(__name__)
        logger.info("CREATED LOGS")
        return logger

    def run(self):
        #Setting up etl operations,email handler,Process workflow and retry workflows
        file_ops = FileOperations(self.s3_client, self.logger)
        notifier = NotificationManager(self.s3_client, self.logger, self.config.get('aws_region'))
        workflow = DeliveryWorkflow(self.config, file_ops, notifier, self.logger)
        retry_handler=RetryHandler(self.config, file_ops, notifier, self.logger)
        if self.args.retry:
            retry_handler.retry()
        else:
            workflow.run()