#!/usr/bin/env bash

set -e
set -x
yum install -y jq
TIMESTAMP="$(date +"%Y_%m_%d-%H_%M_%S")"
ROOT="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
pushd ${ROOT}

[ -z "$AWS_REGION" ] && echo "Need to set AWS_REGION" && exit 1
[ -z "$ARTIFACTORY_USERNAME" ] && echo "Need to set ARTIFACTORY_USERNAME" && exit 1
[ -z "$ARTIFACTORY_PASSWORD" ] && echo "Need to set ARTIFACTORY_PASSWORD" && exit 1
[ -z "$ARTIFACTORY_DOCKER_REPO" ] && echo "Need to set ARTIFACTORY_DOCKER_REPO" && exit 1

CONFIG_FILE="lambda_files/main/config.yaml"
# Extract tag values by key
TAG_ARCHPATH=$(awk '/- Key: Adobe.ArchPath/{getline; print $2}' "$CONFIG_FILE")
TAG_OWNER=$(awk '/- Key: Adobe.Owner/{getline; print $2}' "$CONFIG_FILE")
TAG_CC=$(awk '/- Key: Adobe.CostCenter/{getline; print $2}' "$CONFIG_FILE")
TAG_CREATOR=$(awk '/- Key: Adobe.Creator/{getline; print $2}' "$CONFIG_FILE")

PUMA_ID=$(grep '^puma_id:' "$CONFIG_FILE" | awk -F': ' '{print $2}')
CUSTOMER=$(grep '^customer:' "$CONFIG_FILE" | awk -F': ' '{print $2}')

RSIDS=""
in_rsids=0

while IFS= read -r line; do
  # Check for the start of rsids block
  if [[ $line =~ ^rsids: ]]; then
    in_rsids=1
    continue
  fi

  # If we're inside rsids block and line starts with '-', extract value
  if [[ $in_rsids -eq 1 && $line =~ ^[[:space:]]*-[[:space:]]*(.*) ]]; then
    value="${BASH_REMATCH[1]}"
    RSIDS+="$value,"
  elif [[ $in_rsids -eq 1 && ! $line =~ ^[[:space:]]*-[[:space:]]* ]]; then
    # Exit rsids block if line doesn't start with '-'
    in_rsids=0
  fi
done < "$CONFIG_FILE"

# Remove trailing comma
RSIDS="${RSIDS%,}"


pushd cf
aws cloudformation deploy \
    --template-file  resources.yaml \
    --stack-name ${CUSTOMER}-${PUMA_ID}-feeds-resources \
    --region ${AWS_REGION} \
    --capabilities CAPABILITY_NAMED_IAM \
    --no-fail-on-empty-changeset \
    --parameter-overrides \
        S3BucketName=${AFL_VAR_BUCKET} \
        Environment=${ENVIRONMENT} \
        UserName=${CUSTOMER}-"${PUMA_ID}"-${ENVIRONMENT} \
        RoleName=${CUSTOMER}-"${PUMA_ID}"-${ENVIRONMENT}-sftp-user-role\
    --tags \
        Adobe.ArchPath="${TAG_ARCHPATH}" \
        Adobe.Environment="${ENVIRONMENT}" \
        Adobe.Owner="${TAG_OWNER}" \
        Adobe.CostCenter="${TAG_CC}" \
        Adobe.Customer="${CUSTOMER}" \
        Adobe.Creator="${TAG_CREATOR}"

popd
pip3 install -r requirements.txt --index-url=https://"${ARTIFACTORY_USERNAME}":"${ARTIFACTORY_PASSWORD}"@artifactory-uw2.adobeitc.com/artifactory/api/pypi/pypi-adobe-acs-release/simple
pip3 install awscli
pip3 install --upgrade pip
python3 s3_utils.py ${AFL_VAR_BUCKET} ${AWS_REGION}

pushd lambda_files
aws s3 rm s3://$AFL_VAR_BUCKET/lambda_scripts/ --recursive
# create lambda dependency layer for requirements.txt
pip3 install -r requirements.txt -t ./python/lib/python3.10/site-packages
zip -r9 lambda_dependency.zip python
aws s3 cp lambda_dependency.zip s3://$AFL_VAR_BUCKET/lambda_scripts/
# Create main lambda zip code for deployment which include only files and exclude all dirs
# It's highly recommended not to create any sub dirs inside /functions/*
zip -rj9 main_${TIMESTAMP}.zip main
aws s3 cp main_${TIMESTAMP}.zip s3://$AFL_VAR_BUCKET/lambda_scripts/
zip -rj9 retry_${TIMESTAMP}.zip retry
aws s3 cp retry_${TIMESTAMP}.zip s3://$AFL_VAR_BUCKET/lambda_scripts/
popd
pushd cf
aws cloudformation deploy \
    --template-file  cf-lambda.yaml \
    --stack-name ${CUSTOMER}-${PUMA_ID}-ec2-process \
    --region ${AWS_REGION} \
    --capabilities CAPABILITY_NAMED_IAM \
    --no-fail-on-empty-changeset \
    --parameter-overrides \
        S3BucketName=${AFL_VAR_BUCKET} \
        S3SourcePath='source' \
        S3ProcessPath='output' \
        S3ArchivePath='archive' \
        FileDate=""\
        VaultHostName=$AFL_VAR_VAULT_HOST \
        VaultPath=$AFL_VAR_VAULT_CONFIG_PATH \
        EC2RoleName="${CUSTOMER}-${PUMA_ID}_Role" \
        MainScript="lambda_scripts/main_${TIMESTAMP}" \
        LambdaLayerS3Key="lambda_scripts/lambda_dependency.zip" \
        LayerName="Ec2-migration-lambda-dependencies" \
        Environment="${ENVIRONMENT}" \
        FunctionName="${CUSTOMER}-${PUMA_ID}-trigger" \
        AWSRegion=${AWS_REGION}\
        RSIDS=${RSIDS}\
        RetryScript="lambda_scripts/retry_${TIMESTAMP}"\
        S3FinalPath='final' \
    --tags \
        Adobe.ArchPath="${TAG_ARCHPATH}" \
        Adobe.Environment="${ENVIRONMENT}" \
        Adobe.Owner="${TAG_OWNER}" \
        Adobe.CostCenter="${TAG_CC}" \
        Adobe.Customer="${CUSTOMER}" \
        Adobe.Creator="${TAG_CREATOR}"
popd


echo "Uploading EC2 scripts"
aws s3 cp ec2-process s3://$AFL_VAR_BUCKET/ec2_scripts --recursive --include "*" --exclude "*.pyc"

python3 lambda_trigger.py ${CUSTOMER}-${PUMA_ID}-trigger ${AFL_VAR_BUCKET}
