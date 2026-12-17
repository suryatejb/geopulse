# The lakehouse image (upgrade 1): the streaming image, so the same Spark, Iceberg and AWS
# jars as the EKS lake jobs, plus boto3 to run the query set on Athena.
# Built on the EC2 machine by remote.sh, after it has built Dockerfile.streaming from the
# same commit and tagged it geopulse-streaming:lakehouse.
FROM geopulse-streaming:lakehouse

USER root
RUN pip install --no-cache-dir "boto3==1.45.2"
USER 185
