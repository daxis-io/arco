# syntax=docker/dockerfile:1.28.0@sha256:bb22d9815c728170f72750f4e5b0d672e06176142e1d602c7e66c050100b7e5b

# Spark with the Iceberg runtime for the Arco quickstart (LOCAL ONLY).
# The Iceberg jars come from Maven Central and are checked against their
# SHA-256 digests (Maven Central's published SHA-512 digests matched when these
# were recorded).

FROM apache/spark:3.5.9-scala2.12-java17-python3-ubuntu@sha256:f3d6eaa8bab8ec2e38f3c3918a5b2f8b253c95bcb19f9e87ad0e0cdacf9df2d5

ADD --chmod=0644 --checksum=sha256:8dd8c90e54ed1a20f2461309d047a255ee56382eb7c0a46162b27a4936fd86dc \
  https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.12.0/iceberg-spark-runtime-3.5_2.12-1.12.0.jar \
  /opt/spark/jars/
ADD --chmod=0644 --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
  https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
  /opt/spark/jars/

COPY smoke.py /opt/arco-quickstart/smoke.py

# The base image's spark user.
USER 185
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--conf", "spark.ui.enabled=false", "/opt/arco-quickstart/smoke.py"]
