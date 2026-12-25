# official Airflow image
FROM apache/airflow:3.3.0

# apt-get needs root rights
USER root

# install Java 17 for PySpark, then delete the download cache
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

# go back to the normal user
USER airflow

# copy only the list first (enables the cache trick)
COPY requirements.txt /requirements.txt

# install your libraries
RUN pip install --no-cache-dir -r /requirements.txt

# download the S3 jars once at build time, so Spark never downloads them at run time
RUN PYSPARK_JARS=$(python -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))") \
    && curl -fL --retry 5 --retry-delay 5 -o $PYSPARK_JARS/hadoop-aws-3.4.2.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar \
    && curl -fL --retry 5 --retry-delay 5 -o $PYSPARK_JARS/bundle-2.29.52.jar https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar
