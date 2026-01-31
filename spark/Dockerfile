FROM apache/spark:3.5.1

USER root
RUN apt-get update \
	&& apt-get install -y --no-install-recommends python3 python3-pip bash curl \
	&& rm -rf /var/lib/apt/lists/*

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

RUN pip3 install --no-cache-dir psycopg2-binary pandas pyarrow

WORKDIR /app

ENTRYPOINT ["/entrypoint.sh"]
