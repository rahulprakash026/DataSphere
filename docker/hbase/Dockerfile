FROM eclipse-temurin:11-jre-jammy

ARG HBASE_VERSION=2.5.10
ENV HBASE_HOME=/opt/hbase
ENV PATH="${HBASE_HOME}/bin:${PATH}"

RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates netcat-openbsd \
    && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL "https://archive.apache.org/dist/hbase/${HBASE_VERSION}/hbase-${HBASE_VERSION}-bin.tar.gz" \
       | tar -xz -C /opt \
    && mv "/opt/hbase-${HBASE_VERSION}" "${HBASE_HOME}" \
    && mkdir -p /data/hbase /data/zookeeper

COPY hbase-site.xml "${HBASE_HOME}/conf/hbase-site.xml"

EXPOSE 16000 16010 16020 16030 9090 9095 2181

# Start standalone HBase (embedded ZooKeeper + Master + RegionServer) and Thrift API server
CMD ["bash", "-c", "hbase-daemon.sh start master && sleep 5 && hbase-daemon.sh start regionserver && hbase thrift start -p 9090"]
