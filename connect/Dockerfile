FROM quay.io/debezium/connect:2.4

# We are now mounting the connector from the host to bypass DNS issues.
USER root
RUN mkdir -p /kafka/connect && chown -R kafka:kafka /kafka/connect
USER kafka
