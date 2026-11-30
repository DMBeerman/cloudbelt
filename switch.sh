#!/usr/bin/env bash

confluent environment list
read -p "Switch to environment: " c_env
if [[ -n $c_env ]]; then
    confluent environment use "$c_env"
fi

confluent kafka cluster list
read -p "Switch to Kafka cluster: " k_clust
if [[ -n $k_clust ]]; then
    confluent kafka cluster use "$k_clust"
fi
