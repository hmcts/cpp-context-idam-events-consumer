#!/usr/bin/env bash

# Fail fast
set -e

CONTAINER=idam-eventsconsumer-service
APPLICATION=idam-events-service

cd "$(dirname "$0")"

if [[ $1 != "-s" && $1 != "--skip-build" ]]
then
        mvn -DskipTests=true -Dpmd.skip=true -Dfindbugs.skip=true package
fi

docker cp $APPLICATION/target/$(ls -t $APPLICATION/target | grep "^$APPLICATION-.*\.jar" | head -n 1)  $CONTAINER:/opt/$APPLICATION/$APPLICATION.jar
docker cp $APPLICATION/config/local.yml $CONTAINER:/etc/$APPLICATION/$APPLICATION.yml

docker stop $CONTAINER
docker start $CONTAINER