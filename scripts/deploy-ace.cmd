@echo off
setlocal

echo [1/3] Configuring IBM MQ credentials (mq::mqCreds) in PUBSUB_ROUTER_IS...
docker exec pubsub-ace bash -c "mqsisetdbparms -w /home/aceuser/ace-server -n mq::mqCreds -u app -p passw0rd"
if errorlevel 1 exit /b 1

echo [2/3] Deploying MQPolicyProject and EventPubSubRouter into ACE run directory...
docker exec -u root pubsub-ace rm -rf /home/aceuser/ace-server/run/MQPolicyProject /home/aceuser/ace-server/run/EventPubSubRouter
docker cp ace\MQPolicyProject pubsub-ace:/home/aceuser/ace-server/run/MQPolicyProject
docker cp ace\EventPubSubRouter pubsub-ace:/home/aceuser/ace-server/run/EventPubSubRouter
docker exec -u root pubsub-ace chown -R aceuser:mqbrkrs /home/aceuser/ace-server/run/MQPolicyProject /home/aceuser/ace-server/run/EventPubSubRouter
if errorlevel 1 exit /b 1

echo [3/3] Restarting pubsub-ace to load MQ policy and start EventRouter.msgflow...
docker restart pubsub-ace

echo Done! Wait ~10 seconds and check: docker logs pubsub-ace --tail 40
endlocal