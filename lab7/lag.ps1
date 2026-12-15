# lag of group decision-service (LAG column); output is also saved to logs
$out = docker exec lab7-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group decision-service
$out
$out | Out-File -Encoding utf8 "$PSScriptRoot\logs\lag_$(Get-Date -Format HHmmss).txt"
