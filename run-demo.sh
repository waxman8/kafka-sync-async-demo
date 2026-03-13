#!/bin/bash

# Use Java 21
export JAVA_HOME=/opt/homebrew/opt/openjdk@21
export PATH=$JAVA_HOME/bin:$PATH

# Exit on error
set -e

echo "Building project..."
mvn clean package -DskipTests

# echo "Starting Kafka..."
# docker compose up -d

# echo "Waiting for Kafka to be ready..."
# until docker compose exec -T kafka kafka-broker-api-versions.sh --bootstrap-server localhost:9092 &> /dev/null
# do
#   echo "Kafka is still starting..."
#   sleep 2
# done

echo "Kafka should be already running (on localhost:9092)..."
export KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092

echo "Kafka is ready!"

# Create log directory
mkdir -p logs

echo "Starting Gateway Service..."
java -Djava.net.preferIPv4Stack=true -jar gateway-service/target/gateway-service-1.0-SNAPSHOT.jar > logs/gateway.log 2>&1 &
GATEWAY_PID=$!

echo "Starting Processor Service (Instance 1)..."
HOSTNAME=processor-1 java -Djava.net.preferIPv4Stack=true -jar processor-service/target/processor-service-1.0-SNAPSHOT.jar > logs/processor-1.log 2>&1 &
PROC1_PID=$!

echo "Starting Processor Service (Instance 2)..."
HOSTNAME=processor-2 java -Djava.net.preferIPv4Stack=true -jar processor-service/target/processor-service-1.0-SNAPSHOT.jar > logs/processor-2.log 2>&1 &
PROC2_PID=$!

echo "Services started!"
echo "Gateway PID: $GATEWAY_PID"
echo "Processor 1 PID: $PROC1_PID"
echo "Processor 2 PID: $PROC2_PID"
echo "Logs are in the logs/ directory."

# Function to kill background processes on exit
cleanup() {
  echo "Stopping services..."
  kill $GATEWAY_PID $PROC1_PID $PROC2_PID 2>/dev/null
  # docker compose down
}

trap cleanup EXIT

echo "Demo is running. Press Ctrl+C to stop."
echo "You can test the endpoint with: curl -X POST http://localhost:8080/process -d 'hello world'"

# Keep script running
wait
