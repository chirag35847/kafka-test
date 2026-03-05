# Start the Kafka cluster in background
up:
	docker compose up -d

# Stop the Kafka cluster
down:
	docker compose down

# FULL RESET: Removes everything, including hidden volumes
clean:
	docker compose down -v

# Create the test-topic 
create-topic:
	docker exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic test-topic --replication-factor 1 --partitions 1

# List topics
list-topics:
	docker exec kafka kafka-topics --bootstrap-server kafka:29092 --list

# View logs
logs:
	docker compose logs -f

# Run Consumers
email-consumer:
	node email-consumer.js

notification-consumer:
	node notification-consumer.js

create-topic-3:
	docker exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic test-topic-2 --replication-factor 1 --partitions 3
