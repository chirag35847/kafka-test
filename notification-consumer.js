const { Kafka } = require('kafkajs');

const kafka = new Kafka({
    clientId: 'notification-service',
    brokers: ['localhost:9092'],
});

// Different Group ID ensures this consumer gets a COPY of the message
const consumer = kafka.consumer({ groupId: 'notification-group' });

const run = async () => {
    // Connect the consumer
    await consumer.connect();
    console.log('Notification Consumer connected to Kafka');

    // Subscribe to the topic
    await consumer.subscribe({ topic: 'test-topic', fromBeginning: true });

    // Run the consumer
    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            const data = JSON.parse(message.value.toString());
            console.log('--- Notification Service ---');
            console.log(`Sending Push Notification for:`, data);
            console.log('-----------------------------');
        },
    });
};

run().catch(console.error);
