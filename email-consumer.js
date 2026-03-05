const { Kafka } = require('kafkajs');

const kafka = new Kafka({
    clientId: 'email-service',
    brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'email-group' });

const run = async () => {
    // Connect the consumer
    await consumer.connect();
    console.log('Email Consumer connected to Kafka');

    // Subscribe to the topic
    await consumer.subscribe({ topic: 'test-topic', fromBeginning: true });

    // Run the consumer
    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            const data = JSON.parse(message.value.toString());
            console.log('--- Email Service ---');
            console.log(`Sending Email for:`, data);
            console.log('--------------------');
        },
    });
};

run().catch(console.error);
