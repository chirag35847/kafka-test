const express = require('express');
const { Kafka, Partitioners } = require('kafkajs');
const app = express();
const port = 3000;

app.use(express.json());

// Kafka Setup
const kafka = new Kafka({
    clientId: 'my-app',
    brokers: ['localhost:9092'],
    retry: {
        initialRetryTime: 100,
        retries: 20 // increased retries for start up
    }
});

const producer = kafka.producer({
    createPartitioner: Partitioners.LegacyPartitioner
});

const connectProducer = async (retryCount = 0) => {
    try {
        await producer.connect();
        console.log('Producer connected to Kafka successfully');
    } catch (error) {
        if (retryCount < 20) {
            console.log(`Failed to connect to Kafka. Retrying in 5 seconds... (Retry ${retryCount + 1}/20)`);
            setTimeout(() => connectProducer(retryCount + 1), 5000);
        } else {
            console.error('Max retries for Kafka connection reached. Check your Kafka broker.', error);
        }
    }
};

connectProducer();

// API to publish a message
app.post('/publish-message', async (req, res) => {
    const { message } = req.body;

    try {
        await producer.send({
            topic: 'test-topic',
            messages: [
                { value: JSON.stringify(message) },
            ],
        });

        console.log('Message published to Kafka:', message);
        res.status(200).json({
            success: true,
            message: 'Message published to Kafka successfully',
            data: message
        });
    } catch (error) {
        console.error('Error publishing message:', error);
        res.status(500).json({
            success: false,
            message: 'Failed to publish message',
            error: error.name === 'KafkaJSNotConnectedError' ? 'Producer not connected. Please try again in 10-15 seconds.' : error.message
        });
    }
});

app.listen(port, () => {
    console.log(`Node app is running on http://localhost:${port}`);
});
