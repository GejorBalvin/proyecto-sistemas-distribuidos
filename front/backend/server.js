const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { Kafka } = require('kafkajs');
const cors = require('cors');

const app = express();
app.use(cors());

const server = http.createServer(app);
// Setup WebSocket (Socket.io) with CORS enabled for the frontend
const io = new Server(server, {
  cors: {
    origin: "*", // Standard Vite port
    methods: ["GET", "POST"]
  }
});

// --- KAFKA SETUP ---
const kafka = new Kafka({
  clientId: 'my-app',
  from_beginning: false,
  brokers: [process.argv[2]] // Your Kafka Broker
});

const consumer = kafka.consumer({ groupId: 'test-group' });

const runKafka = async () => {
  await consumer.connect();
  // Hardcoded subscription to a topic named 'test-topic'
  await consumer.subscribe(
    { topic: 'ev.auditorias', fromBeginning: false },
    { topic: 'ev.telemetria', fromBeginning: false },
    { topic: 'ev.eventos', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const value = message.value.toString();
      console.log(`Received: ${value}`);

      // Push to Frontend via WebSocket
      io.emit('kafka-message', {
        topic,
        value,
        timestamp: new Date().toISOString()
      });
    },
  });
};

runKafka().catch(console.error);

// --- API ENDPOINT ---
// The "request to an URL" requirement
app.get('/api/trigger', (req, res) => {
  console.log('Trigger endpoint hit!');
  // Hardcoded response simulating an external request
  res.json({ status: 'Success', data: 'External URL processed successfully' });
});

server.listen(process.argv[3], '0.0.0.0', () => {
  console.log('Backend listening on port 3001');
});
