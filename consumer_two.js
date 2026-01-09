const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'examination-module',
  brokers: ['10.3.3.86:9092'], // LOCAL WINDOWS
});

const consumer = kafka.consumer({
  groupId: 'examination-group', // IMPORTANT: same group = no duplicate processing
});

async function run() {
  await consumer.connect();
  console.log('Consumer connected');

  await consumer.subscribe({
    topic: 'employee-created',
    fromBeginning: false, // only NEW events
  });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const employee = JSON.parse(message.value.toString());
      console.log('Employee consumed:', employee);

      // yahan DB save baad main kar sakte ho
    },
  });
}

run().catch(console.error);
