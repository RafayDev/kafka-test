const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'erp-service',
  brokers: ['10.3.3.86:9092'], // LOCAL WINDOWS
});

const producer = kafka.producer();

async function run() {
  await producer.connect();
  console.log('Producer connected');

  const employee = {
    id: Date.now(),
    name: 'Kashif 2',
    department: 'IT',
    createdAt: new Date().toISOString(),
  };

  await producer.send({
    topic: 'employee-created',
    messages: [
      {
        key: String(employee.id),
        value: JSON.stringify(employee),
      },
    ],
  });

  console.log('Employee event produced:', employee);

  await producer.disconnect();
}

run().catch(console.error);
