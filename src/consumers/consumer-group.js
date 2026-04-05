const kafka = require('../client');

// Run this file multiple times with different GROUP_MEMBER env to simulate rebalancing
const memberId = process.env.GROUP_MEMBER || '1';

async function startConsumer() {
  const consumer = kafka.consumer({
    groupId: `orders-processing-group-${memberId}`,
    // Exactly once on consumer side
    readUncommitted: false,   // isolation.level=read_committed equivalent
  });

  await consumer.connect();

  // Subscribe to topic
  await consumer.subscribe({
    topic: 'orders',
    fromBeginning: true      // Start from offset 0 (replay all events)
  });

  // Rebalance listeners - important for stateful consumers
  consumer.on(consumer.events.GROUP_JOIN, () => {
    console.log(`Member ${memberId}: Joined group, partitions assigned`);
  });
  consumer.on(consumer.events.REBALANCING, () => {
    console.log(`Member ${memberId}: Rebalancing triggered`);
  });

  await consumer.run({
    // eachBatch for high throughput, eachMessage for simplicity
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      const order = JSON.parse(message.value.toString());
      console.log(`Member ${memberId} | Partition ${partition} | Offset ${message.offset}`);
      console.log('Processing order:', order.orderId, '| Key:', message.key?.toString());

      // Simulate processing time
      await new Promise(r => setTimeout(r, 100));

      // Heartbeat keeps consumer alive during long processing
      await heartbeat();
    }
  });
}

startConsumer().catch(console.error);