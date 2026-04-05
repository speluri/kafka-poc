const kafka = require('../client');

async function produce() {
  const producer = kafka.producer({
    // At least once (default) - retries on failure
    allowAutoTopicCreation: false,
    retry: { retries: 5 }
  });

  await producer.connect();

  // Single message
  await producer.send({
    topic: 'orders',
    messages: [
      {
        key: 'user-1',        // Same key ALWAYS goes to same partition
        value: JSON.stringify({
          orderId: 'ord-001',
          userId: 'user-1',
          item: 'MacBook Pro',
          amount: 2000,
          status: 'placed',
          timestamp: Date.now()
        }),
        headers: { source: 'web-app', version: '1.0' }
      }
    ]
  });

  // Batch messages for throughput
  const messages = Array.from({ length: 10 }, (_, i) => ({
    key: `user-${(i % 3) + 1}`,    // 3 users, routes to 3 partitions
    value: JSON.stringify({
      orderId: `ord-00${i + 2}`,
      userId: `user-${(i % 3) + 1}`,
      item: `Item-${i}`,
      amount: Math.floor(Math.random() * 1000) + 100,
      status: 'placed',
      timestamp: Date.now()
    })
  }));

  const result = await producer.send({ topic: 'orders', messages });
  console.log('Messages sent to partitions:', result);
  // result shows which partition each message went to

  await producer.disconnect();
}

produce().catch(console.error);