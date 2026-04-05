const kafka = require('../client');

async function produceExactlyOnce() {
  const producer = kafka.producer({
    // Idempotent: enables exactly-once writes to Kafka
    // Sets: acks=-1, retries=MAX, max.in.flight=5 automatically
    idempotent: true,
    maxInFlightRequests: 5,
    transactionalId: 'orders-producer-1', // Unique per producer instance
  });

  await producer.connect();

  // Transactional - atomic write across multiple topics
  await producer.transaction(async (transaction) => {
    try {
      await transaction.send({
        topic: 'orders',
        messages: [{
          key: 'user-2',
          value: JSON.stringify({
            orderId: 'ord-txn-001',
            userId: 'user-2',
            amount: 500,
            status: 'placed'
          })
        }]
      });

      // Simulate writing to another topic atomically
      await transaction.send({
        topic: 'orders.enriched',
        messages: [{
          key: 'user-2',
          value: JSON.stringify({
            orderId: 'ord-txn-001',
            enrichedAt: Date.now(),
            region: 'IN'
          })
        }]
      });

      await transaction.commit();
      console.log('Transaction committed');
    } catch (err) {
      await transaction.abort();
      console.error('Transaction aborted:', err);
    }
  });

  await producer.disconnect();
}

produceExactlyOnce().catch(console.error);