const kafka = require('./client');

async function manageTopics() {
  const admin = kafka.admin();
  await admin.connect();
  console.log('Connected to admin client');

  try {
    // Create topics with different configs
    await admin.createTopics({
      topics: [
        {
          topic: 'orders',
          numPartitions: 3,        // 3 partitions = 3 parallel consumers max
          replicationFactor: 1,    // 1 since we have 1 broker locally
          configEntries: [
            { name: 'retention.ms', value: '604800000' }, // 7 days
            { name: 'cleanup.policy', value: 'delete' }
          ]
        },
        {
          topic: 'users',
          numPartitions: 3,
          replicationFactor: 1,
          configEntries: [
            { name: 'cleanup.policy', value: 'compact' } // KTable topic - keep latest per key
          ]
        },
        {
          topic: 'orders.dlq',     // Dead Letter Queue
          numPartitions: 1,
          replicationFactor: 1
        },
        {
          topic: 'orders.enriched', // Output of stream processing
          numPartitions: 3,
          replicationFactor: 1
        }
      ],
      validateOnly: false,
      timeout: 30000
    });
    console.log('Topics created successfully');
  } catch (error) {
    console.log('Topics creation error (may already exist):', error.message);
  }

  try {
    // List all topics
    const topics = await admin.listTopics();
    console.log('Topics available:', topics);

    // Describe topic (partitions, replicas, leaders)
    const metadata = await admin.fetchTopicMetadata({ topics: ['orders'] });
    console.log('Orders topic partitions:', JSON.stringify(metadata.topics[0].partitions, null, 2));
  } catch (error) {
    console.error('Error fetching topic metadata:', error.message);
  }

  await admin.disconnect();
  console.log('Admin client disconnected');
}

manageTopics().catch(console.error);