import { Kafka } from "kafkajs"; 

const clientId = "kafka-service";
const brokers = ["localhost:9094", "localhost:9095", "localhost:9096"]; 

const kafka = new Kafka({
  clientId,
  brokers,
});

const topicsToCreate = [
  {
    name: "email-successful",
    partitions: 3,
    replicationFactor: 3,
  },
  {
    name: "order-successful",
    partitions: 3, 
    replicationFactor: 3,
  },
  {
    name: "payment-successful",
    partitions: 3, 
    replicationFactor: 3,
  },
];

const startKafka = async () => {
  const admin = kafka.admin();

  try {
    await admin.connect();
    console.log("Kafka Admin Client Connected!");

    const topics = await admin.listTopics();
    console.log("Existing topics: ", topics);

    const created = await admin.createTopics({
      topics: topicsToCreate.map((topic) => ({
        topic: topic.name,
        numPartitions: topic.partitions || 3,
        replicationFactor: topic.replicationFactor || 1,
      })),
    });

    console.log({ created });
  } catch (err) {
    console.error("Kafka Initialization Error: ", err);
  } finally {
    await admin.disconnect();
    console.log("Kafka Admin Client Disconnected!");
  }
};

startKafka();
