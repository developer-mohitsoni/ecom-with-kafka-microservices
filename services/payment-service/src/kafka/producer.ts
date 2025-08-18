import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "payment-service", 
  brokers: ["localhost:9094", "localhost:9095", "localhost:9096"],
});

export const producer = kafka.producer();

export const connectToKafka = async()=>{
  try{
    await producer.connect();
    console.log("Producer connected!");
  }catch(err){
    console.log("Error connecting to Kafka", err);
  }
}