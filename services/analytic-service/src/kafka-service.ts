import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9094", "localhost:9095", "localhost:9096"]
});

export const consumer = kafka.consumer({ groupId: "analytic-service" });

const run = async()=>{
  try{
    await consumer.connect();

    await consumer.subscribe({ 
      topics: ["payment-successful", "order-successful", "email-successful"], 
      fromBeginning: true 
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {

        switch(topic){
          case "payment-successful":
            {
              const value = message.value?.toString();

              const {userId, cart}: { userId: string, cart: { price: number }[] } = JSON.parse(value!);

              const total = cart.reduce((acc: number, item: { price: number })=> acc + item.price, 0).toFixed(2);

              console.log(`Analytic consumer: User ${userId} paid ${total}`)
            }
            break;

          case "order-successful":
            {
              const value = message.value?.toString();

              const {userId, orderId}: { userId: string, orderId: string } = JSON.parse(value!);

              console.log(`Analytic consumer: Order id ${orderId} created for user id ${userId}`)
            }
            break;
          case "email-successful":
            {
              const value = message.value?.toString();

              const {userId, emailId}: { userId: string, emailId: string } = JSON.parse(value!);

              console.log(`Analytic consumer: Email id ${emailId} sent to  user id ${userId}`)
            }
            break;
        }
      },
    });
  }catch(err){
    console.log(err)
  }
}

run();