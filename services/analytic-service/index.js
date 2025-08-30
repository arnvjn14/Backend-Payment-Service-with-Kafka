import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9094"],
});
const consumer = kafka.consumer({ groupId: "analytic-service" });

const run = async () => {
  try {
    await consumer.connect();
    await consumer.subscribe({
      topics: ["payment-successful", "order-successful", "email-successful"],
      fromBeginning: true,
    });
    console.log("Analytic service connected to Kafka");

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        switch (topic) {
          case "payment-successful":
            {
              const value = message.value.toString();
              const { userId, cart } = JSON.parse(value);
              const total = cart
                .reduce((acc, item) => acc + item.price, 0)
                .toFixed(2);

              console.log(
                `User ${userId} has made a purchase of total amount $${total}`
              );
            }
            break;
          case "order-successful":
            {
              const value = message.value.toString();
              const { userId, orderId } = JSON.parse(value);

              console.log(
                `User ${userId} has placed an order with order ID ${orderId}`
              );
            }
            break;
          case "email-successful":
            {
              const value = message.value.toString();
              const { userId, emailId } = JSON.parse(value);

              console.log(
                `User ${userId} has been sent an email with email ID ${emailId}`
              );
            }
            break;

          default:
            console.log(`Unknown topic: ${topic}`);
            break;
        }
      },
    });
  } catch (error) {
    console.log("Error connecting to Kafka:", error);
  }
};

run().catch(console.error);
