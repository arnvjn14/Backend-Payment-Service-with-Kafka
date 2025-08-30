import express from "express";
import cors from "cors";
import { Kafka } from "kafkajs";

const app = express();

app.use(
  cors({
    origin: "http://localhost:3000",
  })
);

app.use(express.json());

const kafka = new Kafka({
  clientId: "payment-service",
  brokers: ["localhost:9094"],
});
const producer = kafka.producer();

const connectToKafka = async () => {
  try {
    await producer.connect();
    console.log("Connected to Kafka");
  } catch (error) {
    console.log("Error connecting to Kafka:", error);
  }
};

app.post("/payment-service", async (req, res) => {
  const { cart } = req.body;
  //ASSUME THAT WE GET THE USER COOKIE AND DECRYPT THE USE ID

  const userId = "123";

  // todo: payment (stripe)
  console.log("API end point hit");

  //kafka
  await producer.send({
    topic: "payment-successful",
    messages: [{ value: JSON.stringify({ userId, cart }) }],
  });

  return res.status(200).send("Payment success");
});

app.use((err, req, res, next) => {
  res.status(err.status || 500).send(err.message);
});

app.listen(8000, () => {
  connectToKafka();
  console.log("Payment service is up on port 8000");
});
