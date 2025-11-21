const { Kafka } = require("kafkajs");
const avro = require("avsc");
const fs = require("fs");

const schema = avro.Type.forSchema(JSON.parse(fs.readFileSync("./order.avsc")));

const kafka = new Kafka({ brokers: ["localhost:9092"] });

const consumer = kafka.consumer({ groupId: "order-group" });
const dlqProducer = kafka.producer();

let total = 0;
let count = 0;

// Simulated random error
function randomFailure() {
  return Math.random() < 0.2;  // 20% failure chance
}

async function run() {
  await consumer.connect();
  await dlqProducer.connect();

  await consumer.subscribe({ topic: "orders", fromBeginning: false });

  console.log("Consumer running...");

  await consumer.run({
    eachMessage: async ({ message }) => {
      const order = schema.fromBuffer(message.value);

      let attempts = 0;
      let success = false;

      while (attempts < 3 && !success) {
        try {
          attempts++;

          if (randomFailure()) {
            throw new Error("Temporary failure");
          }

          // Process message
          total += order.price;
          count++;

          console.log(
            `Consumed: ${order.orderId} | Price=${order.price} | Avg=${(
              total / count
            ).toFixed(2)}`
          );

          success = true;

        } catch (err) {
          console.log(`Retry ${attempts} failed for order ${order.orderId}`);

          if (attempts === 3) {
            console.log("Sending to DLQ:", order.orderId);

            await dlqProducer.send({
              topic: "orders_dlq",
              messages: [{ value: message.value }],
            });
          }
        }
      }
    },
  });
}

run();
