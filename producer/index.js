const { Kafka } = require("kafkajs");
const avro = require("avsc");
const fs = require("fs");

// Load schema
const schema = avro.Type.forSchema(JSON.parse(fs.readFileSync("./order.avsc")));

const kafka = new Kafka({ brokers: ["localhost:9092"] });

const producer = kafka.producer();

async function run() {
  await producer.connect();

  let orderId = 1000;

  setInterval(async () => {
    const order = {
      orderId: String(orderId++),
      product: "Item" + (Math.floor(Math.random() * 5) + 1),
      price: parseFloat((Math.random() * 100).toFixed(2))
    };

    const buffer = schema.toBuffer(order);

    await producer.send({
      topic: "orders",
      messages: [{ value: buffer }],
    });

    console.log("Produced:", order);
  }, 2000);
}

run();
