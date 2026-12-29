import "dotenv/config";
import amqp from "amqplib";

interface PhotoJob {
  photoId: number;
  fileName: string;
  action: string;
}

function isPhotoJob(value: unknown): value is PhotoJob {
  return (
    typeof value === "object" &&
    value !== null &&
    "photoId" in value &&
    typeof value.photoId === "number" &&
    "fileName" in value &&
    typeof value.fileName === "string" &&
    "action" in value &&
    typeof value.action === "string"
  );
}

async function startWorker(): Promise<void> {
  const connection = await amqp.connect(
    process.env.RABBITMQ_URL ?? "amqp://localhost:5672",
  );
  const channel = await connection.createChannel();
  await channel.assertQueue("photo_jobs", { durable: true });
  await channel.prefetch(1);

  console.log("Worker is waiting for photo_jobs... (Press CTRL+C to stop)");

  await channel.consume("photo_jobs", async (message) => {
    if (!message) return;

    try {
      const value: unknown = JSON.parse(message.content.toString());
      if (!isPhotoJob(value)) {
        console.error("[Worker] Invalid photo job; discarding message");
        channel.nack(message, false, false);
        return;
      }

      console.log(
        `[Worker] Picked up job for photo #${value.photoId} (${value.fileName})`,
      );
      await new Promise((resolve) => setTimeout(resolve, 3000));
      console.log(`[Worker] Finished ${value.action} for photo #${value.photoId}!`);
      channel.ack(message);
    } catch (error) {
      console.error("[Worker] Failed to process photo job:", error);
      channel.nack(message, false, false);
    }
  });
}

void startWorker().catch((error: unknown) => {
  console.error("Failed to start photo worker:", error);
  process.exitCode = 1;
});
