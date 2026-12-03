import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { MysqlQueue, SettledJobAttempt } from "../src";
import { randomUUID } from "node:crypto";

const DB_URI = process.env.TEST_DB_URI ?? "mysql://root:password@localhost:3306/serenis";
const WORKER_START_DELAY_MS = 300;

describe("observability", () => {
  const mysqlQueue = MysqlQueue({ dbUri: DB_URI, loggingLevel: "fatal", tablesPrefix: `${randomUUID().slice(-4)}_` });

  beforeAll(async () => {
    await mysqlQueue.globalInitialize();
  });

  afterEach(async () => {
    await mysqlQueue.purge();
  });

  afterAll(async () => {
    await mysqlQueue.globalDestroy();
    await mysqlQueue.dispose();
  });

  describe("onJobAttemptSettled", () => {
    it("reports a completed attempt with how late it started and how long it ran", async () => {
      await mysqlQueue.upsertQueue("queue");
      const attempts = await runJobs("queue", 1, () => sleep(50));

      expect(attempts).toHaveLength(1);
      expect(attempts[0]).toMatchObject({ job: { name: "job", queueName: "queue" }, outcome: "completed" });
      expect(attempts[0].delayMs).toBeGreaterThanOrEqual(WORKER_START_DELAY_MS - 50);
      expect(attempts[0].durationMs).toBeGreaterThanOrEqual(45);
    });

    it("measures the delay from when the job was enqueued when its startAfter is earlier", async () => {
      await mysqlQueue.upsertQueue("queue");
      const attempts = await runJobs("queue", 1, () => undefined, new Date(Date.now() - 60 * 60_000));

      expect(attempts[0].delayMs).toBeGreaterThanOrEqual(WORKER_START_DELAY_MS - 50);
      expect(attempts[0].delayMs).toBeLessThan(10_000);
    });

    it("reports a failed attempt as retrying and the last one as failed, with the error", async () => {
      await mysqlQueue.upsertQueue("queue", { maxRetries: 2, minDelayMs: 10 });
      const attempts = await runJobs("queue", 2, () => {
        throw new Error("boom");
      });

      expect(attempts.map(({ error, outcome }) => [outcome, error?.message])).toEqual([
        ["retrying", "boom"],
        ["failed", "boom"],
      ]);
    });
  });

  async function runJobs(queueName: string, executions: number, callback: () => unknown, startAfter?: Date) {
    const attempts: SettledJobAttempt[] = [];
    const worker = await mysqlQueue.work(queueName, async () => void (await callback()), {
      onJobAttemptSettled: (attempt) => void attempts.push(attempt),
    });
    const executed = mysqlQueue.getJobExecutionPromise(queueName, executions);
    await mysqlQueue.enqueue(queueName, { name: "job", payload: {}, startAfter });
    await sleep(WORKER_START_DELAY_MS);

    void worker.start();
    await executed;
    await worker.stop();
    return attempts;
  }
});

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
